//! Layered fixed-fiat grid with re-entry scalping.
//!
//! Always maintains `2 × levels_per_side` open limit orders (3 buys + 3
//! sells by default) at geometrically-spaced prices around the current mid:
//!
//! ```text
//! sell @ mid + 12 bps  (outer)
//! sell @ mid +  9 bps
//! sell @ mid +  6 bps  (inner)
//!                    MID
//! buy  @ mid −  6 bps  (inner)
//! buy  @ mid −  9 bps
//! buy  @ mid − 12 bps  (outer)
//! ```
//!
//! Each order has a fixed **fiat notional** (e.g. `$100`); coin quantity =
//! `notional / price`. Cheaper buys naturally accumulate more coin per
//! dollar, higher sells release less coin per dollar — a built-in long
//! bias before any price movement.
//!
//! **Re-entry on fill** (rolling ladder, keeps symmetric counts). All
//! spacing is controlled by the single `inner_bps` parameter:
//!
//! 1. Drop the filled order from the local mirror.
//! 2. Place a TP order on the OPPOSITE side at `fill_price ± inner_bps`.
//! 3. Extend the FILLED side outward — buys add a new entry at
//!    `lowest_existing_buy × (1 − inner_bps/10000)`; sells at
//!    `highest_existing_sell × (1 + inner_bps/10000)`.
//! 4. Drop the outermost opposite-side order (highest ask on buy fill,
//!    lowest bid on sell fill) so both sides stay at `levels_per_side`.
//!
//! Net effect: the whole ladder shifts ONE step in the direction the
//! market just moved (price came down → ladder shifts down; price went
//! up → ladder shifts up). Order count is invariant: always
//! `2 × levels_per_side`.
//!
//! Per-fill action set is the diff — `Cancel(outermost_opposite_id)` +
//! `Quote(tp)` + `Quote(extension)`. Surviving orders keep their venue-
//! assigned `QuoteId`s and queue priority. The strategy looks up the
//! outermost order's id via `ctx.open_quotes` (populated by the runner
//! from `FillSim::live_quotes_for`).
//!
//! The strategy is fill-driven: after the cold-start placement on the
//! first BookUpdate, it only emits new orders in response to its own
//! [`MarketEvent::Fill`] events. Requires the runner to deliver fill
//! events to `on_event` (added in #TBD).
//!
//! See `crates/tikr-backtest/src/bin/backtest_layered_grid.rs` for the
//! standalone candle-based version of the same logic.

use tikr_core::{
    Decimal,
    MarketEvent,
    Price,
    QuoteKind,
    Side,
    Size,
    Symbol,
    TimeInForce,
};
use tikr_venue::{
    QuoteId,
    QuoteIntent,
};

use crate::risk::{
    self,
    RiskConfig,
    RiskDecision,
};
use crate::{
    Action,
    Strategy,
    StrategyContext,
};

/// True iff posting on `side` would deepen inventory past `cap`.
/// `cap == 0` disables the gate. Mirrors the SG helper — kept inline
/// here to keep both strategies independent.
#[inline]
fn add_side_capped(pos_usdt: Decimal, cap: Decimal, side: Side) -> bool {
    if cap <= Decimal::ZERO {
        return false;
    }
    match side {
        Side::Bid => pos_usdt >= cap,
        Side::Ask => pos_usdt <= -cap,
    }
}

/// Remaining notional that can be placed on each side before the
/// venue's worst-case margin check (FillSim's place-time -2019
/// equivalent) binds. Models Binance: each resting order reserves its
/// notional even before fill, so a long position + resting bids both
/// consume the long-side budget. Returned values are `(bid_room,
/// ask_room)` — clamp to zero if cap already breached.
///
/// `cap == 0` returns `(Decimal::MAX, Decimal::MAX)` (gate disabled).
#[inline]
fn side_room(
    pos_usdt: Decimal,
    open_quotes: &[(QuoteId, QuoteIntent)],
    cap: Decimal,
) -> (Decimal, Decimal) {
    if cap <= Decimal::ZERO {
        return (Decimal::MAX, Decimal::MAX);
    }
    let mut resting_bids = Decimal::ZERO;
    let mut resting_asks = Decimal::ZERO;
    for (_, q) in open_quotes {
        let n = q.price.0 * q.size.0;
        match q.side {
            Side::Bid => resting_bids += n,
            Side::Ask => resting_asks += n,
        }
    }
    // FillSim semantics:
    //   worst_long  = pos + resting_bids  ≤ cap → bid_room = cap − pos − resting_bids
    //   worst_short = pos − resting_asks  ≥ −cap → ask_room = cap + pos − resting_asks
    let bid_room = (cap - pos_usdt - resting_bids).max(Decimal::ZERO);
    let ask_room = (cap + pos_usdt - resting_asks).max(Decimal::ZERO);
    (bid_room, ask_room)
}

/// Configuration for [`LayeredGrid`].
#[derive(Debug, Clone)]
pub struct LayeredGridConfig {
    /// Fixed fiat notional per order (e.g. `Decimal::from(100)` for $100).
    pub notional_per_order: Decimal,
    /// Number of orders per side. Total open orders = `2 × levels_per_side`.
    pub levels_per_side: u32,
    /// Single spacing parameter in bps. Controls all three layouts:
    /// - Cold-start level k (0-indexed): `mid × (1 ± (k+1) · inner/10000)`
    /// - TP after a fill at `P`: `P × (1 ± inner/10000)`
    /// - Extension on the filled side: `outermost_same_side × (1 ∓ inner/10000)`
    ///
    /// Each round-trip captures `inner_bps` minus `2 × maker_bps` in fees.
    pub inner_bps: u32,
    /// Hard inventory cap in USDT notional. Add-side cold-start
    /// quotes + per-fill extensions are suppressed when
    /// `|position × mid| >= cap`; the closing TP placement is always
    /// allowed (so an over-capped bot can scratch back to flat).
    /// `0` (default) disables the cap.
    pub max_position_usdt: Decimal,
    /// Take-profit threshold in bps of position notional. On breach
    /// the bot CancelAll + IOC-flattens at the opposing touch.
    /// `0` (default) disables. Same bps-of-notional shape as SS/SG.
    pub take_profit_bps: u32,
    /// Stop-loss threshold in bps of position notional. `0` (default)
    /// disables.
    pub stop_loss_bps: u32,
}

/// Layered-grid strategy state.
///
/// `placed` flips to true on the first BookUpdate (cold-start placement).
/// `orders` mirrors the prices+sides we believe are resting for fill
/// matching. `QuoteId`s are looked up at use-time from
/// [`StrategyContext::open_quotes`].
pub struct LayeredGrid {
    config: LayeredGridConfig,
    placed: bool,
    orders: Vec<(Side, Price)>,
    /// Timestamp of the last risk-close (TP/SL) flatten emission. While
    /// the IOC is in flight the position report still shows the old
    /// size, so without this latch the risk gate would re-fire a
    /// full-size close on every event until the fill lands. Doubles as
    /// a retry timer: if the IOC missed, the close re-fires after the
    /// window instead of never.
    last_risk_close_ts_ns: u64,
}

/// Min elapsed time between risk-close flatten emissions (see
/// `last_risk_close_ts_ns`).
const RISK_CLOSE_RETRY_NS: u64 = 5_000_000_000;

impl LayeredGrid {
    /// Snapshot the risk policy from the current config. Stateless —
    /// rebuilt each tick so a hot-reloaded config takes effect.
    fn risk_cfg(&self) -> RiskConfig {
        RiskConfig {
            take_profit_bps: self.config.take_profit_bps,
            stop_loss_bps: self.config.stop_loss_bps,
            take_profit_usdt_legacy: Decimal::ZERO,
        }
    }

    /// Evaluate the risk gate; on breach return CancelAll + IOC close
    /// at the opposing touch. None when both thresholds disabled or
    /// position is flat. Callers short-circuit normal logic on Some —
    /// including `Some(vec![])` while a previously-emitted close IOC
    /// is still in flight (the position report lags it, so
    /// re-evaluating would re-fire a full-size close and risk flipping
    /// the position).
    ///
    /// On breach also flattens the local grid mirror: `placed = false`
    /// and `orders` cleared. Without this the flatten fill would be
    /// processed by `on_fill` as an ordinary grid fill (posting a TP
    /// re-entry right after a stop-loss), and — since the flattened
    /// orders no longer rest at the venue — the outermost-id lookup
    /// would miss and fall back to replaying the entire stale
    /// pre-crash ladder.
    fn try_risk_close(
        &mut self,
        ctx: &StrategyContext<'_>,
        mid: Price,
        best_bid: Price,
        best_ask: Price,
    ) -> Option<Vec<Action>> {
        if self.config.take_profit_bps == 0 && self.config.stop_loss_bps == 0 {
            return None;
        }
        if ctx.position.size.0 == Decimal::ZERO {
            // Flat — any in-flight flatten landed; re-arm the latch.
            self.last_risk_close_ts_ns = 0;
            return None;
        }
        match risk::evaluate(ctx.position, mid, self.risk_cfg()) {
            RiskDecision::Hold => None,
            RiskDecision::Close { side, qty, .. } => {
                if self.last_risk_close_ts_ns > 0
                    && ctx.now.0.saturating_sub(self.last_risk_close_ts_ns) < RISK_CLOSE_RETRY_NS
                {
                    return Some(Vec::new());
                }
                self.last_risk_close_ts_ns = ctx.now.0;
                self.placed = false;
                self.orders.clear();
                Some(vec![
                    Action::CancelAll,
                    risk::build_close(ctx.symbol, side, qty, best_bid, best_ask),
                ])
            }
        }
    }

    fn place_initial(
        &mut self,
        symbol: &Symbol,
        mid: Price,
        open_quotes: &[(QuoteId, QuoteIntent)],
        pos_usdt: Decimal,
    ) -> Vec<Action> {
        let mut actions: Vec<Action> =
            Vec::with_capacity(self.config.levels_per_side as usize * 2 + open_quotes.len());
        self.orders.clear();

        let bps_to_decimal = |b: u32| Decimal::from(b) / Decimal::from(10_000);
        let cap = self.config.max_position_usdt;
        // Adaptive level placement: track remaining margin room per side
        // and stop placing levels on a side once the next one would
        // breach the cap. Without this, the strategy keeps blasting
        // orders the venue would reject — burning API quota for zero
        // progress and (in backtests) triggering paper-mode recovery
        // storms. Each level's notional ≈ `notional_per_order` because
        // size = notional / price → price × size = notional.
        let (mut bid_room, mut ask_room) = side_room(pos_usdt, open_quotes, cap);
        let level_notional = self.config.notional_per_order;
        // Place the new ladder FIRST so the venue sees fresh resting orders
        // before any cancels — avoids the naked-book gap. Level k (0-indexed)
        // sits at `(k+1) × inner_bps` from mid — uniform `inner_bps` spacing.
        for k in 0..self.config.levels_per_side {
            let bps = self.config.inner_bps * (k + 1);
            let bp_dec = bps_to_decimal(bps);

            let buy_price = Price(mid.0 * (Decimal::ONE - bp_dec));
            let sell_price = Price(mid.0 * (Decimal::ONE + bp_dec));

            if bid_room >= level_notional {
                actions.push(self.make_quote(symbol, Side::Bid, buy_price));
                self.orders.push((Side::Bid, buy_price));
                bid_room -= level_notional;
            }
            if ask_room >= level_notional {
                actions.push(self.make_quote(symbol, Side::Ask, sell_price));
                self.orders.push((Side::Ask, sell_price));
                ask_room -= level_notional;
            }
        }
        // Then cancel any prior open quotes by id. On cold start the
        // runner-supplied list is empty, so no cancels emit.
        for (id, _) in open_quotes {
            actions.push(Action::Cancel(*id));
        }
        self.placed = true;
        actions
    }

    fn make_quote(&self, symbol: &Symbol, side: Side, price: Price) -> Action {
        let qty = Size(self.config.notional_per_order / price.0);
        Action::Quote(QuoteIntent {
            symbol: symbol.clone(),
            side,
            price,
            size: qty,
            tif: TimeInForce::PostOnly,
            kind: QuoteKind::Point,
            reduce_only: false,
        })
    }

    fn on_fill(
        &mut self,
        symbol: &Symbol,
        fill_side: Side,
        fill_price: Price,
        open_quotes: &[(QuoteId, QuoteIntent)],
        pos_usdt: Decimal,
    ) -> Vec<Action> {
        // 1. Drop the filled order from the mirror (exact match preferred,
        //    closest same-side match as fallback when fill_price is a touch
        //    price rather than the exact limit).
        if let Some(pos) = self
            .orders
            .iter()
            .position(|(s, p)| *s == fill_side && *p == fill_price)
        {
            self.orders.remove(pos);
        } else if let Some(pos) = self
            .orders
            .iter()
            .enumerate()
            .filter(|(_, (s, _))| *s == fill_side)
            .min_by(|(_, (_, a)), (_, (_, b))| {
                let da = (a.0 - fill_price.0).abs();
                let db = (b.0 - fill_price.0).abs();
                da.cmp(&db)
            })
            .map(|(i, _)| i)
        {
            self.orders.remove(pos);
        }

        // Single spacing parameter — TP distance and extension step are
        // both `inner_bps`.
        let inner_dec = Decimal::from(self.config.inner_bps) / Decimal::from(10_000);
        let opp_side = match fill_side {
            Side::Bid => Side::Ask,
            Side::Ask => Side::Bid,
        };

        // 2. Capture the existing outermost OPPOSITE before adding the new
        //    TP — otherwise the TP itself (which sits between the fill
        //    price and mid on the opp side) would be picked as "outermost"
        //    on small ladders and we'd cancel our just-placed TP.
        //    "Outermost" = furthest from mid → highest ask, lowest bid.
        let opp_outermost = self
            .orders
            .iter()
            .enumerate()
            .filter(|(_, (s, _))| *s == opp_side)
            .reduce(|acc, cur| {
                let acc_outer = match opp_side {
                    Side::Ask => acc.1.1.0 > cur.1.1.0,
                    Side::Bid => acc.1.1.0 < cur.1.1.0,
                };
                if acc_outer { acc } else { cur }
            })
            .map(|(i, (s, p))| (i, *s, *p));

        // 3. Place TP on opposite side at fill_price ± reentry_bps.
        let tp_price = match fill_side {
            Side::Bid => Price(fill_price.0 * (Decimal::ONE + inner_dec)),
            Side::Ask => Price(fill_price.0 * (Decimal::ONE - inner_dec)),
        };
        self.orders.push((opp_side, tp_price));

        // 4. Extend the FILLED side outward at the same step gap. Anchor
        //    on the outermost existing order on that side. Falls back to
        //    fill_price if no same-side orders remain (degenerate case).
        let same_side_extreme = match fill_side {
            Side::Bid => self
                .orders
                .iter()
                .filter(|(s, _)| *s == Side::Bid)
                .map(|(_, p)| p.0)
                .min(),
            Side::Ask => self
                .orders
                .iter()
                .filter(|(s, _)| *s == Side::Ask)
                .map(|(_, p)| p.0)
                .max(),
        };
        let anchor = same_side_extreme.unwrap_or(fill_price.0);
        let extension_price = match fill_side {
            Side::Bid => Price(anchor * (Decimal::ONE - inner_dec)),
            Side::Ask => Price(anchor * (Decimal::ONE + inner_dec)),
        };
        // Cap gate: TP (opposite-side reducer) always allowed so an
        // over-capped bot can drain inventory. Extension (same-side
        // adder) is suppressed when inventory would deepen past cap.
        let extend = !add_side_capped(pos_usdt, self.config.max_position_usdt, fill_side);
        if extend {
            self.orders.push((fill_side, extension_price));
        }

        let mut actions: Vec<Action> = Vec::with_capacity(3);

        // 5. Emit the TP + extension as fresh Quotes FIRST so the venue
        //    sees the new resting orders before any cancels arrive — no
        //    naked-book gap (mirrors NaiveGrid fix).
        actions.push(self.make_quote(symbol, opp_side, tp_price));
        if extend {
            actions.push(self.make_quote(symbol, fill_side, extension_price));
        }

        // 6. Drop the outermost opposite by id (preserves queue priority
        //    on surviving orders). Fall back to CancelAll only when the
        //    QuoteId can't be resolved — in that fallback we replay the
        //    surviving mirror entries (which already include the
        //    just-pushed TP + extension), so DON'T re-emit those.
        if let Some((idx, drop_side, drop_price)) = opp_outermost {
            self.orders.remove(idx);
            if let Some(id) = open_quotes
                .iter()
                .find(|(_, q)| q.side == drop_side && q.price == drop_price)
                .map(|(id, _)| *id)
            {
                actions.push(Action::Cancel(id));
            } else {
                actions.clear();
                actions.push(Action::CancelAll);
                for (side, price) in self.orders.clone() {
                    actions.push(self.make_quote(symbol, side, price));
                }
            }
        }
        actions
    }
}

impl Strategy for LayeredGrid {
    type Config = LayeredGridConfig;

    fn new(config: Self::Config) -> Self {
        Self {
            config,
            placed: false,
            orders: Vec::new(),
            last_risk_close_ts_ns: 0,
        }
    }

    fn name(&self) -> &str {
        "layered-grid"
    }

    fn on_position_changed(&mut self, _ctx: &StrategyContext<'_>) -> Vec<Action> {
        Vec::new()
    }

    fn on_event(&mut self, ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        match event {
            MarketEvent::BookUpdate { snapshot } => {
                let bid = snapshot.bids.first().map(|l| l.price.0);
                let ask = snapshot.asks.first().map(|l| l.price.0);
                let (Some(b), Some(a)) = (bid, ask) else {
                    return Vec::new();
                };
                let mid = Price((b + a) / Decimal::from(2));
                let best_bid = Price(b);
                let best_ask = Price(a);
                let pos_usdt = ctx.position.size.0 * mid.0;
                // Risk gate: check on every book update so an adverse
                // spike between fills still trips TP/SL. Runs even
                // pre-placement — if the bot resumed from a snapshot
                // already in breach we want to flatten immediately.
                if let Some(close) = self.try_risk_close(ctx, mid, best_bid, best_ask) {
                    return close;
                }
                if !self.placed {
                    self.place_initial(ctx.symbol, mid, ctx.open_quotes, pos_usdt)
                } else {
                    Vec::new()
                }
            }
            MarketEvent::Fill(f) if f.symbol_matches(ctx.symbol) && f.is_full => {
                if !self.placed {
                    // A risk close just flattened the grid (placed =
                    // false, orders cleared) — this fill is the
                    // flatten IOC landing, not a grid fill. Processing
                    // it as one would post a TP re-entry right after a
                    // stop-loss, and the outermost-id lookup would miss
                    // (the mirror is empty) and replay a stale ladder.
                    return Vec::new();
                }
                // Belt-and-suspenders: the runner already gates `is_full`,
                // but guard here too so a future caller (test, alt runner)
                // can't accidentally feed a partial fill — which would
                // cause `on_fill` to cancel the still-resting remainder.
                let pos_usdt = ctx.position.size.0 * f.price.0;
                self.on_fill(ctx.symbol, f.side, f.price, ctx.open_quotes, pos_usdt)
            }
            // Trade / Heartbeat don't change grid state.
            _ => Vec::new(),
        }
    }

    fn on_quote_rejected(
        &mut self,
        ctx: &StrategyContext<'_>,
        _intent: &QuoteIntent,
        _reason: &str,
    ) -> Vec<Action> {
        // Recovery path: market moved so far that our re-quote couldn't be
        // posted as maker. Wipe everything with `CancelAll` (vs per-id
        // Cancels which race with the venue's still-in-flight ack) and
        // place a fresh symmetric ladder anchored on current book mid.
        // Preserves equal `inner_bps` spacing on both sides. If the new
        // pair also rejects (market still ripping), the runner re-invokes
        // this hook until either both sides land or the retry cap fires.
        // `ctx.latest_book` is refreshed by the runner via
        // `venue.snapshot` immediately before each recovery round so the
        // mid below reflects the venue's current state, not the stale
        // cached snapshot that caused the original reject.
        let bid = ctx.latest_book.bids.first().map(|l| l.price.0);
        let ask = ctx.latest_book.asks.first().map(|l| l.price.0);
        let (Some(b), Some(a)) = (bid, ask) else {
            return Vec::new();
        };
        let mid = Price((b + a) / Decimal::from(2));
        self.placed = false;
        self.orders.clear();

        let mut actions = vec![Action::CancelAll];
        let bps_to_decimal = |b: u32| Decimal::from(b) / Decimal::from(10_000);
        // Recovery respects the inventory cap too — adaptive level
        // placement stops when the next level would breach the cap.
        // CancelAll fires before the new placements so resting orders
        // are gone — pass an empty open_quotes slice to `side_room`.
        let pos_usdt = ctx.position.size.0 * mid.0;
        let cap = self.config.max_position_usdt;
        let (mut bid_room, mut ask_room) = side_room(pos_usdt, &[], cap);
        let level_notional = self.config.notional_per_order;
        for k in 0..self.config.levels_per_side {
            let bps = self.config.inner_bps * (k + 1);
            let bp_dec = bps_to_decimal(bps);
            let buy_price = Price(mid.0 * (Decimal::ONE - bp_dec));
            let sell_price = Price(mid.0 * (Decimal::ONE + bp_dec));
            if bid_room >= level_notional {
                actions.push(self.make_quote(ctx.symbol, Side::Bid, buy_price));
                self.orders.push((Side::Bid, buy_price));
                bid_room -= level_notional;
            }
            if ask_room >= level_notional {
                actions.push(self.make_quote(ctx.symbol, Side::Ask, sell_price));
                self.orders.push((Side::Ask, sell_price));
                ask_room -= level_notional;
            }
        }
        self.placed = true;
        actions
    }

    fn on_notional_updated(
        &mut self,
        _ctx: &StrategyContext<'_>,
        notional_per_order: Decimal,
    ) -> Vec<Action> {
        if notional_per_order > Decimal::ZERO {
            self.config.notional_per_order = notional_per_order;
        }
        Vec::new()
    }

    fn on_max_position_updated(
        &mut self,
        _ctx: &StrategyContext<'_>,
        max_position_usdt: Decimal,
    ) -> Vec<Action> {
        if max_position_usdt > Decimal::ZERO {
            self.config.max_position_usdt = max_position_usdt;
        }
        Vec::new()
    }
}

/// Helper: does the [`tikr_core::Fill`] belong to our symbol? FillSim
/// doesn't currently stamp Fill.symbol — it lives implicitly with the
/// runner — so this is a no-op stub that returns true. Kept as an
/// extension point if/when Fill gets a symbol field.
trait FillSymbolExt {
    fn symbol_matches(&self, sym: &Symbol) -> bool;
}

impl FillSymbolExt for tikr_core::Fill {
    fn symbol_matches(&self, _sym: &Symbol) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tikr_core::{
        Asset,
        Fill,
        Level,
        MarketKind,
        Notional,
        Position,
        SignedSize,
        Snapshot,
        Timestamp,
        VenueId,
    };
    use tikr_venue::QuoteId;

    fn sym() -> Symbol {
        Symbol {
            base: Asset::new("BTC"),
            quote: Asset::new("USDT"),
            venue: VenueId::new("test"),
            kind: MarketKind::Perp,
        }
    }

    fn flat_pos(s: &Symbol) -> Position {
        Position {
            symbol: s.clone(),
            size: SignedSize(Decimal::ZERO),
            avg_entry: Price(Decimal::ZERO),
            realized_pnl: Notional(Decimal::ZERO),
        }
    }

    fn book(s: &Symbol, bid: i64, ask: i64) -> Snapshot {
        Snapshot {
            symbol: s.clone(),
            bids: vec![Level {
                price: Price(Decimal::from(bid)),
                size: Size(Decimal::from(1)),
            }],
            asks: vec![Level {
                price: Price(Decimal::from(ask)),
                size: Size(Decimal::from(1)),
            }],
            ts: Timestamp(0),
        }
    }

    fn cfg() -> LayeredGridConfig {
        LayeredGridConfig {
            notional_per_order: Decimal::from(100),
            levels_per_side: 3,
            inner_bps: 6,
            max_position_usdt: Decimal::ZERO,
            take_profit_bps: 0,
            stop_loss_bps: 0,
        }
    }

    fn ctx<'a>(s: &'a Symbol, p: &'a Position, snap: &'a Snapshot) -> StrategyContext<'a> {
        StrategyContext {
            symbol: s,
            now: snap.ts,
            position: p,
            recent_fills: &[],
            latest_book: snap,
            open_quotes: &[],
            recent_liqs: &[],
        }
    }

    #[test]
    fn cold_start_places_six_orders() {
        let s = sym();
        let snap = book(&s, 100, 101); // mid = 100.5
        let p = flat_pos(&s);
        let c = ctx(&s, &p, &snap);
        let mut strat = LayeredGrid::new(cfg());
        let actions = strat.on_event(
            &c,
            &MarketEvent::BookUpdate {
                snapshot: snap.clone(),
            },
        );
        // Cold start: no prior open quotes → 6 Quote actions (3 per side),
        // no Cancels (Quote-first ordering; no naked-book gap).
        assert_eq!(actions.len(), 6);
        for a in &actions {
            assert!(matches!(a, Action::Quote(_)));
        }
        let quotes: Vec<&QuoteIntent> = actions
            .iter()
            .filter_map(|a| match a {
                Action::Quote(q) => Some(q),
                _ => None,
            })
            .collect();
        assert_eq!(quotes.len(), 6);
        let buys = quotes.iter().filter(|q| q.side == Side::Bid).count();
        let asks = quotes.iter().filter(|q| q.side == Side::Ask).count();
        assert_eq!(buys, 3);
        assert_eq!(asks, 3);
    }

    #[test]
    fn second_bookupdate_emits_nothing() {
        let s = sym();
        let snap = book(&s, 100, 101);
        let p = flat_pos(&s);
        let c = ctx(&s, &p, &snap);
        let mut strat = LayeredGrid::new(cfg());
        let _ = strat.on_event(
            &c,
            &MarketEvent::BookUpdate {
                snapshot: snap.clone(),
            },
        );
        // Second event should be no-op (grid is purely fill-driven after cold start).
        let actions = strat.on_event(
            &c,
            &MarketEvent::BookUpdate {
                snapshot: snap.clone(),
            },
        );
        assert!(actions.is_empty());
    }

    #[test]
    fn fill_rolls_ladder_one_step() {
        let s = sym();
        let snap = book(&s, 1000, 1001);
        let p = flat_pos(&s);
        let mut strat = LayeredGrid::new(cfg());
        let cold_actions = strat.on_event(
            &ctx(&s, &p, &snap),
            &MarketEvent::BookUpdate {
                snapshot: snap.clone(),
            },
        );
        // Build a fake `open_quotes` from the cold-start placements so
        // the diff-Cancel path has QuoteIds to resolve.
        let open_quotes: Vec<(QuoteId, QuoteIntent)> = cold_actions
            .iter()
            .filter_map(|a| match a {
                Action::Quote(q) => Some((QuoteId::new(), q.clone())),
                _ => None,
            })
            .collect();
        let fill_ctx = StrategyContext {
            symbol: &s,
            now: Timestamp(1000),
            position: &p,
            recent_fills: &[],
            latest_book: &snap,
            open_quotes: &open_quotes,
            recent_liqs: &[],
        };

        let mid = Decimal::new(10005, 1);
        let inner_bp = Decimal::from(6) / Decimal::from(10_000);
        let buy_price = Price(mid * (Decimal::ONE - inner_bp));
        let fill = Fill {
            quote_id: QuoteId::new(),
            price: buy_price,
            size: Size(Decimal::new(1, 4)),
            fee_asset: s.quote.clone(),
            fee_amount: Decimal::ZERO,
            fee_quote: Notional(Decimal::ZERO),
            side: Side::Bid,
            ts: Timestamp(1000),
            is_full: true,
            trade_id: None,
        };
        let actions = strat.on_event(&fill_ctx, &MarketEvent::Fill(fill));
        // Quote-first ordering: Quote(TP) + Quote(extension) + Cancel(outermost_opp) = 3
        assert_eq!(actions.len(), 3);
        match &actions[0] {
            Action::Quote(q) => {
                assert_eq!(q.side, Side::Ask);
                // TP distance == inner_bps (collapsed-spacing model).
                assert_eq!(q.price.0, buy_price.0 * (Decimal::ONE + inner_bp));
            }
            _ => panic!("expected TP Quote on Ask"),
        }
        match &actions[1] {
            Action::Quote(q) => {
                assert_eq!(q.side, Side::Bid);
                // Extension == outermost surviving Bid × (1 − inner_bps).
                // Outermost = level 2 = mid × (1 − 18bps).
                let outer = mid * (Decimal::ONE - Decimal::from(18) / Decimal::from(10_000));
                assert_eq!(q.price.0, outer * (Decimal::ONE - inner_bp));
            }
            _ => panic!("expected extension Quote on Bid"),
        }
        assert!(matches!(actions[2], Action::Cancel(_)));
    }

    #[test]
    fn risk_close_flattens_local_mirror_and_ignores_late_fill() {
        // A stop-loss breach must reset the local grid mirror
        // (`placed = false`, `orders` cleared) so the flatten fill
        // isn't processed as an ordinary grid fill (which would post
        // a TP re-entry right after the stop-loss) and a stale
        // outermost-id lookup doesn't replay the pre-crash ladder.
        let s = sym();
        let snap0 = book(&s, 1000, 1001);
        let mut c = cfg();
        c.stop_loss_bps = 100; // 1%
        let mut strat = LayeredGrid::new(c);
        let flat = flat_pos(&s);
        let _ = strat.on_event(
            &ctx(&s, &flat, &snap0),
            &MarketEvent::BookUpdate {
                snapshot: snap0.clone(),
            },
        );
        assert!(strat.placed);
        assert!(!strat.orders.is_empty());

        // Position sits 5%+ adverse from entry — well past the 1% SL.
        let long_pos = Position {
            symbol: s.clone(),
            size: SignedSize(Decimal::from_str_exact("0.1").unwrap()),
            avg_entry: Price(Decimal::from(1050)),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let snap1 = book(&s, 990, 991);
        let c1 = ctx(&s, &long_pos, &snap1);
        let actions = strat.on_event(
            &c1,
            &MarketEvent::BookUpdate {
                snapshot: snap1.clone(),
            },
        );
        assert!(actions.iter().any(|a| matches!(a, Action::CancelAll)));
        assert!(!strat.placed, "risk close must clear placed");
        assert!(
            strat.orders.is_empty(),
            "risk close must clear the local mirror"
        );

        // A fill lands while not placed (the flatten IOC) — it must be
        // ignored, not processed as a grid fill.
        let fill = Fill {
            quote_id: QuoteId::new(),
            price: Price(Decimal::from(990)),
            size: Size(Decimal::from_str_exact("0.1").unwrap()),
            fee_asset: s.quote.clone(),
            fee_amount: Decimal::ZERO,
            fee_quote: Notional(Decimal::ZERO),
            side: Side::Ask,
            ts: Timestamp(1),
            is_full: true,
            trade_id: None,
        };
        let fill_ctx = StrategyContext {
            symbol: &s,
            now: Timestamp(1),
            position: &flat,
            recent_fills: &[],
            latest_book: &snap1,
            open_quotes: &[],
            recent_liqs: &[],
        };
        let fill_actions = strat.on_event(&fill_ctx, &MarketEvent::Fill(fill));
        assert!(
            fill_actions.is_empty(),
            "fill while not placed must be ignored"
        );
    }
}
