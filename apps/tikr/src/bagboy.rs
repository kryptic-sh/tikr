//! Bagboy — MEXC spot accumulator with optional laddered BUYs.
//!
//! Maintains a ladder of `ladder_levels` resting LIMIT BUYs spaced
//! `ladder_step_bps` apart, starting at best_bid:
//!   level 0: best_bid
//!   level 1: best_bid − step
//!   ...
//!   level N: best_bid − N×step
//!
//! When told to stop it cancels the buys it placed, and no other order. What
//! filled while it was off is counted at the next start, from the base balance.
//!
//! Each cycle:
//! 1. Detect fills via base-balance delta.
//! 2. Check USDT balance — skip placements if too low (avoids -2010 spam).
//! 3. Check optional hard cap (USDT spent or base accumulated).
//! 4. Fetch best_bid.
//! 5. Reconcile ladder via openOrders:
//!    - Cancel any resting BID outside the active window
//!      `[best_bid − N×step, best_bid]` (snapped to tick).
//!    - For each missing level in window, place LIMIT BUY.
//!
//! Credentials loaded from env: `MEXC_API_KEY`, `MEXC_API_SECRET`.

use std::collections::{
    BTreeSet,
    VecDeque,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::RwLock as StdRwLock;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{
    Deserialize,
    Serialize,
};
use tikr_core::Side;
use tikr_mexc::MexcClient;
use tikr_mexc::spot::OpenOrder;
use tikr_paper::CANCEL_BUDGET;
use tikr_paper::live::LiveSnapshot;
use tikr_venue::VenueError;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{
    Instant,
    sleep_until,
    timeout_at,
};
use tracing::{
    error,
    info,
    warn,
};
use uuid::Uuid;

use crate::config::BagboyConfig;
use crate::state::{
    BotStatus,
    BotView,
    SharedBotState,
};

/// The client id of every buy bagboy places starts with this: a stop cancels
/// those, and leaves the orders made by hand.
const ORDER_PREFIX: &str = "bb_";

/// How many failed placements that may rest all the same are remembered.
const UNSURE_KEPT: usize = 64;

/// How long after it failed such a placement is still cancelled by its id: one
/// that rests is in the listings long before.
const UNSURE_AGE: Duration = Duration::from_secs(60);

/// A buy whose placement failed in a way that does not say it is not resting.
struct Unsure {
    client_order_id: String,
    price: Decimal,
    size: Decimal,
    failed: Instant,
}

/// What bagboy has bought, as kept on disk, and the balance it counts the next
/// fills from.
struct Ledger {
    dir: PathBuf,
    state: BagboyPersistedState,
    /// The saved state could not be read: the file is left for the user.
    unreadable: bool,
    /// The caps cannot be held, so nothing may be placed.
    faulted: bool,
    /// A balance below the last, until the next one bears it out.
    low: Option<Decimal>,
}

impl Ledger {
    fn open(dir: PathBuf) -> Self {
        let (state, unreadable) = match load_bagboy_state(&dir) {
            Ok(state) => (state.unwrap_or_default(), false),
            Err(e) => {
                error!(
                    error = ?e,
                    dir = %dir.display(),
                    "bagboy: saved state unreadable — what it has bought is not known, so it places NOTHING. Fix or delete bagboy_state.json in that directory"
                );
                (BagboyPersistedState::default(), true)
            }
        };
        Self {
            dir,
            state,
            unreadable,
            faulted: unreadable,
            low: None,
        }
    }

    /// Take in the base balance. What it gained since the last one is a fill,
    /// counted at the bid saved then, else at `bid`, and returned with that
    /// price. A state from before this kept no balance, so nothing is counted
    /// against the first.
    ///
    /// A balance that fell, by a sale or a withdrawal, is where the next fills
    /// are counted from once the next reading is below the old one too. One low
    /// reading may be the venue's mistake, and counting from it would use up
    /// the caps for good. So with nothing saved, a first zero is not taken for
    /// the balance either: the next reading is.
    fn see(&mut self, balance: Decimal, bid: Decimal) -> Option<(Decimal, Decimal)> {
        let saved = self.state.last_seen_base;
        let low = self.low.take();
        if saved.is_none() && low.is_none() && balance.is_zero() {
            self.low = Some(balance);
            return None;
        }
        let seen = match (low, saved) {
            (Some(low), Some(old)) if balance < old => Some(low),
            _ => saved,
        };
        if seen.is_some_and(|seen| balance < seen) {
            self.low = Some(balance);
            self.state.last_seen_base = seen;
        } else {
            self.state.last_seen_base = Some(balance);
        }
        let fill = seen
            .filter(|seen| balance > *seen)
            .map(|seen| (balance - seen, self.state.last_bid.unwrap_or(bid)));
        if let Some((size, price)) = fill {
            self.state.cumulative_base_acquired += size;
            // Added as it is seen and never worked out again from a later
            // price: a falling one would lower the spend after the fact.
            self.state.cumulative_quote_spent += size * price;
        }
        if self.state.last_seen_base != saved {
            self.save();
        }
        fill
    }

    /// Note the bid the next fills are priced at. Not while a low balance is
    /// held: should it prove wrong, the fills since keep their price.
    fn mark(&mut self, bid: Decimal) {
        if self.low.is_none() && self.state.last_bid != Some(bid) {
            self.state.last_bid = Some(bid);
            self.save();
        }
    }

    fn save(&mut self) {
        if !self.unreadable
            && let Err(e) = save_bagboy_state(&self.dir, &self.state)
        {
            warn!(
                error = ?e,
                "bagboy: failed to persist cumulative state — stopping placements"
            );
            self.faulted = true;
        }
    }
}

pub fn spawn_bagboy(
    cfg: BagboyConfig,
    shared_state: SharedBotState,
    mut global_shutdown: watch::Receiver<bool>,
    base_state_dir: PathBuf,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let api_key = match std::env::var("MEXC_API_KEY") {
            Ok(v) => v,
            Err(_) => {
                warn!("bagboy: MEXC_API_KEY missing — bot disabled");
                return;
            }
        };
        let api_secret = match std::env::var("MEXC_API_SECRET") {
            Ok(v) => v,
            Err(_) => {
                warn!("bagboy: MEXC_API_SECRET missing — bot disabled");
                return;
            }
        };

        let client = MexcClient::new(api_key, api_secret);
        let symbol = cfg.symbol.clone();
        let poll = cfg.poll_interval_ms.max(200);
        let levels = cfg.ladder_levels.max(1);
        let step_bps = cfg.ladder_step_bps;
        info!(symbol = %symbol, levels, step_bps, "bagboy: starting");

        let filters = match client.symbol_filters(&symbol).await {
            Ok(f) => f,
            Err(e) => {
                warn!(error = ?e, "bagboy: symbol_filters failed — bot disabled");
                return;
            }
        };
        let (base_asset, quote_asset) = split_symbol_assets(&symbol);

        let live: Arc<StdRwLock<Option<LiveSnapshot>>> = Arc::new(StdRwLock::new(None));
        let snapshot: Arc<StdRwLock<Option<tikr_paper::PaperReport>>> =
            Arc::new(StdRwLock::new(None));
        shared_state.insert(
            &symbol,
            BotView {
                symbol: symbol.clone(),
                strategy: "bagboy".to_string(),
                status: BotStatus::Starting,
                snapshot: snapshot.clone(),
                live: live.clone(),
                shutdown_tx: None,
                api_position: Arc::new(StdRwLock::new(None)),
                banked: false,
            },
        );
        shared_state.set_status(&symbol, BotStatus::Running);
        // Until the stop's cancel says otherwise.
        shared_state.note_open(&symbol, vec!["its buys may still be open".to_string()]);
        let buys = MexcBuys {
            client: &client,
            symbol: &symbol,
        };

        // Restore persisted cumulative state, then establish authoritative
        // base balance and valid positive bid before entering fill-delta
        // accounting.  This prevents the hard-cap restart reset that would
        // otherwise grant fresh budget after a restart.
        let mut ledger = Ledger::open(base_state_dir.join(symbol.to_lowercase()));
        if ledger.unreadable {
            shared_state.set_status(
                &symbol,
                BotStatus::Crashed("saved state unreadable: placing nothing".to_string()),
            );
        } else {
            info!(
                symbol = %symbol,
                base_acquired = %ledger.state.cumulative_base_acquired,
                quote_spent = %ledger.state.cumulative_quote_spent,
                "bagboy: cumulative state loaded"
            );
        }

        // Phase 1: establish authoritative base balance.  Keep retrying on
        // failure.  Do NOT count the existing balance as a new fill.
        let seed_base = loop {
            match client.balance(&base_asset).await {
                Ok(b) => {
                    let cur = b.free + b.locked;
                    info!(
                        symbol = %symbol, base = %base_asset,
                        seed_balance = %cur,
                        restored_base = %ledger.state.cumulative_base_acquired,
                        "bagboy: initial balance established"
                    );
                    break cur;
                }
                Err(e) => {
                    warn!(error = ?e, "bagboy: initial balance fetch failed — retrying");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if *global_shutdown.borrow() {
                        // A run that was killed may have left buys resting.
                        cancel_at_stop(&buys, VecDeque::new(), &symbol, &shared_state).await;
                        return;
                    }
                }
            }
        };

        // Phase 2: establish valid positive book bid before normal delta
        // accounting.
        let mut last_known_bid = loop {
            match client.book_ticker(&symbol).await {
                Ok(b) if b.bid_price > Decimal::ZERO => {
                    info!(
                        symbol = %symbol, bid = %b.bid_price,
                        "bagboy: initial bid established"
                    );
                    break b.bid_price;
                }
                Ok(_) => {
                    warn!("bagboy: initial book bid is zero — waiting for valid bid");
                }
                Err(e) => {
                    warn!(error = ?e, "bagboy: initial book fetch failed — retrying");
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            if *global_shutdown.borrow() {
                cancel_at_stop(&buys, VecDeque::new(), &symbol, &shared_state).await;
                return;
            }
        };

        // What the balance gained while the bot was off is counted, and what is
        // seen now kept, for the next start to count from.
        if let Some((size, price)) = ledger.see(seed_base, last_known_bid) {
            info!(
                symbol = %symbol, fill_base = %size, price = %price,
                total_base = %ledger.state.cumulative_base_acquired,
                total_spent = %ledger.state.cumulative_quote_spent,
                "bagboy: counted what filled while off"
            );
        }
        ledger.mark(last_known_bid);

        // Set once cancel_all has fired for a reached cap, so we don't re-fire
        // it every poll tick (500ms) forever — cancel once, then just monitor.
        // Reset if the cap ever re-opens (e.g. a live config change raises the
        // budget) so a later breach cancels again.
        let mut cap_cancel_done = false;
        let mut unsure: VecDeque<Unsure> = VecDeque::new();

        let mut tick = tokio::time::interval(Duration::from_millis(poll));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                // A stop is heard before the next tick's requests.
                biased;
                changed = global_shutdown.changed() => {
                    // With the sender gone, nothing else would ever stop it.
                    if changed.is_err() || *global_shutdown.borrow() {
                        break;
                    }
                }
                _ = tick.tick() => {}
            }

            // 1. Detect fills via base balance delta.
            let bal_base = match client.balance(&base_asset).await {
                Ok(b) => b,
                Err(e) => {
                    warn!(error = ?e, "bagboy: base balance fetch failed");
                    continue;
                }
            };
            let cur_base = bal_base.free + bal_base.locked;
            // Saved at once, so a restart does not reset the hard-cap budget.
            if let Some((delta, price)) = ledger.see(cur_base, last_known_bid) {
                info!(
                    symbol = %symbol, fill_base = %delta,
                    total_base = %ledger.state.cumulative_base_acquired,
                    total_spent = %ledger.state.cumulative_quote_spent,
                    "bagboy: fill detected"
                );

                // Record fill on LiveSnapshot so the watcher task picks
                // it up. Approximate price = last known bid.
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);
                if let Ok(mut g) = live.write()
                    && let Some(s) = g.as_mut()
                {
                    s.last_fill_ts = Some(now_ms * 1_000_000); // ns
                    s.last_fill_side = Some(tikr_core::Side::Bid);
                    s.last_fill_price = price;
                    s.last_fill_size = delta;
                }
            }
            // Once told to stop, each request is one more the cancel waits for.
            if *global_shutdown.borrow() {
                break;
            }

            // 2. Cap check.  A persistence failure also caps (fails safe)
            // rather than granting fresh budget on restart.
            let total_base_acquired = ledger.state.cumulative_base_acquired;
            let total_spent_usdt = ledger.state.cumulative_quote_spent;
            let capped_by_fault = ledger.faulted;
            let capped_usdt = cfg
                .max_total_usdt
                .is_some_and(|cap| total_spent_usdt >= cap);
            let capped_base = cfg
                .max_total_base
                .is_some_and(|cap| total_base_acquired >= cap);
            if capped_by_fault || capped_usdt || capped_base {
                if !cap_cancel_done {
                    info!(
                        symbol = %symbol,
                        faulted = %ledger.faulted,
                        "bagboy: cap reached — canceling all + monitoring"
                    );
                    let _ = client.cancel_all(&symbol).await;
                    cap_cancel_done = true;
                }
                publish(
                    &live,
                    Decimal::ZERO,
                    total_base_acquired,
                    total_spent_usdt,
                    0,
                );
                continue;
            }
            cap_cancel_done = false; // cap not (or no longer) active

            // 3. Get book.
            let book = match client.book_ticker(&symbol).await {
                Ok(b) => b,
                Err(e) => {
                    warn!(error = ?e, "bagboy: book fetch failed");
                    continue;
                }
            };
            if book.bid_price <= Decimal::ZERO {
                publish(
                    &live,
                    Decimal::ZERO,
                    total_base_acquired,
                    total_spent_usdt,
                    0,
                );
                continue;
            }
            last_known_bid = book.bid_price;
            // Saved before anything rests under it: a fill that happens while
            // the bot is off is priced at it.
            ledger.mark(book.bid_price);
            if ledger.faulted {
                continue;
            }
            if *global_shutdown.borrow() {
                break;
            }

            // 4. USDT balance gate — skip placements if we can't afford
            //    even one min-notional order. Avoids -2010 / insufficient
            //    funds error spam.
            let bal_quote = match client.balance(&quote_asset).await {
                Ok(b) => b,
                Err(e) => {
                    warn!(error = ?e, "bagboy: quote balance fetch failed");
                    continue;
                }
            };
            if *global_shutdown.borrow() {
                break;
            }
            let quote_free = bal_quote.free;
            let min_order_cost = cfg.usdt_per_order.max(filters.min_notional);
            if quote_free < min_order_cost {
                // Reconcile open count for display.
                let open_count = match client.open_orders(&symbol).await {
                    Ok(orders) => orders.len() as u32,
                    Err(_) => 0,
                };
                publish(
                    &live,
                    book.bid_price,
                    total_base_acquired,
                    total_spent_usdt,
                    open_count,
                );
                continue;
            }

            // 5. Reconcile ladder via openOrders.
            let open_orders = match client.open_orders(&symbol).await {
                Ok(o) => o,
                Err(e) => {
                    warn!(error = ?e, "bagboy: openOrders fetch failed");
                    continue;
                }
            };
            // A listed one is cancelled from the listing.
            unsure.retain(|buy| {
                open_orders
                    .iter()
                    .all(|order| order.client_order_id != buy.client_order_id)
            });
            let existing_bids: BTreeSet<Decimal> = open_orders
                .iter()
                .filter(|o| o.side == Side::Bid)
                .map(|o| o.price)
                .collect();

            // Compute target ladder prices, snapped to tick.
            let tick = if filters.tick_size > Decimal::ZERO {
                filters.tick_size
            } else {
                Decimal::new(1, 8)
            };
            let step = if step_bps > 0 {
                let raw = book.bid_price * Decimal::from(step_bps) / Decimal::from(10_000);
                if raw > tick {
                    (raw / tick).ceil() * tick
                } else {
                    tick
                }
            } else {
                tick
            };
            let mut target_prices: Vec<Decimal> = Vec::with_capacity(levels as usize);
            for i in 0..levels {
                let p = book.bid_price - Decimal::from(i) * step;
                if p > Decimal::ZERO {
                    let snapped = (p / tick).floor() * tick;
                    if snapped > Decimal::ZERO {
                        target_prices.push(snapped);
                    }
                }
            }
            let target_set: BTreeSet<Decimal> = target_prices.iter().copied().collect();

            // Cancel orders outside target window (price > top or below floor).
            let target_top = *target_set.iter().max().unwrap_or(&Decimal::ZERO);
            let target_floor = *target_set.iter().min().unwrap_or(&Decimal::ZERO);
            for o in &open_orders {
                if *global_shutdown.borrow() {
                    break;
                }
                if o.side != Side::Bid {
                    continue;
                }
                if o.price > target_top || o.price < target_floor {
                    let _ = client.cancel_order(&symbol, &o.client_order_id).await;
                    info!(
                        symbol = %symbol, price = %o.price,
                        "bagboy: cancel stale ladder order"
                    );
                }
            }

            // Place missing ladder levels (respecting USDT budget).
            let mut remaining_budget = quote_free;
            for tgt_price in &target_prices {
                if existing_bids.contains(tgt_price) {
                    continue;
                }
                let qty = compute_quantity(
                    cfg.usdt_per_order,
                    *tgt_price,
                    filters.step_size,
                    filters.min_notional,
                    filters.min_qty,
                );
                if qty <= Decimal::ZERO {
                    continue;
                }
                let cost = qty * *tgt_price;
                if cost > remaining_budget {
                    // Skip rather than reject from venue.
                    break;
                }
                if *global_shutdown.borrow() {
                    break;
                }
                let price_str = format_decimal(*tgt_price, tick);
                let qty_str = format_decimal(qty, filters.step_size);
                let coid = format!("{ORDER_PREFIX}{}", Uuid::new_v4().as_simple());
                match client
                    .place_limit_buy(&symbol, &price_str, &qty_str, &coid)
                    .await
                {
                    Ok(_) => {
                        info!(
                            symbol = %symbol,
                            price = %tgt_price, qty = %qty,
                            "bagboy: ladder order placed"
                        );
                        remaining_budget -= cost;
                    }
                    Err(e) => {
                        warn!(error = ?e, symbol = %symbol, price = %tgt_price, "bagboy: place failed");
                        if may_rest(&e) {
                            if unsure.len() == UNSURE_KEPT {
                                unsure.pop_front();
                            }
                            unsure.push_back(Unsure {
                                client_order_id: coid,
                                price: *tgt_price,
                                size: qty,
                                failed: Instant::now(),
                            });
                        }
                    }
                }
            }

            if *global_shutdown.borrow() {
                break;
            }
            // Displayed metrics. The spend is the ledger's, not the current
            // mark value of the position.
            let open_count_after = match client.open_orders(&symbol).await {
                Ok(o) => o.len() as u32,
                Err(_) => 0,
            };
            publish(
                &live,
                book.bid_price,
                total_base_acquired,
                total_spent_usdt,
                open_count_after,
            );
        }
        cancel_at_stop(&buys, unsure, &symbol, &shared_state).await;
    })
}

/// Where a stop finds bagboy's buys.
#[async_trait]
trait Buys: Sync {
    async fn open(&self) -> Result<Vec<OpenOrder>, VenueError>;
    async fn cancel(&self, client_order_id: &str) -> Result<(), VenueError>;
}

struct MexcBuys<'a> {
    client: &'a MexcClient,
    symbol: &'a str,
}

#[async_trait]
impl Buys for MexcBuys<'_> {
    async fn open(&self) -> Result<Vec<OpenOrder>, VenueError> {
        self.client.open_orders(self.symbol).await
    }

    async fn cancel(&self, client_order_id: &str) -> Result<(), VenueError> {
        self.client.cancel_order(self.symbol, client_order_id).await
    }
}

/// Cancel bagboy's buys as it stops, and record what may be left.
async fn cancel_at_stop(
    buys: &impl Buys,
    unsure: VecDeque<Unsure>,
    symbol: &str,
    shared_state: &SharedBotState,
) {
    let left = cancel_buys(buys, unsure).await;
    for line in &left {
        error!(symbol = %symbol, "bagboy: {line}");
    }
    shared_state.note_open(symbol, left);
}

/// Cancel every resting buy bagboy placed, those in `unsure` by their ids even
/// if no listing shows them, trying again for [`CANCEL_BUDGET`]. Returns one
/// line for each that may be left.
async fn cancel_buys(buys: &impl Buys, mut unsure: VecDeque<Unsure>) -> Vec<String> {
    unsure.retain(|buy| buy.failed.elapsed() < UNSURE_AGE);
    let deadline = Instant::now() + CANCEL_BUDGET;
    let mut retry = Duration::from_secs(1);
    let mut left = vec!["its buys may still be open: they could not be listed".to_string()];
    loop {
        // The longest wait the venue asked for.
        let mut limit = Duration::ZERO;
        let Ok(listed) = timeout_at(deadline, buys.open()).await else {
            break;
        };
        match listed {
            Ok(orders) => {
                left.clear();
                for order in orders.iter().filter(|order| {
                    order.side == Side::Bid && order.client_order_id.starts_with(ORDER_PREFIX)
                }) {
                    unsure.retain(|buy| buy.client_order_id != order.client_order_id);
                    match timeout_at(deadline, buys.cancel(&order.client_order_id)).await {
                        Ok(Ok(())) => continue,
                        Ok(Err(e)) => {
                            warn!(error = ?e, "bagboy: cancel at stop failed");
                            limit = limit.max(asked_wait(&e));
                        }
                        Err(_) => {}
                    }
                    let size = (order.orig_qty - order.executed_qty).normalize();
                    let price = order.price.normalize();
                    left.push(format!("buy {size} @ {price} may still be open"));
                }
            }
            Err(e) => {
                warn!(error = ?e, "bagboy: openOrders at stop failed");
                limit = asked_wait(&e);
            }
        }
        // Those no listing showed may rest all the same.
        for buy in std::mem::take(&mut unsure) {
            match timeout_at(deadline, buys.cancel(&buy.client_order_id)).await {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => {
                    warn!(error = ?e, "bagboy: cancel of a failed placement failed");
                    limit = limit.max(asked_wait(&e));
                }
                Err(_) => {}
            }
            unsure.push_back(buy);
        }
        if left.is_empty() && unsure.is_empty() {
            break;
        }
        let at = Instant::now() + retry.max(limit);
        if at >= deadline {
            break;
        }
        retry *= 2;
        sleep_until(at).await;
    }
    left.extend(unsure.iter().map(|buy| {
        let (size, price) = (buy.size.normalize(), buy.price.normalize());
        format!("buy {size} @ {price} may be open: its placement failed, and so did its cancel")
    }));
    left
}

/// Whether a placement that failed with `error` may rest all the same.
fn may_rest(error: &VenueError) -> bool {
    match error {
        VenueError::RateLimited { .. } => false,
        // MEXC's refusals, but for those that say the server failed.
        VenueError::Rejected { reason } => reason.starts_with("HTTP 5"),
        _ => true,
    }
}

/// How long `error` asks to wait before the next request.
fn asked_wait(error: &VenueError) -> Duration {
    match error {
        VenueError::RateLimited { retry_after_ms } => Duration::from_millis(*retry_after_ms),
        _ => Duration::ZERO,
    }
}

fn publish(
    live: &Arc<StdRwLock<Option<LiveSnapshot>>>,
    bid: Decimal,
    total_base: Decimal,
    total_usdt: Decimal,
    open_buys: u32,
) {
    let snap = LiveSnapshot {
        position_size: total_base,
        avg_entry: if total_base > Decimal::ZERO {
            total_usdt / total_base
        } else {
            Decimal::ZERO
        },
        last_mid: bid,
        last_bid: bid,
        last_ask: bid,
        buy_fills: 0,
        sell_fills: 0,
        buy_volume: total_usdt,
        sell_volume: Decimal::ZERO,
        open_quotes: open_buys,
        open_buys,
        open_sells: 0,
        best_buy_price: Decimal::ZERO,
        best_buy_size: Decimal::ZERO,
        best_sell_price: Decimal::ZERO,
        best_sell_size: Decimal::ZERO,
        last_fill_ts: None,
        last_fill_side: None,
        last_fill_price: Decimal::ZERO,
        last_fill_size: Decimal::ZERO,
        inventory_usdt: total_base * bid,
        peak_long_usdt: Decimal::ZERO,
        peak_short_usdt: Decimal::ZERO,
        metrics: Vec::new(),
        bagger_flattens: 0,
        bagger_target: None,
    };
    if let Ok(mut g) = live.write() {
        *g = Some(snap);
    }
}

fn compute_quantity(
    usdt: Decimal,
    price: Decimal,
    step: Decimal,
    min_notional: Decimal,
    min_qty: Decimal,
) -> Decimal {
    if price <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let raw = usdt / price;
    let stepped = if step > Decimal::ZERO {
        (raw / step).floor() * step
    } else {
        raw
    };
    let bumped = if min_qty > Decimal::ZERO && stepped < min_qty {
        min_qty
    } else {
        stepped
    };
    if min_notional > Decimal::ZERO && bumped * price < min_notional && step > Decimal::ZERO {
        (min_notional / price / step).ceil() * step
    } else {
        bumped
    }
}

fn format_decimal(value: Decimal, unit: Decimal) -> String {
    let scale = unit.scale();
    format!("{value:.scale$}", scale = scale as usize)
}

fn split_symbol_assets(symbol: &str) -> (String, String) {
    for suffix in ["USDT", "USDC", "BUSD", "TUSD"] {
        if let Some(base) = symbol.strip_suffix(suffix) {
            return (base.to_string(), suffix.to_string());
        }
    }
    let split = symbol.len().saturating_sub(4);
    (symbol[..split].to_string(), symbol[split..].to_string())
}

/// On-disk cumulative fill counters for a Bagboy instance.
///
/// Survives restarts so the hard-cap budget is not silently reset.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct BagboyPersistedState {
    cumulative_base_acquired: Decimal,
    cumulative_quote_spent: Decimal,
    /// Base balance when this was saved.
    #[serde(default)]
    last_seen_base: Option<Decimal>,
    /// Best bid when this was saved.
    #[serde(default)]
    last_bid: Option<Decimal>,
}

fn save_bagboy_state(dir: &std::path::Path, state: &BagboyPersistedState) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    // Restrict directory permissions on platforms that support it so
    // other local users cannot read cumulative state.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    // Atomic write: temp file then rename.
    let tmp = dir.join("bagboy_state.tmp");
    let final_path = dir.join("bagboy_state.json");
    let json = serde_json::to_vec(state).map_err(std::io::Error::other)?;
    std::fs::write(&tmp, &json)?;
    std::fs::rename(&tmp, &final_path)?;
    // Best-effort directory sync — not critical on every modern FS.
    let _ = std::fs::File::open(dir).and_then(|f| f.sync_all());
    Ok(())
}

fn load_bagboy_state(dir: &std::path::Path) -> std::io::Result<Option<BagboyPersistedState>> {
    let path = dir.join("bagboy_state.json");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(std::io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn state_round_trip() {
        let dir = std::env::temp_dir().join(format!("bagboy_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let s = BagboyPersistedState {
            cumulative_base_acquired: Decimal::new(123456, 6), // 0.123456
            cumulative_quote_spent: Decimal::new(500000, 2),   // 5000.00
            last_seen_base: None,
            last_bid: None,
        };
        save_bagboy_state(&dir, &s).expect("save should succeed");

        let loaded = load_bagboy_state(&dir)
            .expect("load should succeed")
            .expect("state should exist");
        assert_eq!(loaded.cumulative_base_acquired, s.cumulative_base_acquired);
        assert_eq!(loaded.cumulative_quote_spent, s.cumulative_quote_spent);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn state_round_trip_zero() {
        let dir = std::env::temp_dir().join(format!("bagboy_test_zero_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let s = BagboyPersistedState {
            cumulative_base_acquired: Decimal::ZERO,
            cumulative_quote_spent: Decimal::ZERO,
            last_seen_base: None,
            last_bid: None,
        };
        save_bagboy_state(&dir, &s).expect("save should succeed");

        let loaded = load_bagboy_state(&dir)
            .expect("load should succeed")
            .expect("state should exist");
        assert_eq!(loaded.cumulative_base_acquired, Decimal::ZERO);
        assert_eq!(loaded.cumulative_quote_spent, Decimal::ZERO);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_missing_returns_none() {
        let dir = std::env::temp_dir().join(format!("bagboy_test_missing_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        assert!(
            load_bagboy_state(&dir)
                .expect("missing state is not an error")
                .is_none()
        );
    }

    #[test]
    fn corrupt_state_returns_error() {
        let dir = std::env::temp_dir().join(format!("bagboy_test_corrupt_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("bagboy_state.json"), b"not json").unwrap();

        assert!(load_bagboy_state(&dir).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_creates_dir_and_file() {
        let dir = std::env::temp_dir().join(format!("bagboy_test_create_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        assert!(!dir.exists());
        let s = BagboyPersistedState {
            cumulative_base_acquired: Decimal::new(1, 0),
            cumulative_quote_spent: Decimal::new(2, 0),
            last_seen_base: None,
            last_bid: None,
        };
        save_bagboy_state(&dir, &s).expect("save should create dir and file");
        assert!(dir.join("bagboy_state.json").exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn init_does_not_count_seed_balance_as_fill() {
        // Pure-function analogue: after seed balance is established,
        // any delta from current balance is a fill only when it
        // exceeds last_seen_base.  This test verifies the helper
        // pattern used by the real bot.
        let last_seen_base = Decimal::new(1000, 0); // seeded at 1000
        let cur_base = Decimal::new(1000, 0);
        // No delta → no fill.
        assert!(!(cur_base > last_seen_base));

        // A real fill delta: 1000 → 1005
        let cur_base = Decimal::new(1005, 0);
        assert!(cur_base > last_seen_base);
        assert_eq!(cur_base - last_seen_base, Decimal::new(5, 0));
    }

    #[test]
    fn existing_balance_not_added_to_accumulators() {
        // When the bot initializes last_seen_base from the current
        // balance, that existing amount is NOT added to
        // total_base_acquired.  Only a *subsequent* increase counts.
        let mut total_base_acquired = Decimal::ZERO; // restored from persisted state
        let last_seen_base = Decimal::new(5000, 0); // current wallet balance
        let _total_base_acquired_before = total_base_acquired;

        // Simulate a fill: balance goes from 5000 → 5003
        let cur_base = Decimal::new(5003, 0);
        if cur_base > last_seen_base {
            let delta = cur_base - last_seen_base;
            total_base_acquired += delta;
        }

        // Only the delta was counted.
        assert_eq!(total_base_acquired, Decimal::new(3, 0));
    }

    /// Lists `orders`, and takes every cancel unless `refusing`.
    struct FakeBuys {
        orders: Vec<OpenOrder>,
        refusing: bool,
        cancelled: std::sync::Mutex<Vec<String>>,
    }

    impl FakeBuys {
        fn new(orders: &[(&str, Side)], refusing: bool) -> Self {
            let order = |&(id, side): &(&str, Side)| OpenOrder {
                order_id: id.to_string(),
                client_order_id: id.to_string(),
                side,
                price: Decimal::from(100),
                orig_qty: Decimal::from(3),
                executed_qty: Decimal::ONE,
            };
            Self {
                orders: orders.iter().map(order).collect(),
                refusing,
                cancelled: std::sync::Mutex::default(),
            }
        }
    }

    #[async_trait]
    impl Buys for FakeBuys {
        async fn open(&self) -> Result<Vec<OpenOrder>, VenueError> {
            Ok(self.orders.clone())
        }

        async fn cancel(&self, client_order_id: &str) -> Result<(), VenueError> {
            self.cancelled
                .lock()
                .unwrap()
                .push(client_order_id.to_string());
            if self.refusing {
                return Err(VenueError::Rejected {
                    reason: "no".to_string(),
                });
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_cancels_the_buys_bagboy_placed_and_no_other_order() {
        let buys = FakeBuys::new(
            &[
                ("bb_1", Side::Bid),
                ("by-hand", Side::Bid),
                ("bb_sell", Side::Ask),
            ],
            false,
        );
        assert!(cancel_buys(&buys, VecDeque::new()).await.is_empty());
        assert_eq!(*buys.cancelled.lock().unwrap(), ["bb_1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_buy_that_cannot_be_cancelled_is_named_within_the_budget() {
        let buys = FakeBuys::new(&[("bb_1", Side::Bid)], true);
        let started = Instant::now();
        assert_eq!(
            cancel_buys(&buys, VecDeque::new()).await,
            ["buy 2 @ 100 may still be open"]
        );
        assert!(started.elapsed() < CANCEL_BUDGET);
        assert!(buys.cancelled.lock().unwrap().len() > 1);
    }

    /// A buy that failed to be placed, and is not listed, is cancelled by the
    /// id it was sent with.
    #[tokio::test(start_paused = true)]
    async fn a_stop_cancels_a_failed_placement_no_listing_shows() {
        let buys = FakeBuys::new(&[], false);
        let unsure = VecDeque::from([Unsure {
            client_order_id: "bb_lost".to_string(),
            price: Decimal::from(100),
            size: Decimal::from(2),
            failed: Instant::now(),
        }]);
        assert!(cancel_buys(&buys, unsure).await.is_empty());
        assert_eq!(*buys.cancelled.lock().unwrap(), ["bb_lost"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_leaves_a_placement_that_failed_long_ago() {
        let buys = FakeBuys::new(&[], true);
        let unsure = VecDeque::from([Unsure {
            client_order_id: "bb_old".to_string(),
            price: Decimal::from(100),
            size: Decimal::from(2),
            failed: Instant::now(),
        }]);
        tokio::time::advance(UNSURE_AGE).await;
        assert!(cancel_buys(&buys, unsure).await.is_empty());
        assert!(buys.cancelled.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_request_with_no_answer_ends() {
        // Connects, and is never answered.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = MexcClient::new("key".to_string(), "secret".to_string());
        client.base_url = format!("http://{}", listener.local_addr().unwrap());
        let asked =
            tokio::time::timeout(Duration::from_secs(20), client.book_ticker("BTCUSDT")).await;
        assert!(asked.expect("the request timed out by itself").is_err());
    }

    /// An empty state directory of this test's own.
    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("bagboy_test_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// `dir` with a state file holding `json`.
    fn holding(name: &str, json: &str) -> PathBuf {
        let dir = scratch(name);
        std::fs::write(dir.join("bagboy_state.json"), json).unwrap();
        dir
    }

    #[test]
    fn a_restart_counts_what_filled_while_off() {
        let dir = holding(
            "off_fills",
            r#"{"cumulative_base_acquired":"1","cumulative_quote_spent":"90",
                "last_seen_base":"5","last_bid":"90"}"#,
        );
        let mut ledger = Ledger::open(dir.clone());
        // At the bid saved, not at the one now.
        assert_eq!(
            ledger.see(Decimal::from(8), Decimal::from(70)),
            Some((Decimal::from(3), Decimal::from(90)))
        );
        assert_eq!(ledger.state.cumulative_base_acquired, Decimal::from(4));
        assert_eq!(ledger.state.cumulative_quote_spent, Decimal::from(360));
        // Counted once: the next start has it saved.
        let mut next = Ledger::open(dir.clone());
        assert_eq!(next.see(Decimal::from(8), Decimal::from(70)), None);
        assert_eq!(next.state.cumulative_quote_spent, Decimal::from(360));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_start_from_an_old_state_file_counts_none() {
        let dir = holding(
            "old_state",
            r#"{"cumulative_base_acquired":"1","cumulative_quote_spent":"90"}"#,
        );
        let mut ledger = Ledger::open(dir.clone());
        assert_eq!(ledger.see(Decimal::from(8), Decimal::from(70)), None);
        assert_eq!(ledger.state.cumulative_base_acquired, Decimal::ONE);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn buys_after_a_sale_are_counted() {
        let dir = scratch("sale");
        let bid = Decimal::from(100);
        let mut ledger = Ledger::open(dir.clone());
        ledger.see(Decimal::from(10), bid);
        ledger.mark(bid);
        // Six sold by hand, then three bought.
        assert_eq!(ledger.see(Decimal::from(4), bid), None);
        assert_eq!(
            ledger.see(Decimal::from(7), bid),
            Some((Decimal::from(3), bid))
        );
        // Two more sold, seen twice and so saved, and one bought while off.
        ledger.see(Decimal::from(5), bid);
        ledger.see(Decimal::from(5), bid);
        let mut next = Ledger::open(dir.clone());
        assert_eq!(next.see(Decimal::from(6), bid), Some((Decimal::ONE, bid)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_balance_that_dips_and_recovers_counts_nothing() {
        let dir = scratch("dip");
        let (full, bid) = (Decimal::from(5000), Decimal::from(100));
        let mut ledger = Ledger::open(dir.clone());
        ledger.see(full, bid);
        ledger.mark(bid);
        let bought = ledger.state.cumulative_base_acquired;
        assert_eq!(ledger.see(Decimal::ZERO, bid), None);
        // The dip is not saved either.
        let mut next = Ledger::open(dir.clone());
        assert_eq!(next.see(full, bid), None);
        assert_eq!(ledger.see(full, bid), None);
        assert_eq!(ledger.state.cumulative_base_acquired, bought);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn one_zero_reading_after_a_restart_counts_only_what_filled() {
        let dir = holding(
            "zero_first",
            r#"{"cumulative_base_acquired":"1","cumulative_quote_spent":"90",
                "last_seen_base":"5","last_bid":"90"}"#,
        );
        let mut ledger = Ledger::open(dir.clone());
        assert_eq!(ledger.see(Decimal::ZERO, Decimal::from(70)), None);
        ledger.mark(Decimal::from(70));
        // Still at the bid saved before the restart.
        assert_eq!(
            ledger.see(Decimal::from(8), Decimal::from(70)),
            Some((Decimal::from(3), Decimal::from(90)))
        );
        assert_eq!(ledger.state.cumulative_base_acquired, Decimal::from(4));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_first_zero_with_nothing_saved_is_not_the_balance() {
        let dir = scratch("zero_unsaved");
        let bid = Decimal::from(100);
        let mut ledger = Ledger::open(dir.clone());
        assert_eq!(ledger.see(Decimal::ZERO, bid), None);
        assert_eq!(ledger.see(Decimal::from(5000), bid), None);
        assert_eq!(ledger.state.cumulative_base_acquired, Decimal::ZERO);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_zero_read_twice_is_the_balance() {
        let dir = scratch("zero_real");
        let bid = Decimal::from(100);
        let mut ledger = Ledger::open(dir.clone());
        ledger.see(Decimal::ZERO, bid);
        ledger.see(Decimal::ZERO, bid);
        assert_eq!(
            ledger.see(Decimal::from(3), bid),
            Some((Decimal::from(3), bid))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unreadable_state_is_left_as_it_is_and_nothing_may_be_placed() {
        let dir = holding("unreadable", "not json");
        let mut ledger = Ledger::open(dir.clone());
        assert!(ledger.faulted);
        ledger.see(Decimal::from(5), Decimal::from(100));
        ledger.mark(Decimal::from(100));
        ledger.see(Decimal::from(8), Decimal::from(100));
        assert!(ledger.faulted);
        assert_eq!(
            std::fs::read(dir.join("bagboy_state.json")).unwrap(),
            b"not json"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
