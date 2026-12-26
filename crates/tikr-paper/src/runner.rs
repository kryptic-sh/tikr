//! Paper-trading runner — live `Venue` → `Strategy` → `FillSim` → `PaperReport`.
//!
//! # Two modes
//!
//! **Paper mode** (`external_fills = None`): fills are synthesized by
//! [`FillSim`] based on the market-event stream. No real orders are placed.
//!
//! **Live mode** (`external_fills = Some(rx)`): fills arrive over the
//! `external_fills` receiver (e.g. from a Hyperliquid `userEvents` WS task).
//! The [`FillSim`] is still wired for actions (so the strategy's `on_action`
//! results are tracked) but the fills it would synthesize are discarded — real
//! exchange fills drive the tracker instead.

use crate::alerts::{
    Alert,
    AlertSink,
};
use crate::live::LiveSnapshot;
use crate::position_cap::PositionCap;
use crate::report::{
    PaperReport,
    SCHEMA_VERSION,
};
use crate::state;
use futures::StreamExt;
use rust_decimal::MathematicalOps;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::time::Duration;
use tikr_backtest::fill_sim::FillSim;
use tikr_backtest::liquidation::{
    LiquidationConfig,
    LiquidationModel,
};
use tikr_backtest::pnl::PositionTracker;
use tikr_core::{
    Decimal,
    Fill,
    LiqEvent,
    MarketEvent,
    Notional,
    Position,
    Price,
    Side,
    SignedSize,
    Snapshot,
    Symbol,
    Timestamp,
};
use tikr_risk::{
    RiskContext,
    RiskDecision,
    RiskGate,
};
use tikr_strategy::{
    Strategy,
    StrategyContext,
};
use tikr_venue::{
    QuoteId,
    QuoteIntent,
    Venue,
};
use tokio::sync::{
    mpsc,
    watch,
};
// Tokio's clock, not the standard one: a test with paused time can move it past
// the cooldowns.
use tokio::time::Instant;
use tracing::{
    debug,
    info,
    warn,
};
use uuid::Uuid;

use crate::bagger_order::{
    BAGGER_FLATTEN_COOLDOWN_NS,
    BaggerOrder,
};
use crate::dispatch::{
    LiveDispatch,
    Market,
};
use crate::take_profit::TakeProfit;
use crate::unknown::Origin;

/// REST `userTrades` reconciliation look-back overlap. Each reconciliation
/// tick re-fetches trades back to `last_seen − this` and relies on the
/// [`TradeDedup`] set to skip the ones already applied, so an out-of-order or
/// boundary-straddling fill within this window is never missed. Also the
/// retention horizon for the dedup set (entries older than this are pruned).
const RECONCILE_LOOKBACK: Duration = Duration::from_secs(120);

/// Positions closer than this are the same one: float noise. Real drift (a
/// missed fill) is always much larger.
pub(crate) const POSITION_NOISE: Decimal = Decimal::from_parts(1, 0, 0, false, 8);

/// Current wall-clock time in nanoseconds since the UNIX epoch. Live-only
/// helper for the fill-reconciliation window; the backtest path never calls
/// it (sim time is driven by recorded event timestamps). See issue #57 for
/// the planned unified Clock abstraction.
fn wall_clock_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Bounded trade-id dedup set for live fill reconciliation. Tracks the venue
/// `trade_id`s already applied to the position tracker — from EITHER the WS
/// user-data stream OR the REST `userTrades` gap-fill path — so a fill that
/// arrives over both channels is applied exactly once. Insertion order is kept
/// so entries older than [`RECONCILE_LOOKBACK`] can be pruned, bounding memory
/// to roughly one look-back window of trades.
#[derive(Default)]
struct TradeDedup {
    seen: HashSet<u64>,
    order: VecDeque<(u64, u64)>, // (ts_ms, trade_id), oldest at the front
}

impl TradeDedup {
    /// Record `id` (observed at `ts_ms`). Returns `true` if newly inserted,
    /// `false` if it was already present (i.e. a duplicate to be skipped).
    fn insert(&mut self, id: u64, ts_ms: u64) -> bool {
        if !self.seen.insert(id) {
            return false;
        }
        self.order.push_back((ts_ms, id));
        true
    }

    /// Drop entries observed strictly before `cutoff_ms` to bound memory.
    fn prune(&mut self, cutoff_ms: u64) {
        while let Some(&(ts, id)) = self.order.front() {
            if ts >= cutoff_ms {
                break;
            }
            self.order.pop_front();
            self.seen.remove(&id);
        }
    }
}

/// Runtime configuration for [`run`].
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Directory where state snapshots land. Default `./paper_state`.
    pub state_dir: PathBuf,
    /// Snapshot cadence in events. Default 100.
    pub snapshot_every_n_events: u32,
    /// Optional profit-skim accounting: every time perp realized P&L (net
    /// of fees + prior skims) grows by `budget × skim_pct`, that chunk is
    /// "moved" to a spot wallet that buys the base asset at the last seen
    /// mid. `None` disables. See [`SkimConfig`] for semantics.
    pub skim: Option<SkimConfig>,
    /// Optional perp funding model. When `Some`, the runner accrues funding
    /// continuously against the open position at each event:
    /// `Δfunding = −position × mark × rate × (dt_secs / 28800)`.
    /// `None` disables (back-compat: no funding cost on backtests/paper).
    pub funding: Option<FundingConfig>,
    /// Optional live snapshot publication target. When `Some`, the runner
    /// writes a fresh [`PaperReport`] into the lock on the same cadence
    /// as on-disk snapshots (`snapshot_every_n_events`). Lets a dashboard
    /// or supervisor read live PnL/position state without polling
    /// `state_dir`. `None` (default) disables — runner behaves as before.
    pub snapshot_tap: Option<std::sync::Arc<std::sync::RwLock<Option<crate::PaperReport>>>>,
    /// Optional fine-grained live state publication target. When `Some`,
    /// the runner writes a fresh [`crate::LiveSnapshot`] on every fill
    /// AND every regular snapshot tick — much higher update frequency
    /// than [`Self::snapshot_tap`], which fires only at
    /// `snapshot_every_n_events`. Holds position size, open-order
    /// counts, buy/sell split, last fill, and the best bid/ask/mid for
    /// dashboards that need to refresh on every fill.
    pub live_tap: Option<std::sync::Arc<std::sync::RwLock<Option<crate::LiveSnapshot>>>>,
    /// Optional live per-order notional updates derived from account wallet
    /// balance. Strategies decide how to refresh resting orders.
    pub notional_rx: Option<watch::Receiver<Decimal>>,
    /// Optional live per-bot position-cap updates derived from the same
    /// wallet poll as `notional_rx`. Strategies that gate adds against
    /// `max_position_usdt` update their config via `on_max_position_updated`.
    /// `None` (default) = static cap (set once at spawn), and nothing held back
    /// for it. Live, no order that adds exposure goes out while the channel
    /// says [`PositionCap::Unread`], or a limit of zero or less.
    pub max_position_rx: Option<watch::Receiver<PositionCap>>,
    /// Optional live account wallet balance (same poll as `notional_rx`).
    /// Drives the take-profit threshold (`take_profit_pct` of this). `None` =
    /// take-profit disabled regardless of `take_profit_pct`.
    pub wallet_rx: Option<watch::Receiver<Decimal>>,
    /// Take-profit: when a bot's UNREALIZED P&L exceeds this percent of the
    /// account wallet balance, place a reduce-only maker limit at the touch to
    /// close HALF the position and lock in profit. `0` (default) = disabled.
    pub take_profit_pct: Decimal,
    /// Rolling-window length (seconds) for `StrategyContext::recent_liqs`.
    /// `0` (default) disables the liq window — the slice exposed to
    /// strategies is always empty even when `external_liqs` is set.
    /// LiqFade defaults to 60-300s in its config; the runner just
    /// prunes the buffer to this window so per-event memory stays
    /// bounded. Non-LiqFade strategies leave this 0.
    pub liq_window_secs: u32,
    /// Optional pre-existing position to seed the PositionTracker with.
    /// Used by the `tikr` supervisor when `--clear` is off so the
    /// tracker mirrors the venue's actual inventory (queried via
    /// `position_risk`) — otherwise the bot starts believing it's
    /// flat while the venue holds inherited inventory, and the
    /// strategy + cap + risk gates all reason against the wrong state.
    /// `None` (default) = fresh-flat start.
    pub seed_position: Option<Position>,
    /// SPOT backtest mode seed: `(cash0, units0, p0)` where
    /// - `cash0` = initial USD cash (e.g. 50% of total budget)
    /// - `units0` = initial asset units (e.g. budget/2 / P0)
    /// - `p0` = price at which the seed was "bought" (used to
    ///   compute `spot_harvest_at_start = final_value@p0 − seed_value@p0`)
    ///
    /// When `Some`, the runner:
    /// 1. Calls `fill_sim.seed_spot(cash0, units0)`.
    /// 2. Seeds the PositionTracker with `units0` long at `avg_entry = p0`
    ///    so unrealized / realized are consistent from the start.
    /// 3. Disables liquidation and funding (SPOT accounts have neither).
    ///
    /// `None` (default) = futures mode.
    pub spot_seed: Option<(Decimal, Decimal, Decimal)>,
    /// Live only: where the runner keeps the orders it may have resting that
    /// add exposure. The runner cancels nothing as it ends: whoever stops the
    /// bot does, with [`OwnOrders::cancel`](crate::OwnOrders::cancel).
    pub own_orders: crate::OwnOrders,
    /// Optional CSV file to append an equity-curve row to on every
    /// snapshot tick. Format: `ts_ns,sim_secs,fills,pos_size,realized,unrealized,fees,funding,net`.
    /// File is created + header-written on the first tick; subsequent
    /// ticks append. `None` (default) disables the curve export. Used by
    /// `compare` to dump per-preset PnL timelines for drawdown analysis.
    pub equity_csv_path: Option<PathBuf>,
    /// Initial wallet balance for backtest compounding (USDT). When
    /// `> 0` AND `order_balance_pct > 0`, the runner overrides any
    /// caller-supplied `notional_rx`/`max_position_rx` with internal
    /// watch channels driven by running balance =
    /// `initial_balance + realized - fees`. Each fill recomputes
    /// notional = `balance × order_balance_pct / 100` and max-pos =
    /// `balance × max_position_pct / 100`, sending updates that fire
    /// `Strategy::on_notional_updated` / `on_max_position_updated`.
    /// `0` (default) disables — sizing stays static from spawn.
    pub initial_balance: Decimal,
    /// Percent of running balance allocated per order (0-100). Drives
    /// notional updates when `initial_balance > 0`. Mirrors the live
    /// account poller's formula in `apps/tikr/src/main.rs`.
    pub order_balance_pct: Decimal,
    /// Percent of running balance used as the per-bot position cap
    /// (0-100). Drives max_position_usdt updates when
    /// `initial_balance > 0`.
    pub max_position_pct: Decimal,
    /// Venue-side minimum order notional (USDT). When `> 0`, the live
    /// dispatch path drops any `Action::Quote` whose `size × price`
    /// falls below this floor BEFORE calling `venue.quote()`. Defense
    /// against strategy emit paths that don't bump dust qty to meet
    /// the exchange filter (close-side pinned to residual position,
    /// risk module TP/SL on a near-empty position, etc.). `0` (default)
    /// disables the guard.
    pub min_notional: Decimal,
    /// The venue's smallest order size for this symbol. Live mode gives up a
    /// close for a position under it instead of holding new orders back for an
    /// order the venue cannot take. `0` (default) disables that.
    pub min_qty: Decimal,
    /// Strategy's expected maximum open orders. The 30s reconcile
    /// sweep nukes everything when `venue_open` exceeds this — an
    /// orphan-accumulation safety net. SS quotes at most 1/side = 2.
    /// Grid strategies like Tide with N levels per side want
    /// `2 * N` (or more if they keep deeper historical levels). `0`
    /// (default) disables the sweep entirely — useful when the
    /// strategy intentionally keeps a lot of resting orders.
    pub max_expected_open_orders: usize,
    /// Optional isolated-margin liquidation model (paper / backtest only).
    /// When `Some` AND not in live mode, the runner force-closes the open
    /// position when the mark (book-mid proxy) breaches the computed
    /// liquidation price — realizing the loss and cancelling resting orders,
    /// mirroring a real leveraged-perp blowup. Ignored in live mode (the
    /// venue performs its own liquidation). `None` (default) disables.
    pub liquidation: Option<LiquidationConfig>,
    /// Optional recorded perp mark-price series (backtest). When `Some`, the
    /// runner marks unrealized PnL, funding, and the liquidation trigger
    /// against the recorded mark at each sim timestamp instead of the order-
    /// book mid. `None` (default) → mark falls back to book mid (prior
    /// behaviour). Loaded from `mark_<BASE>_*.parquet` via
    /// [`tikr_backtest::mark::MarkSeries`].
    pub mark_series: Option<tikr_backtest::mark::MarkSeries>,
    /// Backtest only — timestamp (ns) of the last REAL event when a synthetic
    /// retrace-to-origin tail has been appended to the replay
    /// ([`tikr_backtest::replay::LoadedReplayData::with_retrace_tail`]). The
    /// runner snapshots the real NET when the stream crosses this ts, then
    /// keeps replaying the tail; `PaperReport::projected_net` reflects the
    /// post-retrace close-out (a held bag round-tripping out). `None` (default)
    /// → `projected_net == net`.
    pub retrace_boundary_ts: Option<u64>,
    /// Optional inventory-aware order-size boost (runner-side, applies to
    /// every strategy). When `Some`, the reducing side's order size is scaled
    /// up on a curve as inventory approaches the per-bot cap. `None` (default)
    /// = no boost; sizes pass through untouched. See [`InventoryBoostConfig`].
    pub inventory_boost: Option<InventoryBoostConfig>,
    /// Bag guard ("bagger") — runner-level inventory-risk layer that flattens a
    /// large one-sided bag before a swing erases its unrealized P&L (or to cap
    /// an underwater tail). Runs in BOTH live and backtest. Default mode `Off`.
    /// See [`crate::bagger::BaggerConfig`].
    pub bagger: crate::bagger::BaggerConfig,
}

/// Inventory-aware order-size boost. Scales the *inventory-reducing* side's
/// order size up on a curve as |position| approaches the cap, so the book
/// leans harder toward flattening when inventory is heavy. The inventory-
/// *growing* side is never boosted (and stays bounded by the worst-case gate
/// in [`apply_bot_inventory_cap`]). Example: short → buys (Bid) are boosted;
/// long → sells (Ask) are boosted.
///
/// The multiplier on the reducing side is
/// `1 + (max_boost_pct/100) × (|pos_notional|/cap)^curve_exponent`,
/// clamping the inventory ratio to `[0, 1]`. The denominator is the live
/// per-bot cap (`max_position_usdt`); when the cap is non-positive the boost
/// is disabled (no reference to scale against).
#[derive(Debug, Clone, Copy)]
pub struct InventoryBoostConfig {
    /// Extra order size at full inventory (|pos| == cap), as a percent of the
    /// base size. `100` ≈ up to 2× the base size when maxed; `0` disables.
    pub max_boost_pct: Decimal,
    /// Curve exponent applied to the inventory ratio (clamped `0..=1`).
    /// `1` = linear; `>1` = slow start then steep (boost concentrated near the
    /// cap); `<1` = fast early ramp. Non-positive is treated as `1`.
    pub curve_exponent: Decimal,
    /// Direction. `false` (default) = boost the inventory-**reducing** side
    /// (long → bigger sells) to flatten faster. `true` = boost the inventory-
    /// **adding** side (long → bigger buys) to average the entry toward mid as
    /// the bag fills — "avg-chase" / martingale. The two are mutually exclusive.
    pub chase: bool,
    /// Profit-gated reducing-side boost. When `true` the boost is driven by how
    /// far each reducing-side quote's price sits *past the position's average
    /// entry in the favorable direction* (long: sell above avg; short: buy
    /// below avg), NOT by `|pos|/cap`. A quote that would lock a loss (priced on
    /// the wrong side of avg) is left untouched, so the bag is only shed when
    /// the fill banks a gain. Works with the per-bot cap OFF — it needs no cap
    /// reference. Only meaningful with `chase == false` (reducing side). When
    /// `false` (default) the legacy `|pos|/cap` curve is used instead.
    pub profit_gated: bool,
    /// Profit distance past avg-entry, in bps, at which the profit-gated boost
    /// saturates to `max_boost_pct`. The per-quote ratio is
    /// `(profit_bps / profit_full_bps).clamp(0,1)^curve_exponent`. Ignored
    /// unless `profit_gated`. Non-positive disables the profit-gated boost.
    pub profit_full_bps: Decimal,
    /// Adding-side (averaging-down) boost, the mirror of the reducing boost.
    /// In `profit_gated` mode, enlarge each ADDING-side quote priced *past avg
    /// in the UNfavorable direction* (long: bids below avg; short: asks above
    /// avg) by how far underwater it sits — so the bag averages down harder the
    /// deeper price strays below your average. A tamer, position-aware cousin of
    /// `size_mult`: it only fires when actually underwater, not on a static
    /// ladder. `0` (default) disables it (reducing-only). A buy priced ABOVE avg
    /// (would worsen the average) is never enlarged.
    pub add_boost_pct: Decimal,
    /// Underwater distance past avg-entry, in bps, at which `add_boost_pct`
    /// saturates. Ignored unless `profit_gated` and `add_boost_pct > 0`.
    pub add_full_bps: Decimal,
}

/// Perp funding accrual parameters. Binance USD-M typically pays/charges
/// every 8h at 00:00 / 08:00 / 16:00 UTC; this model is continuous (smooth
/// over time) for backtest simplicity. Positive rate = longs pay shorts.
#[derive(Debug, Clone, Copy)]
pub struct FundingConfig {
    /// Funding interval in seconds (Binance USD-M = 8h = 28800). The
    /// per-event accrual prorates `rate_per_interval` by `dt / interval_secs`.
    pub interval_secs: u64,
    /// Funding rate per interval, as a signed fraction (e.g. `0.0001` =
    /// 1 bp = 0.01%). Positive = longs pay shorts. Binance caps at ±0.0075
    /// (±75 bp) but typical mid-cap pairs sit near ±0.0001.
    pub rate_per_interval: Decimal,
}

/// Profit-skim parameters. When enabled the runner reports `base_stacked`,
/// `skim_count`, `skim_total_usdt`, and the final mark-to-market account
/// value alongside the regular PnL fields.
#[derive(Debug, Clone, Copy)]
pub struct SkimConfig {
    /// Starting USDT budget held in the perp account.
    pub budget: Decimal,
    /// Skim threshold as a fraction of `budget`. `0.05` = skim every 5%
    /// gain. Each gain chunk consumes exactly `budget × skim_pct` of
    /// `profit_since_skim`.
    pub skim_pct: Decimal,
    /// Fraction of each skim chunk that moves to spot. `1.0` (classic):
    /// all profit chunk → spot. `0.5`: half → spot, half stays in perp
    /// account (compounds trading capital). `0.0`: never skim, all stays.
    pub skim_ratio: Decimal,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            state_dir: PathBuf::from("./paper_state"),
            snapshot_every_n_events: 100,
            skim: None,
            funding: None,
            snapshot_tap: None,
            live_tap: None,
            notional_rx: None,
            max_position_rx: None,
            wallet_rx: None,
            take_profit_pct: Decimal::ZERO,
            liq_window_secs: 0,
            seed_position: None,
            equity_csv_path: None,
            initial_balance: Decimal::ZERO,
            order_balance_pct: Decimal::ZERO,
            max_position_pct: Decimal::ZERO,
            min_notional: Decimal::ZERO,
            min_qty: Decimal::ZERO,
            max_expected_open_orders: 2,
            liquidation: None,
            mark_series: None,
            retrace_boundary_ts: None,
            inventory_boost: None,
            bagger: crate::bagger::BaggerConfig::default(),
            spot_seed: None,
            own_orders: Default::default(),
        }
    }
}

/// Rolling-window buffer of forced-liquidation events, drained from an
/// optional [`tokio::sync::mpsc::UnboundedReceiver`] on every market
/// event. Exposes a contiguous slice via [`Self::observe`] for
/// inclusion in [`StrategyContext::recent_liqs`].
///
/// Backtest path: caller pre-loads the channel with sorted events from
/// `LiqEventStream` (or feeds them through during replay).
/// Live path: a background task subscribes to `@forceOrder` and forwards.
///
/// The buffer holds BOTH past-and-visible events (`ts <= now`) AND
/// future events (`ts > now`, only possible in the backtest path where
/// all liqs are loaded upfront). The visible slice returned by
/// `observe` is the prefix whose timestamps are within
/// `[now - window_ns, now]`. Future events stay in the back of the
/// buffer until `now` advances past them.
struct LiqWindow {
    rx: Option<mpsc::UnboundedReceiver<LiqEvent>>,
    buffer: VecDeque<LiqEvent>,
    window_ns: u64,
}

impl LiqWindow {
    fn new(rx: Option<mpsc::UnboundedReceiver<LiqEvent>>, window_secs: u32) -> Self {
        Self {
            rx,
            buffer: VecDeque::new(),
            window_ns: (window_secs as u64).saturating_mul(1_000_000_000),
        }
    }

    /// Drain pending events from `rx` into the buffer, prune events
    /// outside the rolling window relative to `now_ns`, and return a
    /// contiguous slice of currently-visible events
    /// (`now - window_ns <= ts <= now_ns`).
    ///
    /// Returns `&[]` when the window is disabled (`window_ns == 0`) or
    /// no events are visible.
    fn observe(&mut self, now_ns: u64) -> &[LiqEvent] {
        if self.window_ns == 0 {
            return &[];
        }
        if let Some(rx) = self.rx.as_mut() {
            while let Ok(ev) = rx.try_recv() {
                self.buffer.push_back(ev);
            }
        }
        // Prune events older than the window.
        let cutoff = now_ns.saturating_sub(self.window_ns);
        while let Some(front) = self.buffer.front() {
            if front.ts.0 < cutoff {
                self.buffer.pop_front();
            } else {
                break;
            }
        }
        // Contiguousify so we can return a single slice. Cheap — the
        // buffer is bounded by `window_ns × event_rate` (tens of entries
        // typical for a 60-300s liq window).
        self.buffer.make_contiguous();
        let (head, _tail) = self.buffer.as_slices();
        // Visible prefix = events whose ts <= now. Backtest pre-loads
        // all events upfront, so the tail may hold future liqs; those
        // stay in the buffer until `now` advances.
        let visible = head.partition_point(|e| e.ts.0 <= now_ns);
        &head[..visible]
    }
}

/// Drive `strategy` against `venue.subscribe(symbol)`, returning the final
/// [`PaperReport`] when the stream ends or `shutdown` fires.
///
/// Thin wrapper over [`run_with_resume`] with no prior report and no risk gate.
///
/// # v0 limitations
///
/// - `StrategyContext.recent_fills` is always empty
/// - `StrategyContext.open_quotes` is always empty
/// - Single-symbol per call
/// - `last_mid` is zero if no `BookUpdate` ever arrived
pub async fn run<V, S>(
    venue: V,
    strategy: S,
    fill_sim: FillSim,
    symbol: Symbol,
    shutdown: watch::Receiver<bool>,
    config: RunnerConfig,
) -> PaperReport
where
    V: Venue,
    S: Strategy,
{
    run_inner(
        venue, strategy, fill_sim, symbol, shutdown, config, None, None, None, None, None,
    )
    .await
}

/// Drive `strategy` like [`run`], optionally seeding aggregate state from a
/// prior [`PaperReport`] and/or layering a [`RiskGate`] between the strategy
/// and the fill simulator.
///
/// # Resume semantics (v0 limitation)
///
/// When `resume` is `Some(prior)`, the new runner seeds:
///
/// - `realized`, `fees`, `funding` — aggregated forward from `prior`
/// - `events_processed`, `fills_emitted` — counters carry over
/// - `runtime_secs` — final report adds the new wall-clock to `prior.runtime_secs`
///
/// **Position size is reset to zero.** [`PaperReport`] only carries aggregate
/// P&L, not the raw `Position { size, avg_entry }`, so v0 resume cannot
/// reconstruct an open position. Operators must close all positions before
/// restart; otherwise unrealized P&L attribution is wrong post-resume.
/// (Position-state persistence is a future enhancement; see #32 follow-ups.)
///
/// # Risk gate
///
/// When `risk_gate` is `Some(gate)`:
/// 1. Every strategy-emitted [`tikr_strategy::Action`] is run through
///    [`RiskGate::check`] **before** the runner hands it to [`FillSim`].
///    `Allow` forwards; `Reject` logs + drops; `Halt` logs + drops (the gate
///    flips its sticky-halt state so subsequent checks return `Reject`).
/// 2. After each fill is applied to the tracker, [`RiskGate::record_fill`] is
///    called with the fill timestamp so the rolling fills-per-minute window
///    stays current.
/// 3. The final report's `risk_state` contains a clone of
///    [`RiskGate::state`].
///
/// # Alerting (#33)
///
/// When `alert_sink` is `Some(sink)`, the runner emits:
///
/// - [`Alert::Fill`] after each fill is applied to the tracker
/// - [`Alert::Halt`] when the risk gate returns `RiskDecision::Halt`
/// - [`Alert::Drawdown`] in addition to `Halt` if the halt reason contains
///   `"max_drawdown"`. The `threshold` field is a sentinel `Notional(ZERO)`
///   in v0 — the runner does not have direct access to the gate's configured
///   threshold value (a future enhancement once `RiskGate` exposes its limits
///   on the trait surface).
///
/// `ReconnectStorm`, `PositionMismatch`, and `Restart` are NOT emitted by the
/// runner in v0 — see the [`Alert`] enum rustdoc for the rationale.
///
/// Sink failures are intentionally swallowed (logged inside [`crate::alerts::MultiSink`]
/// but never propagated back to the runner) — operational alerting MUST NOT
/// crash the trading loop. See #30 for the failure-isolation decision.
///
/// # Panics
///
/// Hard-fails on `prior.schema_version != SCHEMA_VERSION`. v0 snapshots that
/// pre-date `schema_version` (i.e. from #26) are not resumable.
#[allow(clippy::too_many_arguments)]
pub async fn run_with_resume<V, S>(
    venue: V,
    strategy: S,
    fill_sim: FillSim,
    symbol: Symbol,
    shutdown: watch::Receiver<bool>,
    config: RunnerConfig,
    resume: Option<PaperReport>,
    risk_gate: Option<Box<dyn RiskGate>>,
    alert_sink: Option<Box<dyn AlertSink>>,
    external_fills: Option<mpsc::UnboundedReceiver<Fill>>,
    external_liqs: Option<mpsc::UnboundedReceiver<LiqEvent>>,
) -> PaperReport
where
    V: Venue,
    S: Strategy,
{
    if let Some(ref prior) = resume
        && prior.schema_version != SCHEMA_VERSION
    {
        panic!(
            "unsupported PaperReport schema_version {}; tikr-paper supports {}",
            prior.schema_version, SCHEMA_VERSION
        );
    }
    run_inner(
        venue,
        strategy,
        fill_sim,
        symbol,
        shutdown,
        config,
        resume,
        risk_gate,
        alert_sink,
        external_fills,
        external_liqs,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_inner<V, S>(
    venue: V,
    mut strategy: S,
    mut fill_sim: FillSim,
    symbol: Symbol,
    mut shutdown: watch::Receiver<bool>,
    config: RunnerConfig,
    resume: Option<PaperReport>,
    mut risk_gate: Option<Box<dyn RiskGate>>,
    alert_sink: Option<Box<dyn AlertSink>>,
    mut external_fills: Option<mpsc::UnboundedReceiver<Fill>>,
    external_liqs: Option<mpsc::UnboundedReceiver<LiqEvent>>,
) -> PaperReport
where
    V: Venue,
    S: Strategy,
{
    let mut liq_window = LiqWindow::new(external_liqs, config.liq_window_secs);

    // Live mode: real venue fills feed the tracker (vs FillSim driving backtest).
    let live_mode = external_fills.is_some();
    if live_mode {
        // The sim becomes a resting-order mirror only: public Trade prints
        // must not consume mirrored quotes (the real order still rests — a
        // simulated fill would empty the slot and the strategy would place
        // a duplicate at the same price until reconciliation catches it).
        fill_sim.set_live_mirror(true);
    }

    // Live restart resume: if the caller passed no explicit resume, reload this
    // bot's latest persisted snapshot from its state dir so realized / fees /
    // funding / counters continue across restarts (per-bot P&L persists). Only
    // in live — a backtest's state_dir is per-preset scratch and must start cold.
    // On `--clear` the session dir (incl. these snapshots) was wiped, so this
    // naturally finds nothing and starts fresh.
    let resume = resume.or_else(|| {
        if live_mode {
            state::load_latest_snapshot(&config.state_dir)
        } else {
            None
        }
    });

    // Reconstruct tracker from resume + optional seed_position.
    // - PaperReport `resume` carries running aggregates (realized/fees/
    //   funding) but NOT position size/avg_entry.
    // - `config.seed_position` carries the actual position to start
    //   from (e.g. fetched from venue.position_risk on `tikr` startup
    //   when --clear is OFF). When both present, seed_position's
    //   size + avg_entry win; resume's aggregates still apply.
    let mut tracker = match (resume.as_ref(), config.seed_position.as_ref()) {
        (Some(prior), Some(seed)) => {
            let pos = Position {
                symbol: symbol.clone(),
                size: seed.size,
                avg_entry: seed.avg_entry,
                realized_pnl: prior.realized,
            };
            PositionTracker::from_snapshot(
                symbol.clone(),
                pos,
                prior.realized,
                prior.fees,
                prior.funding,
            )
        }
        (Some(prior), None) => {
            // Legacy resume — aggregates only, position reset (v0).
            let pos = Position {
                symbol: symbol.clone(),
                size: tikr_core::SignedSize(Decimal::ZERO),
                avg_entry: Price(Decimal::ZERO),
                realized_pnl: prior.realized,
            };
            PositionTracker::from_snapshot(
                symbol.clone(),
                pos,
                prior.realized,
                prior.fees,
                prior.funding,
            )
        }
        (None, Some(seed)) => {
            // Fresh start but with an inherited position from the venue
            // (the `--clear`-off path: bot resumes against existing
            // live inventory).
            let pos = Position {
                symbol: symbol.clone(),
                size: seed.size,
                avg_entry: seed.avg_entry,
                realized_pnl: tikr_core::Notional(Decimal::ZERO),
            };
            PositionTracker::from_snapshot(
                symbol.clone(),
                pos,
                tikr_core::Notional(Decimal::ZERO),
                tikr_core::Notional(Decimal::ZERO),
                tikr_core::Notional(Decimal::ZERO),
            )
        }
        (None, None) => PositionTracker::new(symbol.clone()),
    };

    // Seed counters from resume.
    let mut events_processed: u64 = resume.as_ref().map(|r| r.events_processed).unwrap_or(0);
    let mut fills_emitted: u64 = resume.as_ref().map(|r| r.fills_emitted).unwrap_or(0);
    // Buy/sell fill counters + volume + full/partial split — seeded from resume
    // so the account sidebar's `fills` and `vol` rows persist across restarts.
    let mut buy_fills: u64 = resume.as_ref().map(|r| r.buy_fills).unwrap_or(0);
    let mut sell_fills: u64 = resume.as_ref().map(|r| r.sell_fills).unwrap_or(0);
    // Full vs partial fill split (Fill.is_full). fills_emitted = full + partial.
    let mut full_fills: u64 = resume.as_ref().map(|r| r.full_fills).unwrap_or(0);
    let mut partial_fills: u64 = resume.as_ref().map(|r| r.partial_fills).unwrap_or(0);
    let mut buy_volume: Decimal = resume
        .as_ref()
        .map(|r| r.buy_volume_usdt.0)
        .unwrap_or(Decimal::ZERO);
    let mut sell_volume: Decimal = resume
        .as_ref()
        .map(|r| r.sell_volume_usdt.0)
        .unwrap_or(Decimal::ZERO);
    // Peak absolute position notional (|size| × mid) seen during the
    // run. Sampled on BookUpdate events so a strategy that grew to its
    // cap then traded out still shows the high-water mark in the
    // final report.
    let mut peak_position_usdt: Decimal = resume
        .as_ref()
        .map(|r| r.peak_position_usdt.0)
        .unwrap_or(Decimal::ZERO);
    // Directional peaks for the live TUI: high-water inventory notional while
    // long vs while short (both ≥ 0). Session-cumulative + restored on restart.
    let mut peak_long_usdt: Decimal = resume
        .as_ref()
        .map(|r| r.peak_long_usdt.0)
        .unwrap_or(Decimal::ZERO);
    let mut peak_short_usdt: Decimal = resume
        .as_ref()
        .map(|r| r.peak_short_usdt.0)
        .unwrap_or(Decimal::ZERO);
    // Running accumulators for MEAN absolute position notional (same sample
    // cadence as the peak). Mean shows typical inventory load, not just the
    // high-water mark — a lower mean at equal net = the algo carried less risk.
    let mut position_usdt_sum: Decimal = Decimal::ZERO;
    let mut position_samples: u64 = 0;
    // Peak fills-per-minute via a 60s sliding window. The window state itself
    // can't carry across a resume, but the high-water mark does.
    let mut fill_rate = FillRateTracker {
        peak_per_min: resume.as_ref().map(|r| r.peak_fills_per_min).unwrap_or(0),
        ..FillRateTracker::default()
    };
    // Order rejections observed (predominantly post-only -5022 would-cross).
    let mut rejected_orders: u64 = resume.as_ref().map(|r| r.rejected_orders).unwrap_or(0);
    let resumed_runtime_secs: u64 = resume.as_ref().map(|r| r.runtime_secs).unwrap_or(0);
    let resumed_sim_duration_secs: u64 = resume.as_ref().map(|r| r.sim_duration_secs).unwrap_or(0);

    // Skim-mode state. Tracks profit accumulated since the last skim. When it
    // crosses `budget × skim_pct`, that chunk is split into a spot buy (size
    // = chunk × skim_ratio) plus an amount that stays in the perp account
    // (chunk × (1 − skim_ratio)) — the retained piece compounds trading
    // capital. skim_ratio=1 keeps the original "skim all" behavior.
    let skim_cfg = config.skim;
    let mut skim_threshold = Decimal::ZERO;
    let mut skim_ratio = Decimal::ONE;
    if let Some(sc) = skim_cfg {
        skim_threshold = sc.budget * sc.skim_pct;
        skim_ratio = sc.skim_ratio;
    }
    let mut profit_since_skim = Decimal::ZERO;
    let mut skim_count: u64 = resume.as_ref().map(|r| r.skim_count).unwrap_or(0);
    let mut skim_total_usdt: Decimal = resume
        .as_ref()
        .map(|r| r.skim_total_usdt.0)
        .unwrap_or(Decimal::ZERO);
    // Seed the skim baseline from the resumed report. Starting at 0 makes the
    // first tick see the entire prior session's net as fresh "gain" and fire
    // catch-up skims for profit that was already skimmed/accounted last run.
    let mut last_net_seen = resume
        .as_ref()
        .map(|r| r.realized.0 + r.funding.0 - r.fees.0 - skim_total_usdt)
        .unwrap_or(Decimal::ZERO);
    let mut base_stacked: Decimal = resume
        .as_ref()
        .map(|r| r.base_stacked.0)
        .unwrap_or(Decimal::ZERO);

    let mut current_book = empty_snapshot(&symbol);
    // The strategy's open-quote view comes from `fill_sim.open_quotes(&symbol)`,
    // which serves a borrowed slice from an internal cache that only rebuilds
    // (and re-clones symbols) when the resting-order set actually changes.
    let mut last_mid = Price(Decimal::ZERO);
    // Perp mark price for unrealized PnL, funding, and liquidation. Sourced
    // from `config.mark_series` when present; otherwise falls back to
    // `last_mid` so behaviour is unchanged when no mark stream is supplied.
    let mut last_mark = Price(Decimal::ZERO);
    // Projected-NET-on-full-retrace: when a synthetic retrace tail has been
    // appended (`retrace_boundary_ts`), snapshot the REAL report the moment the
    // stream crosses the boundary into the tail. `projected_net` then comes from
    // the post-tail finalize (the held bag round-tripping out).
    let mut boundary_report: Option<PaperReport> = None;
    let mut last_fill: Option<Fill> = None;
    // Live mode: side lockouts, the venue's rate-limit cooldown, and the
    // cancels and exits still owed to it.
    let mut live = LiveDispatch::new();
    live.own = config.own_orders.clone();
    // The start cancels every order, a resting exit among them.
    if live_mode {
        live.orders_cancelled();
    }
    // Fill reconciliation (live): dedup trade ids already applied to the
    // tracker (via WS or REST) + the REST `userTrades` look-back window start.
    // Initialised to "now" so the gap-fill path only ever replays fills from
    // the current live session, never historical trades already reflected in a
    // resumed snapshot or the seeded starting position.
    let mut trade_dedup = TradeDedup::default();
    let mut reconcile_from_ns: u64 = wall_clock_ns();
    let started = Instant::now();
    // Decouple in-memory `snapshot_tap` updates from event-count disk
    // writes so the dashboard sidebar refreshes every ~250ms regardless
    // of how chatty the symbol's book is. Disk persistence still rides
    // on `snapshot_every_n_events`.
    let mut last_tap_publish = started;
    const TAP_MIN_INTERVAL: Duration = Duration::from_millis(250);
    // Track sim-time span from event timestamps so backtest reports show
    // data-time duration, not wall-clock replay speed.
    let mut first_event_ts: Option<Timestamp> = None;
    let mut last_event_ts: Option<Timestamp> = None;
    // Funding accrual state: timestamp of the last event we accrued through.
    // On each subsequent event we apply `position × mark × rate × dt/28800s`
    // continuously, then advance.
    // SPOT mode: disable funding entirely (no perp funding in spot).
    let funding_cfg = if config.spot_seed.is_some() {
        None
    } else {
        config.funding
    };
    // Isolated-margin liquidation model (paper/backtest only — see field doc).
    // SPOT mode: disable liquidation entirely (spot accounts can't be liquidated).
    let mut liq_model = if config.spot_seed.is_some() {
        None
    } else {
        config.liquidation.map(LiquidationModel::new)
    };
    // SPOT mode: seed the fill sim and position tracker when configured.
    let spot_seed = config.spot_seed;
    if let Some((cash0, units0, p0)) = spot_seed {
        fill_sim.seed_spot(cash0, units0);
        // Seed the position tracker with `units0` long at avg_entry = p0 so
        // unrealized P&L is meaningful from tick 1. Mirrors how seed_position
        // is used: PositionTracker::from_snapshot with a pre-built Position.
        // We only do this when no resume + no seed_position are present (a fresh
        // spot backtest always starts from the seed, not an inherited snapshot).
        if resume.is_none() && config.seed_position.is_none() && units0 > Decimal::ZERO {
            let spot_pos = tikr_core::Position {
                symbol: symbol.clone(),
                size: tikr_core::SignedSize(units0),
                avg_entry: tikr_core::Price(p0),
                realized_pnl: tikr_core::Notional(Decimal::ZERO),
            };
            tracker = PositionTracker::from_snapshot(
                symbol.clone(),
                spot_pos,
                tikr_core::Notional(Decimal::ZERO),
                tikr_core::Notional(Decimal::ZERO),
                tikr_core::Notional(Decimal::ZERO),
            );
        }
    }
    // Optional recorded mark-price series (backtest). Queried per event by
    // sim-time; `None` → mark falls back to book mid.
    let mut mark_series = config.mark_series;
    let mut notional_rx = config.notional_rx;
    let mut max_position_rx = config.max_position_rx;
    // Balance-compounding channels (backtest mode). When enabled,
    // overrides any caller-supplied notional/max_position channels.
    let compounding_enabled =
        config.initial_balance > Decimal::ZERO && config.order_balance_pct > Decimal::ZERO;
    let initial_balance = config.initial_balance;
    let order_balance_pct = config.order_balance_pct;
    let max_position_pct = config.max_position_pct;
    let (balance_notional_tx, balance_maxpos_tx) = if compounding_enabled {
        let init_notional = initial_balance * order_balance_pct / Decimal::from(100);
        let init_maxpos = initial_balance * max_position_pct / Decimal::from(100);
        let (ntx, nrx) = watch::channel(init_notional);
        notional_rx = Some(nrx);
        let mtx_opt = if max_position_pct > Decimal::ZERO {
            let (mtx, mrx) = watch::channel(PositionCap::Limit(init_maxpos));
            max_position_rx = Some(mrx);
            Some(mtx)
        } else {
            None
        };
        (Some(ntx), mtx_opt)
    } else {
        (None, None)
    };
    // Runner-side wallet inventory cap (USDT notional). Mirrors what an
    // inventory-aware strategy (e.g. Wave) self-limits, but enforced centrally
    // so it binds for ANY algo — strategies with no inventory logic (SimpleGap,
    // MMR) otherwise run to the venue margin backstop. Seeded from the initial
    // `max_position_rx` value, refreshed whenever that channel ticks. `0` =
    // no figure to cap by: none is wanted, or it is unread or zero, which
    // `live` holds the adding orders back for.
    let mut account_cap = max_position_rx
        .as_ref()
        .map_or(PositionCap::Off, |rx| *rx.borrow());
    let mut current_max_position = account_cap.limit().unwrap_or(Decimal::ZERO);
    if live_mode {
        PositionCap::Off.log_change(account_cap);
        live.cap = account_cap;
    }
    // Fixed-notional / non-compounding mode (`order_balance_pct = 0`):
    // `max_position_rx` isn't wired, so derive the cap from
    // `max_position_pct × wallet`. Seeded at the session-start wallet here, then
    // updated DYNAMICALLY vs the running wallet as it moves (grows with the
    // account — true `%`-of-wallet semantics). The compounding path keeps using
    // its `max_position_rx` channel instead.
    let derive_maxpos_from_wallet = !compounding_enabled && max_position_pct > Decimal::ZERO;
    if derive_maxpos_from_wallet && initial_balance > Decimal::ZERO {
        current_max_position = initial_balance * max_position_pct / Decimal::from(100);
    }
    // Runner-side inventory-aware order-size boost (applies to every
    // strategy). Static config; the live cap above is the curve denominator.
    let inventory_boost = config.inventory_boost;

    // Take-profit: live account wallet balance + threshold + what became of
    // the profit-lock order (at most one resting at a time).
    let mut wallet_rx = config.wallet_rx;
    let take_profit_pct = config.take_profit_pct;
    let take_profit_enabled = live_mode && take_profit_pct > Decimal::ZERO;
    let mut take_profit = TakeProfit::default();
    // The reconciliation replayed a fill of the runner's own order, which the
    // strategy has not been told of.
    let mut runner_fill_replayed = false;

    // Bagger: runner-level inventory-risk flatten. Runs in both live + backtest.
    let bagger_cfg = config.bagger;
    let bagger_enabled = bagger_cfg.enabled();
    let mut bagger_state = crate::bagger::BaggerState::default();
    // Paper and backtest runs debounce bagger flattens here, live ones in
    // `BaggerOrder`, which also holds the one order out at a time.
    let mut bagger_order = BaggerOrder::default();
    let mut last_bagger_flatten_ns: u64 = 0;
    // Session count of bagger flatten actions + the active target (label, value)
    // for the TUI account sidebar. Target is constant for the run.
    let mut bagger_flattens: u64 = 0;
    let bagger_target: Option<String> = bagger_cfg.display_string();
    // Leverage for the bagger's buying-power-relative threshold (`bp_flat_pct`).
    // Backtest: the isolated-margin liquidation model carries it. Live: that
    // model is `None`, so this falls back to `1` (the mechanism then treats
    // buying power as wallet) until account leverage is plumbed to the runner.
    let bagger_leverage = config
        .liquidation
        .as_ref()
        .map(|l| l.leverage)
        .filter(|l| *l > Decimal::ZERO)
        .unwrap_or(Decimal::ONE);

    let mut last_funding_ts: Option<Timestamp> = None;
    // Live: a STABLE run_id so each bot keeps a single snapshot file in its
    // per-symbol state dir (overwritten each write) — bounded, and trivially
    // reloaded on restart by `load_latest_snapshot`. Backtest keeps a unique id
    // so concurrent presets sharing a state dir don't clobber each other.
    let run_id = if live_mode {
        "session".to_string()
    } else {
        make_run_id(&symbol)
    };

    // Equity-curve CSV writer. Lazy-opened on the first snapshot tick
    // (header gets written then). `None` when the feature is disabled or
    // the path fails to open — open failure is logged but does not abort
    // the run, since the CSV is purely an introspection aid.
    let mut equity_csv_writer: Option<std::io::BufWriter<std::fs::File>> = None;
    let equity_csv_path = config.equity_csv_path.clone();

    info!(
        symbol = %symbol.base.0,
        run_id = %run_id,
        resumed = resume.is_some(),
        risk_gate = risk_gate.is_some(),
        "paper runner starting"
    );

    // First-connect: if subscribe fails synchronously, return a zero report.
    let mut stream = match venue.subscribe(&symbol).await {
        Ok(s) => s,
        Err(e) => {
            warn!("subscribe failed: {}", e);
            let mut report = finalize(
                &tracker,
                last_mark,
                started,
                events_processed,
                fills_emitted,
                &risk_gate,
                first_event_ts,
                last_event_ts,
                skim_cfg,
                skim_count,
                skim_total_usdt,
                base_stacked,
                &symbol,
                buy_volume,
                sell_volume,
                buy_fills,
                sell_fills,
                peak_position_usdt,
                peak_long_usdt,
                peak_short_usdt,
                position_usdt_sum,
                position_samples,
                full_fills,
                partial_fills,
                liq_model.as_ref().map(|m| m.count()).unwrap_or(0),
                fill_rate.peak_per_min,
                rejected_orders,
            );
            report.runtime_secs = resumed_runtime_secs.saturating_add(report.runtime_secs);
            report.sim_duration_secs =
                resumed_sim_duration_secs.saturating_add(report.sim_duration_secs);
            // SPOT fields (zero on early exit — no fills occurred).
            if let Some((cash0, units0, p0)) = spot_seed {
                let spot_usd = fill_sim.spot_cash();
                let spot_asset = fill_sim.spot_units();
                report.spot_usd = Notional(spot_usd);
                report.spot_asset_units = Notional(spot_asset);
                report.spot_value_at_market =
                    Notional((spot_usd + spot_asset * last_mark.0).round_dp(8));
                report.spot_harvest_at_start =
                    Notional(((spot_usd + spot_asset * p0) - (cash0 + units0 * p0)).round_dp(8));
            }
            // Non-blocking publish: if a reader (dashboard TUI) is mid-
            // draw and holds the read lock, skip this tick rather than
            // blocking the event loop. The next snapshot interval will
            // refresh — eventual consistency is fine for a dashboard.
            if let Some(ref tap) = config.snapshot_tap
                && let Ok(mut guard) = tap.try_write()
            {
                *guard = Some(report.clone());
            }
            return report;
        }
    };

    // `live_mode` computed above (external fills present). In live mode the
    // FillSim is still driven by actions for state tracking but its synthesized
    // fills are discarded; real fills come from `external_fills`.

    // 1 Hz status sampler. Only emits when something changed since the last
    // print — fills, open-quote counts, or position size. Idle ticks are
    // silent so logs don't fill with redundant lines.
    let mut status_tick = tokio::time::interval(Duration::from_secs(1));
    status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    status_tick.tick().await;
    let mut last_status_fingerprint: Option<(u64, u32, u32, Decimal)> = None;

    // 30 s order-reconciliation tick (live mode only). Polls
    // `venue.open_orders` and drops any FillSim ghosts — orders that
    // were silently cancelled / expired by the venue, or lost across a
    // listenKey reconnect. Skip in paper mode (FillSim is authoritative).
    let mut recon_tick = tokio::time::interval(Duration::from_secs(30));
    recon_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    recon_tick.tick().await;

    // Initial reconciliation: on startup, cancel ANY existing orders on
    // this symbol. The bot can't have created them in this incarnation,
    // so they're stale from a prior run (crash, supervisor respawn, code
    // reload) — at prices that no longer match the strategy's current
    // state. Better to wipe + let the strategy place fresh quotes than
    // adopt orphan orders the strategy didn't intend.
    //
    // Skipped in paper mode (FillSim is authoritative; nothing to clean).
    if live_mode {
        match venue.open_orders(&symbol).await {
            Ok(orders) if !orders.is_empty() => {
                info!(
                    venue_open = orders.len(),
                    "initial reconciliation: cancelling {} pre-existing order(s) on {} — bot did not create them",
                    orders.len(),
                    symbol.base.0
                );
                match venue.cancel_all(&symbol).await {
                    Ok(()) => {
                        info!("initial reconciliation: cancel_all OK — clean slate")
                    }
                    Err(e) => {
                        warn!(
                            error = ?e,
                            "initial reconciliation: cancel_all failed — holding new orders until it succeeds"
                        );
                        live.note_rate_limit(&e);
                        live.owe_cancel_all();
                    }
                }
            }
            Ok(_) => {
                // No pre-existing orders — nothing to clean.
            }
            Err(e) => {
                warn!(error = ?e, "initial reconciliation: venue.open_orders failed — cancelling all before new orders");
                live.note_rate_limit(&e);
                live.owe_cancel_all();
            }
        }
        // A bot aborted before its first dispatch still tells what it holds.
        live.publish_own(&fill_sim, &symbol, tracker.snapshot().size.0);
    }

    loop {
        // Poll the external fill receiver when in live mode. We use an async
        // block that resolves to `Option<Fill>` so the select! can be unified.
        //
        // `biased`: poll branches top-to-bottom in a FIXED order instead of
        // tokio's default random selection. This is load-bearing for backtest
        // determinism — after a fill the event branch sends on the
        // balance-compounding watch channels (notional/max_position), so the
        // next poll has BOTH those branches and the next event ready. Random
        // selection applied the size/cap update before-or-after the next event
        // inconsistently, changing quote sizes run-to-run (amplified into large
        // PnL swings on volatile symbols). Fixed order makes replays
        // reproducible. The watch/timer branches are only briefly ready (just
        // after a fill / once a second), never perpetually, so they cannot
        // starve the event stream — safe for live too.
        //
        // An order the runner looked up left the book: reconcile now.
        if !live.cooling() && live.unknown.take_reread() {
            recon_tick.reset_immediately();
        }
        tokio::select! {
            biased;
            // Shutdown FIRST: `biased` polls top-to-bottom, so this must precede
            // the market-event / fill branches. On an active symbol the event
            // branch is almost always ready and would otherwise win every
            // iteration, starving a trailing shutdown arm and making the bot take
            // seconds to stop. Polling shutdown first makes teardown near-instant.
            // (Never ready mid-replay in backtest, so determinism is unaffected.)
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!("shutdown signal received");
                    break;
                }
            }
            changed = async {
                match notional_rx.as_mut() {
                    Some(rx) => rx.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            } => {
                if !changed {
                    // Sender dropped: `changed()` returns Err immediately and
                    // forever — leaving the receiver in place turns this arm
                    // permanently ready and livelocks the loop at 100% CPU.
                    notional_rx = None;
                }
                if changed
                    && let Some(rx) = notional_rx.as_ref()
                {
                    let next_notional = *rx.borrow();
                    let pos = tracker.snapshot();
                    let open_quotes = fill_sim.live_quotes_for(&symbol);
                    let liqs = liq_window.observe(last_event_ts.unwrap_or(Timestamp(0)).0);
                    let ctx = StrategyContext {
                        symbol: &symbol,
                        now: last_event_ts.unwrap_or(Timestamp(0)),
                        position: &pos,
                        recent_fills: &[],
                        latest_book: &current_book,
                        open_quotes: &open_quotes,
                        recent_liqs: liqs,
                    };
                    let actions = strategy.on_notional_updated(&ctx, next_notional);
                    if !actions.is_empty() {
                        info!(notional_per_order = %next_notional, "order notional updated");
                        dispatch_post_fill_actions(
                            actions,
                            &venue,
                            &mut fill_sim,
                            &symbol,
                            last_event_ts.unwrap_or(Timestamp(0)),
                            &pos,
                            &current_book,
                            live_mode,
                            &mut live,
                            config.min_notional,
                            config.min_qty,
                            current_max_position,
                            inventory_boost,
                        ).await;
                    }
                }
            }
            changed = async {
                match max_position_rx.as_mut() {
                    Some(rx) => rx.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            } => {
                if !changed {
                    // Same livelock guard as the notional arm above.
                    max_position_rx = None;
                }
                let next = max_position_rx
                    .as_ref()
                    .filter(|_| changed)
                    .map(|rx| *rx.borrow());
                if let Some(next) = next {
                    current_max_position = next.limit().unwrap_or(Decimal::ZERO);
                    if live_mode {
                        account_cap.log_change(next);
                        account_cap = next;
                        live.cap = next;
                    }
                }
                if let Some(next_max_pos) = next.and_then(PositionCap::limit) {
                    let pos = tracker.snapshot();
                    let open_quotes = fill_sim.live_quotes_for(&symbol);
                    let liqs = liq_window.observe(last_event_ts.unwrap_or(Timestamp(0)).0);
                    let ctx = StrategyContext {
                        symbol: &symbol,
                        now: last_event_ts.unwrap_or(Timestamp(0)),
                        position: &pos,
                        recent_fills: &[],
                        latest_book: &current_book,
                        open_quotes: &open_quotes,
                        recent_liqs: liqs,
                    };
                    let actions = strategy.on_max_position_updated(&ctx, next_max_pos);
                    if !actions.is_empty() {
                        info!(max_position_usdt = %next_max_pos, "position cap updated");
                        dispatch_post_fill_actions(
                            actions,
                            &venue,
                            &mut fill_sim,
                            &symbol,
                            last_event_ts.unwrap_or(Timestamp(0)),
                            &pos,
                            &current_book,
                            live_mode,
                            &mut live,
                            config.min_notional,
                            config.min_qty,
                            current_max_position,
                            inventory_boost,
                        ).await;
                    }
                }
            }
            ev = stream.next() => {
                let Some(event) = ev else {
                    info!("event stream ended");
                    break;
                };
                let ts = event_ts(&event);
                if first_event_ts.is_none() {
                    first_event_ts = Some(ts);
                }
                // First event past the real/tail boundary → freeze the REAL
                // report HERE, before any state for this (synthetic) event is
                // applied, so it reflects the exact last-real-event state (mark
                // + position). Everything after is the appended retrace, used
                // only for `projected_net`.
                if boundary_report.is_none()
                    && config.retrace_boundary_ts.is_some_and(|b| ts.0 > b)
                {
                    boundary_report = Some(finalize(
                        &tracker,
                        last_mark,
                        started,
                        events_processed,
                        fills_emitted,
                        &risk_gate,
                        first_event_ts,
                        last_event_ts,
                        skim_cfg,
                        skim_count,
                        skim_total_usdt,
                        base_stacked,
                        &symbol,
                        buy_volume,
                        sell_volume,
                        buy_fills,
                        sell_fills,
                        peak_position_usdt,
                        peak_long_usdt,
                        peak_short_usdt,
                        position_usdt_sum,
                        position_samples,
                        full_fills,
                        partial_fills,
                        liq_model.as_ref().map(|m| m.count()).unwrap_or(0),
                        fill_rate.peak_per_min,
                        rejected_orders,
                    ));
                }
                last_event_ts = Some(ts);

                if let MarketEvent::BookUpdate { snapshot } = &event {
                    // Refresh in place rather than cloning the whole Snapshot:
                    // the symbol is constant (single-symbol runner), so reuse
                    // its (and the Vecs') allocation and skip the per-event
                    // Arc<str> clone/drop churn that dominated the profile.
                    current_book.bids.clear();
                    current_book.bids.extend_from_slice(&snapshot.bids);
                    current_book.asks.clear();
                    current_book.asks.extend_from_slice(&snapshot.asks);
                    current_book.ts = snapshot.ts;
                    if let (Some(b), Some(a)) = (snapshot.bids.first(), snapshot.asks.first()) {
                        last_mid = Price((b.price.0 + a.price.0) / Decimal::from(2));
                        // Sample peak position notional at this fresh
                        // mid. tracker.snapshot() is cheap (struct copy)
                        // so once-per-book is fine even on chatty syms.
                        let signed_size = tracker.snapshot().size.0;
                        let pos_notional = signed_size.abs() * last_mid.0;
                        if pos_notional > peak_position_usdt {
                            peak_position_usdt = pos_notional;
                        }
                        if signed_size > Decimal::ZERO {
                            if pos_notional > peak_long_usdt {
                                peak_long_usdt = pos_notional;
                            }
                        } else if signed_size < Decimal::ZERO && pos_notional > peak_short_usdt {
                            peak_short_usdt = pos_notional;
                        }
                        position_usdt_sum += pos_notional;
                        position_samples += 1;
                    }
                }

                // Refresh the perp mark from the recorded series (if any) at
                // the current sim time; otherwise track book mid. Drives
                // unrealized PnL, funding, and the liquidation trigger below.
                last_mark = mark_series
                    .as_mut()
                    .and_then(|s| s.mark_at(ts.0))
                    .unwrap_or(last_mid);

                // Funding accrual: continuous model. On each event, charge
                // (or credit) `position × mark × rate × (dt / 28800s)`. The
                // sign convention: positive funding rate → longs pay,
                // shorts receive (`amount = −size × mark × rate × dt/8h`).
                // Rate source: the recorded funding rate from the mark series
                // at this timestamp when present (real, time-varying), else
                // the flat configured `rate_per_interval` fallback.
                if let Some(fcfg) = funding_cfg
                    && last_mark.0 > Decimal::ZERO
                {
                    if let Some(prev_ts) = last_funding_ts {
                        let dt_ns = ts.0.saturating_sub(prev_ts.0);
                        if dt_ns > 0 {
                            let rate = mark_series
                                .as_mut()
                                .and_then(|s| s.funding_at(ts.0))
                                .unwrap_or(fcfg.rate_per_interval);
                            let dt_secs = Decimal::from(dt_ns) / Decimal::from(1_000_000_000u64);
                            let interval = Decimal::from(fcfg.interval_secs.max(1));
                            let pos_size = tracker.snapshot().size.0;
                            let amount =
                                -pos_size * last_mark.0 * rate * (dt_secs / interval);
                            tracker.accrue_funding(amount);
                        }
                    }
                    last_funding_ts = Some(ts);
                }

                // Feed the running wallet to the fill sim so its buying-power
                // margin gate (wallet × leverage) rejects over-margin orders —
                // the venue's real constraint. Once per event, before the
                // strategy places (the wallet only moves on fills). Backtest
                // only; live uses the real venue's margin engine.
                {
                    // Current wallet: backtest = initial + realized − fees;
                    // live = the account-poll balance (`wallet_rx`).
                    let w = if live_mode {
                        wallet_rx
                            .as_ref()
                            .map(|rx| *rx.borrow())
                            .unwrap_or(initial_balance)
                    } else {
                        initial_balance + tracker.realized().0 - tracker.fees().0
                    };
                    if !live_mode {
                        fill_sim.set_wallet(w);
                    }
                    // Dynamic %-of-wallet cap (non-compounding path): track the
                    // running wallet so the cap grows with the account. The
                    // compounding path uses its `max_position_rx` channel instead.
                    if derive_maxpos_from_wallet && w > Decimal::ZERO {
                        current_max_position = w * max_position_pct / Decimal::from(100);
                    }
                }

                // Forced liquidation (paper/backtest only — live venue runs
                // its own). Checked against the current mark (book-mid proxy)
                // BEFORE the strategy reacts, so the strategy sees a freshly
                // flat position on this same event. The realized loss lands in
                // the tracker via the synthetic close fill.
                if !live_mode
                    && last_mark.0 > Decimal::ZERO
                    && let Some(model) = liq_model.as_mut()
                {
                    let pos_now = tracker.snapshot();
                    // Cross-margin liquidation: the whole wallet backs the bag,
                    // so the trigger needs the realized wallet (initial + realized
                    // − fees), not just the position. Backtest-only path.
                    let liq_wallet = initial_balance + tracker.realized().0 - tracker.fees().0;
                    if let Some(fill) = model.check(&pos_now, last_mark, liq_wallet, ts) {
                        warn!(
                            liq_price = %fill.price.0,
                            mark = %last_mark.0,
                            size = %fill.size.0,
                            side = ?fill.side,
                            "LIQUIDATION — mark breached liq price; force-closing position"
                        );
                        // A real liquidation cancels the account's resting orders.
                        fill_sim.drop_quotes_for(&symbol);
                        apply_fill(
                            fill,
                            &mut tracker,
                            &mut risk_gate,
                            &mut fills_emitted,
                            &mut full_fills,
                            &mut partial_fills,
                            &mut buy_fills,
                            &mut sell_fills,
                            &mut buy_volume,
                            &mut sell_volume,
                            &mut fill_rate,                            alert_sink.as_deref(),
                            &symbol,
                        )
                        .await;
                    }
                }

                // Bagger: flatten/trim a big one-sided bag before a swing erases
                // its unrealized P&L (or to cap an underwater tail). Runs each
                // event BEFORE the strategy reacts — a full flatten cancels the
                // resting grid so the strategy re-seeds clean at the current
                // touch this same tick (mirrors the liquidation path). Active in
                // both live and backtest; live, the fill comes later, and the
                // strategy is held until then (`bagger_order`).
                if let Some(commit) = bagger_order.take_done() {
                    bagger_flattens = bagger_flattens.saturating_add(1);
                    bagger_state.commit(commit);
                }
                if bagger_enabled && last_mark.0 > Decimal::ZERO {
                    let pos_now = tracker.snapshot();
                    let size = pos_now.size.0;
                    // The live decision and its price.
                    let mut want = None;
                    if size != Decimal::ZERO {
                        let avg = pos_now.avg_entry.0;
                        let mark = last_mark.0;
                        let unrealized = if avg > Decimal::ZERO {
                            (mark - avg) * size
                        } else {
                            Decimal::ZERO
                        };
                        let pos_notional = size.abs() * mark;
                        // Equity basis for the percent thresholds: live wallet,
                        // else backtest running balance (initial + realized − fees).
                        let balance = if live_mode {
                            // Zero until the account poll has published it.
                            wallet_rx
                                .as_ref()
                                .map(|rx| *rx.borrow())
                                .filter(|wallet| !wallet.is_zero())
                        } else {
                            Some(initial_balance + tracker.realized().0 - tracker.fees().0)
                        };
                        // Per-order notional for the `pnl_flat_pct` denominator
                        // — the live sizing channel (compounding/account-driven).
                        let order_notional = notional_rx
                            .as_ref()
                            .map(|rx| *rx.borrow())
                            .unwrap_or(Decimal::ZERO);
                        let input = crate::bagger::GuardInput {
                            pos_size: size,
                            pos_notional,
                            unrealized,
                            balance,
                            leverage: bagger_leverage,
                            avg_price: avg,
                            mark_price: mark,
                            order_notional,
                            now_ns: ts.0,
                        };
                        let mut decision = bagger_state.evaluate(&bagger_cfg, input);
                        if live_mode {
                            decision = crate::bagger_order::pick(
                                bagger_state,
                                &bagger_cfg,
                                input,
                                decision,
                            );
                        }
                        if let Some(d) = decision {
                            // Price for the reduce. The avg-take-profit rests at
                            // `avg ± avg_tp_bps` (post-only, relative to entry),
                            // or live at its touch where that is further out;
                            // every other mechanism uses the reducing-side touch
                            // (taker crosses the spread, maker rests at its touch).
                            let avg_tp_px = if d.reason == "avg TP" && avg > Decimal::ZERO {
                                let bps = bagger_cfg.avg_tp_bps / Decimal::from(10_000);
                                Some(if size > Decimal::ZERO {
                                    avg * (Decimal::ONE + bps) // long sells above entry
                                } else {
                                    avg * (Decimal::ONE - bps) // short buys below entry
                                })
                            } else {
                                None
                            };
                            let touch = avg_tp_px.or_else(|| match (d.side, d.taker) {
                                (Side::Ask, true) => current_book.bids.first().map(|l| l.price.0),
                                (Side::Ask, false) => current_book.asks.first().map(|l| l.price.0),
                                (Side::Bid, true) => current_book.asks.first().map(|l| l.price.0),
                                (Side::Bid, false) => current_book.bids.first().map(|l| l.price.0),
                            });
                            let touch = touch.filter(|p| *p > Decimal::ZERO);
                            if live_mode {
                                // The market may have passed an avg take-profit's
                                // price, where a post-only order is refused: it
                                // rests at its own touch then, and follows it.
                                want = touch.map(|px| {
                                    let px = match (avg_tp_px, d.side) {
                                        (None, _) => px,
                                        (Some(_), Side::Ask) => current_book
                                            .asks
                                            .first()
                                            .map_or(px, |l| px.max(l.price.0)),
                                        (Some(_), Side::Bid) => current_book
                                            .bids
                                            .first()
                                            .map_or(px, |l| px.min(l.price.0)),
                                    };
                                    (d, px)
                                });
                            } else if let Some(px) = touch
                                && d.qty > Decimal::ZERO
                                // A partial reducer (avg-TP, buying-power cut,
                                // wallet bracket) leaves a bag that would
                                // re-fire every tick: the same window as live
                                // keeps a backtest faithful to it.
                                && ts.0.saturating_sub(last_bagger_flatten_ns)
                                    >= BAGGER_FLATTEN_COOLDOWN_NS
                            {
                                let qty = d.qty.min(size.abs());
                                let full_flatten = qty >= size.abs();
                                last_bagger_flatten_ns = ts.0;
                                // Backtest: synthesize the close fill (taker
                                // or maker fee), then apply it. On a full
                                // flatten, drop the resting grid so it reseeds.
                                let fee_bps = if d.taker {
                                    Decimal::from(fill_sim.taker_bps())
                                } else {
                                    Decimal::from(fill_sim.maker_bps())
                                };
                                let notional = (px * qty).round_dp(8);
                                let fee = (notional * fee_bps / Decimal::from(10_000)).round_dp(8);
                                let fill = Fill {
                                    quote_id: QuoteId::new(),
                                    price: Price(px),
                                    size: tikr_core::Size(qty),
                                    fee_asset: symbol.quote.clone(),
                                    fee_amount: fee,
                                    fee_quote: Notional(fee),
                                    side: d.side,
                                    ts,
                                    is_full: true,
                                    trade_id: None,
                                };
                                if full_flatten {
                                    fill_sim.drop_quotes_for(&symbol);
                                }
                                bagger_flattens = bagger_flattens.saturating_add(1);
                                info!(
                                    reason = d.reason,
                                    side = ?d.side,
                                    qty = %qty,
                                    px = %px,
                                    unrealized = %unrealized.round_dp(4),
                                    "bagger flatten"
                                );
                                apply_fill(
                                    fill,
                                    &mut tracker,
                                    &mut risk_gate,
                                    &mut fills_emitted,
                                    &mut full_fills,
                                    &mut partial_fills,
                                    &mut buy_fills,
                                    &mut sell_fills,
                                    &mut buy_volume,
                                    &mut sell_volume,
                                    &mut fill_rate,
                                    alert_sink.as_deref(),
                                    &symbol,
                                )
                                .await;
                                // Ratchet/timer state commits only on
                                // actual execution — see FlattenCommit.
                                bagger_state.commit(d.commit);
                            }
                        }
                    }
                    if live_mode {
                        let market = Market {
                            symbol: &symbol,
                            position: size,
                            book: &current_book,
                            ts,
                            min_notional: config.min_notional,
                            min_qty: config.min_qty,
                        };
                        bagger_order
                            .step(
                                &venue,
                                &mut fill_sim,
                                &mut live,
                                &market,
                                want,
                                &take_profit,
                            )
                            .await;
                        if std::mem::take(&mut bagger_order.reconcile) {
                            recon_tick.reset_immediately();
                        }
                    }
                }

                let pos = tracker.snapshot();
                // Committed (resting + in-flight) same-side exposure for the
                // bot inventory gate below — counts in-flight orders so submit
                // latency can't let placements pile up past the cap.
                let (resting_bid_notional, resting_ask_notional) =
                    fill_sim.committed_notional_by_side(&symbol);
                let open_quotes = fill_sim.open_quotes(&symbol);
                let liqs = liq_window.observe(ts.0);
                let ctx = StrategyContext {
                    symbol: &symbol,
                    now: ts,
                    position: &pos,
                    recent_fills: &[],
                    latest_book: &current_book,
                    open_quotes,
                    recent_liqs: liqs,
                };

                live.ask_for_exit(&mut strategy, &ctx, config.min_qty);
                let actions = strategy.on_event(&ctx, &event);

                // Bot-side worst-case inventory cap (order-placement logic for
                // the bot's own wallet limit; the exchange margin backstop is
                // simulated separately in FillSim). Value the position at COST
                // BASIS (avg_entry) so the cap bounds capital actually DEPLOYED,
                // not its mark-to-market value. With mark, a losing long marked
                // down shrinks the notional → releases the cap → the bot buys
                // deeper into the drop, over-accumulating the loser. Cost basis
                // binds on what was paid. Fall back to mark only when the entry
                // is unknown (shouldn't happen with a non-zero position).
                let mark_price = if last_mark.0 > Decimal::ZERO {
                    last_mark.0
                } else {
                    snapshot_mid(&current_book).unwrap_or(last_mid.0)
                };
                let cap_price = if pos.avg_entry.0 > Decimal::ZERO {
                    pos.avg_entry.0
                } else {
                    mark_price
                };
                let signed_pos_notional = pos.size.0 * cap_price;
                // Inventory-aware order-size boost runs BEFORE the cap: it only
                // enlarges the reducing side, which the cap never blocks, so
                // the worst-case growing-side bound below is unaffected.
                let actions = match inventory_boost {
                    Some(boost) => apply_inventory_size_boost(
                        actions,
                        signed_pos_notional,
                        current_max_position,
                        pos.avg_entry.0,
                        boost,
                    ),
                    None => actions,
                };
                let actions = apply_bot_inventory_cap(
                    actions,
                    signed_pos_notional,
                    resting_bid_notional,
                    resting_ask_notional,
                    current_max_position,
                    live_mode,
                );

                // Risk-gate filter — same `risk_ctx` for every action in this
                // batch (tracker state can't change mid-loop since fills
                // arrive via a separate select arm), so doing it up-front
                // lets the dispatch loop below batch quotes without
                // re-entering the gate per action.
                let mut filtered: Vec<tikr_strategy::Action> = Vec::with_capacity(actions.len());
                for action in actions {
                    if let Some(gate) = risk_gate.as_mut() {
                        let pnl_now = tracker.report(last_mark);
                        let risk_ctx = RiskContext {
                            position: &pos,
                            pnl: pnl_now,
                            now: ts,
                        };
                        match gate.check(&action, &risk_ctx) {
                            RiskDecision::Allow => {}
                            RiskDecision::Reject(reason) => {
                                warn!(?action, reason = %reason, "risk: action rejected");
                                continue;
                            }
                            RiskDecision::Halt(reason) => {
                                warn!(?action, reason = %reason, "risk: HALT — action dropped, sticky");
                                if let Some(sink) = alert_sink.as_ref() {
                                    let halt_msg = reason.clone();
                                    let _ = sink
                                        .send(Alert::Halt {
                                            reason: halt_msg.clone(),
                                        })
                                        .await;
                                    if reason.contains("max_drawdown") {
                                        let report = tracker.report(last_mark);
                                        let _ = sink
                                            .send(Alert::Drawdown {
                                                net: report.net,
                                                threshold: Notional(Decimal::ZERO),
                                            })
                                            .await;
                                    }
                                }
                                continue;
                            }
                        }
                    }
                    filtered.push(action);
                }

                // Live mode: send the actions, and whatever is still owed, to
                // the venue. Fills come back via the external_fills channel.
                // Paper mode: all actions feed FillSim; no venue calls.
                if live_mode {
                    let market = Market {
                        symbol: &symbol,
                        position: pos.size.0,
                        book: &current_book,
                        ts,
                        min_notional: config.min_notional,
                        min_qty: config.min_qty,
                    };
                    live.dispatch(filtered, &venue, &mut fill_sim, &market)
                        .await;
                } else {
                    for action in filtered {
                        fill_sim.on_action(action, ts);
                    }
                }

                // In paper mode: synthesize fills from FillSim.
                // In live mode: discard synthesized fills (real fills come from
                //               the `external_fills` arm below).
                if !live_mode {
                    let fills = fill_sim.on_market_event(&event, ts);
                    for fill in fills {
                        let fill_clone = fill.clone();
                        let fill_is_full = fill_clone.is_full;
                        apply_fill(
                            fill,
                            &mut tracker,
                            &mut risk_gate,
                            &mut fills_emitted,
                            &mut full_fills,
                            &mut partial_fills,
                            &mut buy_fills,
                            &mut sell_fills,
                            &mut buy_volume,
                            &mut sell_volume,
                            &mut fill_rate,                            alert_sink.as_deref(),
                            &symbol,
                        )
                        .await;
                        // Balance-compounding: republish notional + max-pos
                        // derived from running balance = initial + realized - fees.
                        if compounding_enabled {
                            let balance = initial_balance + tracker.realized().0 - tracker.fees().0;
                            let new_notional = (balance * order_balance_pct / Decimal::from(100))
                                .max(Decimal::ZERO);
                            if let Some(tx) = balance_notional_tx.as_ref() {
                                let cur = *tx.borrow();
                                if (new_notional - cur).abs()
                                    > Decimal::from_str_exact("0.01").unwrap()
                                {
                                    let _ = tx.send(new_notional);
                                }
                            }
                            if let Some(mtx) = balance_maxpos_tx.as_ref() {
                                let new_maxpos =
                                    (balance * max_position_pct / Decimal::from(100))
                                        .max(Decimal::ZERO);
                                let cur = mtx.borrow().limit().unwrap_or(Decimal::ZERO);
                                if (new_maxpos - cur).abs()
                                    > Decimal::from_str_exact("0.01").unwrap()
                                {
                                    let _ = mtx.send(PositionCap::Limit(new_maxpos));
                                }
                            }
                        }
                        last_fill = Some(fill_clone.clone());
                        publish_live(
                            &config.live_tap,
                            &tracker,
                            &fill_sim,
                            &symbol,
                            last_mid,
                            &current_book,
                            buy_fills,
                            sell_fills,
                            buy_volume,
                            sell_volume,
                            &last_fill,
                            peak_long_usdt,
                            peak_short_usdt,
                            || live_metrics(&strategy),
                            bagger_flattens,
                            &bagger_target,
                        );
                        // Partial: the LiveQuote is still on the book (FillSim
                        // keeps it around with reduced size_remaining). Don't
                        // notify the strategy so it won't move/cancel a still-
                        // valid resting order.
                        if !fill_is_full {
                            continue;
                        }
                        // Notify strategy of its own fill so re-entry / SAR /
                        // ladder-rebuild logic can react synchronously. Action
                        // results queue through fill_sim and process on the
                        // NEXT market event (no infinite-recursion risk).
                        let post_fill_pos = tracker.snapshot();
                        let post_fill_quotes = fill_sim.live_quotes_for(&symbol);
                        let fill_event = MarketEvent::Fill(fill_clone.clone());
                        let liqs = liq_window.observe(ts.0);
                        let fill_ctx = StrategyContext {
                            symbol: &symbol,
                            now: ts,
                            position: &post_fill_pos,
                            recent_fills: std::slice::from_ref(&fill_clone),
                            latest_book: &current_book,
                            open_quotes: &post_fill_quotes,
                            recent_liqs: liqs,
                        };
                        let fill_actions = strategy.on_event(&fill_ctx, &fill_event);
                        dispatch_post_fill_actions(
                            fill_actions,
                            &venue,
                            &mut fill_sim,
                            &symbol,
                            ts,
                            &post_fill_pos,
                            &current_book,
                            false,
                            &mut live,
                            config.min_notional,
                            config.min_qty,
                            current_max_position,
                            inventory_boost,
                        )
                        .await;
                    }
                } else {
                    // Still call on_market_event so FillSim internal state advances.
                    let _ = fill_sim.on_market_event(&event, ts);
                }

                // Paper-mode post-only rejections: FillSim collected any
                // PostOnly intent whose price would cross the touch this
                // tick. Route each through `strategy.on_quote_rejected` so
                // the strategy's recovery path is exercised in backtests.
                // Resulting actions queue through fill_sim and apply on the
                // NEXT event.
                //
                // Bounded by MAX_RECOVERY_ROUNDS. Without the cap,
                // strategies whose `on_quote_rejected` re-emits a full
                // ladder (LG/SG) can blow up exponentially when the
                // position cap rejects every grid level — each rejection
                // spawns N new placements which all reject again.
                if !live_mode {
                    const MAX_RECOVERY_ROUNDS: usize = 5;
                    let mut round = 0;
                    loop {
                        let rejections = fill_sim.drain_rejections();
                        if rejections.is_empty() || round >= MAX_RECOVERY_ROUNDS {
                            break;
                        }
                        round += 1;
                        rejected_orders += rejections.len() as u64;
                        let rec_pos = tracker.snapshot();
                        for (rej_intent, rej_reason) in rejections {
                            // Skip recovery for margin-insufficient rejections.
                            // The cap is binding until position decays via TP/SL
                            // or external fills — re-emitting the same intent
                            // (or worse, the whole grid via LG's
                            // `on_quote_rejected`) will just bounce again,
                            // burning CPU for zero progress.
                            if rej_reason.starts_with("margin insufficient") {
                                continue;
                            }
                            let rec_quotes = fill_sim.live_quotes_for(&symbol);
                            let liqs = liq_window.observe(ts.0);
                            let rec_ctx = StrategyContext {
                                symbol: &symbol,
                                now: ts,
                                position: &rec_pos,
                                recent_fills: &[],
                                latest_book: &current_book,
                                open_quotes: &rec_quotes,
                                recent_liqs: liqs,
                            };
                            let recovery_actions =
                                strategy.on_quote_rejected(&rec_ctx, &rej_intent, &rej_reason);
                            for action in recovery_actions {
                                fill_sim.on_action(action, ts);
                            }
                        }
                    }
                }

                // Skim-mode: after fills land this tick, check whether net
                // realized P&L (excluding skimmed dollars) crossed the next
                // threshold and convert that chunk to base asset at last_mid.
                if skim_cfg.is_some() && last_mid.0 > Decimal::ZERO {
                    let rep = tracker.report(last_mark);
                    let net_now = rep.realized.0 + rep.funding.0 - rep.fees.0 - skim_total_usdt;
                    let gain = net_now - last_net_seen;
                    if gain > Decimal::ZERO {
                        profit_since_skim += gain;
                    }
                    while profit_since_skim >= skim_threshold && skim_threshold > Decimal::ZERO {
                        let spot_amount = skim_threshold * skim_ratio;
                        if spot_amount > Decimal::ZERO {
                            let btc_bought = spot_amount / last_mid.0;
                            base_stacked += btc_bought;
                            skim_total_usdt += spot_amount;
                        }
                        // Retained piece (chunk × (1 − skim_ratio)) stays in
                        // perp by NOT being subtracted from realized. The
                        // full chunk is consumed from profit_since_skim so we
                        // don't re-trigger on the same gain.
                        skim_count += 1;
                        profit_since_skim -= skim_threshold;
                    }
                    last_net_seen = rep.realized.0 + rep.funding.0 - rep.fees.0 - skim_total_usdt;
                }
                events_processed += 1;

                // Live tap is published EVERY event — cheap try_write on
                // an Arc<RwLock> with one small clone — so dashboards
                // see open-order counts / position / last fill within a
                // frame of the runner observing it. The PaperReport
                // snapshot (with finalize() cost + disk write) stays
                // at the configured cadence below.
                publish_live(
                    &config.live_tap,
                    &tracker,
                    &fill_sim,
                    &symbol,
                    last_mid,
                    &current_book,
                    buy_fills,
                    sell_fills,
                    buy_volume,
                    sell_volume,
                    &last_fill,
                    peak_long_usdt,
                    peak_short_usdt,
                    || live_metrics(&strategy),
                    bagger_flattens,
                    &bagger_target,
                );

                // PaperReport snapshot: fire on the very FIRST event so
                // the dashboard's bot-detail panel populates instantly
                // (otherwise quiet symbols can take 30-60s to hit the
                // first multiple of snapshot_every_n_events). After
                // that, regular interval cadence applies.
                let first_paper_snapshot = events_processed == 1;
                let interval_due = config.snapshot_every_n_events > 0
                    && events_processed.is_multiple_of(config.snapshot_every_n_events as u64);
                let tap_due = config.snapshot_tap.is_some()
                    && last_tap_publish.elapsed() >= TAP_MIN_INTERVAL;
                if first_paper_snapshot || interval_due || tap_due {
                    let mut report = finalize(
                        &tracker,
                        last_mark,
                        started,
                        events_processed,
                        fills_emitted,
                        &risk_gate,
                        first_event_ts,
                        last_event_ts,
                        skim_cfg,
                        skim_count,
                        skim_total_usdt,
                        base_stacked,
                        &symbol,
                        buy_volume,
                        sell_volume,
                        buy_fills,
                        sell_fills,
                        peak_position_usdt,
                        peak_long_usdt,
                        peak_short_usdt,
                        position_usdt_sum,
                        position_samples,
                        full_fills,
                        partial_fills,
                        liq_model.as_ref().map(|m| m.count()).unwrap_or(0),
                fill_rate.peak_per_min,
                rejected_orders,
                    );
                    report.runtime_secs = resumed_runtime_secs.saturating_add(report.runtime_secs);
                    report.sim_duration_secs =
                        resumed_sim_duration_secs.saturating_add(report.sim_duration_secs);
                    // Skip the disk write on the first-event publish —
                    // there's no meaningful state to persist before any
                    // events have accumulated, and we don't want every
                    // bot to spam the filesystem on startup. ALSO skip
                    // disk writes on time-only `tap_due` ticks; only the
                    // event-count cadence (interval_due) earns persistence.
                    if !first_paper_snapshot
                        && interval_due
                        && let Err(e) = state::write_snapshot(&report, &config.state_dir, &run_id)
                    {
                        warn!("snapshot write failed: {}", e);
                    }
                    if let Some(ref tap) = config.snapshot_tap
                        && let Ok(mut guard) = tap.try_write()
                    {
                        *guard = Some(report.clone());
                        last_tap_publish = Instant::now();
                    }
                    // Equity-curve CSV append. Open + header on first
                    // tick; bounded buffered writer so we don't fsync on
                    // every snapshot. Errors are warned but never fatal.
                    if let Some(ref path) = equity_csv_path {
                        if equity_csv_writer.is_none() {
                            match std::fs::File::create(path) {
                                Ok(f) => {
                                    let mut w = std::io::BufWriter::new(f);
                                    use std::io::Write;
                                    let _ = writeln!(
                                        w,
                                        "ts_ns,sim_secs,fills,pos_size,realized,unrealized,fees,funding,net"
                                    );
                                    equity_csv_writer = Some(w);
                                }
                                Err(e) => warn!(
                                    path = %path.display(),
                                    error = %e,
                                    "equity csv open failed; curve disabled for this run"
                                ),
                            }
                        }
                        if let Some(w) = equity_csv_writer.as_mut() {
                            use std::io::Write;
                            let ts_ns = last_event_ts.map(|t| t.0).unwrap_or(0);
                            let pos_size = tracker.snapshot().size.0;
                            let _ = writeln!(
                                w,
                                "{},{},{},{},{},{},{},{},{}",
                                ts_ns,
                                report.sim_duration_secs,
                                report.fills_emitted,
                                pos_size,
                                report.realized.0,
                                report.unrealized.0,
                                report.fees.0,
                                report.funding.0,
                                report.net.0,
                            );
                        }
                    }
                }
            }
            // Live mode: process real exchange fills.
            // When external_fills is None this arm always returns Poll::Pending
            // (the future never resolves), so it never fires in paper mode.
            fill = async {
                match external_fills.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let Some(fill) = fill else {
                    // Channel closed unexpectedly — either planned
                    // shutdown (cancellable user_stream tasks dropped
                    // the sender) or the WS pump exited mid-session.
                    // Drop out so the supervisor can re-spawn with a
                    // fresh subscription.
                    warn!("external fill channel closed; runner exiting for respawn");
                    break;
                };
                // Dedup vs the REST gap-fill path: if reconciliation already
                // applied this trade id (it beat the WS delivery), skip —
                // applying twice would double-count position + PnL. A real
                // Binance fill always carries a trade id; a `None` here is
                // unexpected, so fall through and apply (legacy behaviour)
                // rather than silently drop a fill.
                if let Some(tid) = fill.trade_id
                    && !trade_dedup.insert(tid, fill.ts.0 / 1_000_000)
                {
                    debug!(
                        trade_id = tid,
                        "WS fill already applied via REST reconciliation; skipping duplicate"
                    );
                    // Only the stream says an order is done: the REST trade
                    // shrank it and left it in the mirror.
                    if fill.is_full {
                        take_profit.filled_whole(fill.quote_id);
                        bagger_order.filled_whole(fill.quote_id);
                        fill_sim.drop_filled(fill.quote_id);
                    }
                    continue;
                }
                take_profit.filled(fill.quote_id, fill.size.0);
                bagger_order.filled(fill.quote_id, fill.size.0);
                if fill.is_full {
                    take_profit.filled_whole(fill.quote_id);
                    bagger_order.filled_whole(fill.quote_id);
                }
                let fill_clone = fill.clone();
                let fill_is_full = fill_clone.is_full;
                apply_fill(
                    fill,
                    &mut tracker,
                    &mut risk_gate,
                    &mut fills_emitted,
                    &mut full_fills,
                    &mut partial_fills,
                    &mut buy_fills,
                    &mut sell_fills,
                    &mut buy_volume,
                    &mut sell_volume,
                    &mut fill_rate,                    alert_sink.as_deref(),
                    &symbol,
                )
                .await;
                // A bag may end, and the next begin, between two status ticks.
                take_profit.observe(tracker.snapshot().size.0);
                // Before the strategy is told: a bag flattened whole is its own
                // again.
                bagger_order.observe(tracker.snapshot().size.0, &mut live);
                // A fill is proof the venue is reachable + responsive on
                // both sides. Clear any accumulated per-side failure
                // counter so a prior burst of `-5022` (PostOnly cross)
                // rejections doesn't permanently block the close-side
                // quote from re-placing — the bug that stranded a
                // carried-over short for 59m on 2026-05-24 because the
                // close-side BID had hit `MAX_FAILS_PER_SIDE` and
                // `side_fails` only auto-reset on `CancelAll` (which
                // SS's close-side path never emits).
                live.side_fails.remove(symbol.base.0.as_ref());
                last_fill = Some(fill_clone.clone());
                if let Some(ref tap) = config.snapshot_tap {
                    let mut report = finalize(
                        &tracker,
                        last_mark,
                        started,
                        events_processed,
                        fills_emitted,
                        &risk_gate,
                        first_event_ts,
                        last_event_ts,
                        skim_cfg,
                        skim_count,
                        skim_total_usdt,
                        base_stacked,
                        &symbol,
                        buy_volume,
                        sell_volume,
                        buy_fills,
                        sell_fills,
                        peak_position_usdt,
                        peak_long_usdt,
                        peak_short_usdt,
                        position_usdt_sum,
                        position_samples,
                        full_fills,
                        partial_fills,
                        liq_model.as_ref().map(|m| m.count()).unwrap_or(0),
                fill_rate.peak_per_min,
                rejected_orders,
                    );
                    report.runtime_secs = resumed_runtime_secs.saturating_add(report.runtime_secs);
                    report.sim_duration_secs =
                        resumed_sim_duration_secs.saturating_add(report.sim_duration_secs);
                    if let Ok(mut guard) = tap.try_write() {
                        *guard = Some(report);
                    }
                }
                // A fill of one of the runner's own orders is none of the
                // strategy's: it is told what became of the position instead,
                // after a partial fill too.
                let of_runner = fill_sim.is_manager(fill_clone.quote_id);
                // Partial fill: order is still resting on the book, shrink it
                // in FillSim and do not notify the strategy — the strategy
                // should keep waiting for the remaining size.
                if !fill_is_full {
                    // Only a fill with a trade id is known to be applied once.
                    if fill_clone.trade_id.is_some() {
                        fill_sim.fill_resting(fill_clone.quote_id, fill_clone.size);
                    } else {
                        fill_sim.forget_filled(fill_clone.quote_id);
                    }
                publish_live(
                    &config.live_tap,
                    &tracker,
                    &fill_sim,
                    &symbol,
                    last_mid,
                    &current_book,
                    buy_fills,
                    sell_fills,
                    buy_volume,
                    sell_volume,
                    &last_fill,
                    peak_long_usdt,
                    peak_short_usdt,
                    || live_metrics(&strategy),
                    bagger_flattens,
                    &bagger_target,
                );
                    if !of_runner {
                        continue;
                    }
                } else {
                    // Sync FillSim: drop the consumed quote so
                    // `live_quotes_for` returns the correct open count for the
                    // strategy.
                    fill_sim.drop_quote(fill_clone.quote_id);
                }

                // Notify the strategy of its own fill so re-entry / rolling
                // ladder logic fires, or of what a runner order's fill left.
                // Dispatch resulting actions to the venue (Quote => place +
                // record id in fill_sim; Cancel => cancel).
                let post_fill_pos = tracker.snapshot();
                let post_fill_quotes = fill_sim.live_quotes_for(&symbol);
                let liqs = liq_window.observe(fill_clone.ts.0);
                let strategy_fills: &[Fill] = if of_runner {
                    &[]
                } else {
                    std::slice::from_ref(&fill_clone)
                };
                let fill_ctx = StrategyContext {
                    symbol: &symbol,
                    now: fill_clone.ts,
                    position: &post_fill_pos,
                    recent_fills: strategy_fills,
                    latest_book: &current_book,
                    open_quotes: &post_fill_quotes,
                    recent_liqs: liqs,
                };
                let fill_actions = if of_runner {
                    strategy.on_position_changed(&fill_ctx)
                } else {
                    strategy.on_event(&fill_ctx, &MarketEvent::Fill(fill_clone.clone()))
                };
                dispatch_post_fill_actions(
                    fill_actions,
                    &venue,
                    &mut fill_sim,
                    &symbol,
                    fill_clone.ts,
                    &post_fill_pos,
                    &current_book,
                    true,
                    &mut live,
                    config.min_notional,
                    config.min_qty,
                    current_max_position,
                    inventory_boost,
                )
                .await;
                // Publish AFTER local mirror has dropped the filled order and
                // recorded the newly-created pair. Publishing earlier showed
                // transient/stale open b/s counts under fill bursts.
                publish_live(
                    &config.live_tap,
                    &tracker,
                    &fill_sim,
                    &symbol,
                    last_mid,
                    &current_book,
                    buy_fills,
                    sell_fills,
                    buy_volume,
                    sell_volume,
                    &last_fill,
                    peak_long_usdt,
                    peak_short_usdt,
                    || live_metrics(&strategy),
                    bagger_flattens,
                    &bagger_target,
                );
            }
            _ = status_tick.tick() => {
                let pos = tracker.snapshot();
                // A quiet market sends no events: retry what is owed here too.
                if live_mode {
                    let now = last_event_ts.unwrap_or(Timestamp(0));
                    let open_quotes = fill_sim.live_quotes_for(&symbol);
                    let ctx = StrategyContext {
                        symbol: &symbol,
                        now,
                        position: &pos,
                        recent_fills: &[],
                        latest_book: &current_book,
                        open_quotes: &open_quotes,
                        recent_liqs: &[],
                    };
                    live.ask_for_exit(&mut strategy, &ctx, config.min_qty);
                    let actions = if std::mem::take(&mut runner_fill_replayed) {
                        strategy.on_position_changed(&ctx)
                    } else {
                        Vec::new()
                    };
                    let market = Market {
                        symbol: &symbol,
                        position: pos.size.0,
                        book: &current_book,
                        ts: now,
                        min_notional: config.min_notional,
                        min_qty: config.min_qty,
                    };
                    live.dispatch(actions, &venue, &mut fill_sim, &market)
                        .await;
                }
                let quotes = fill_sim.live_quotes_for(&symbol);
                let (open_buys, open_sells) = quotes.iter().fold((0u32, 0u32), |(b, s), (_, q)| {
                    match q.side {
                        tikr_core::Side::Bid => (b + 1, s),
                        tikr_core::Side::Ask => (b, s + 1),
                    }
                });
                // Always refresh live_tap + snapshot_tap so the TUI's
                // uptime timer stays live (uptime isn't in the
                // fingerprint dedup below). Without this, idle bots
                // appear frozen because snapshot_tap is otherwise only
                // refreshed on Fill / BookUpdate events.
                publish_live(
                    &config.live_tap,
                    &tracker,
                    &fill_sim,
                    &symbol,
                    last_mid,
                    &current_book,
                    buy_fills,
                    sell_fills,
                    buy_volume,
                    sell_volume,
                    &last_fill,
                    peak_long_usdt,
                    peak_short_usdt,
                    || live_metrics(&strategy),
                    bagger_flattens,
                    &bagger_target,
                );
                if let Some(ref tap) = config.snapshot_tap {
                    let mut heartbeat = finalize(
                        &tracker,
                        last_mark,
                        started,
                        events_processed,
                        fills_emitted,
                        &risk_gate,
                        first_event_ts,
                        last_event_ts,
                        skim_cfg,
                        skim_count,
                        skim_total_usdt,
                        base_stacked,
                        &symbol,
                        buy_volume,
                        sell_volume,
                        buy_fills,
                        sell_fills,
                        peak_position_usdt,
                        peak_long_usdt,
                        peak_short_usdt,
                        position_usdt_sum,
                        position_samples,
                        full_fills,
                        partial_fills,
                        liq_model.as_ref().map(|m| m.count()).unwrap_or(0),
                fill_rate.peak_per_min,
                rejected_orders,
                    );
                    heartbeat.runtime_secs =
                        resumed_runtime_secs.saturating_add(heartbeat.runtime_secs);
                    heartbeat.sim_duration_secs =
                        resumed_sim_duration_secs.saturating_add(heartbeat.sim_duration_secs);
                    if let Ok(mut guard) = tap.try_write() {
                        *guard = Some(heartbeat);
                    }
                }
                // Take-profit: when unrealized P&L exceeds `take_profit_pct` of
                // the wallet, rest a reduce-only maker limit at the touch to lock
                // in HALF the bag. At most one such order at a time; it's tracked
                // in FillSim so it resolves cleanly (fill drops it; we cancel +
                // drop it if the move reverses back under the threshold).
                if take_profit_enabled {
                    let size = pos.size.0;
                    let avg = pos.avg_entry.0;
                    let mark = if last_mark.0 > Decimal::ZERO {
                        last_mark.0
                    } else {
                        last_mid.0
                    };
                    // Signed unrealized (mark − avg)·size: >0 = winning (long or short).
                    let unrealized = if avg > Decimal::ZERO && mark > Decimal::ZERO {
                        (mark - avg) * size
                    } else {
                        Decimal::ZERO
                    };
                    let wallet = wallet_rx
                        .as_mut()
                        .map(|rx| *rx.borrow_and_update())
                        .unwrap_or(Decimal::ZERO);
                    let threshold = wallet * take_profit_pct / Decimal::from(100);

                    // Reducing side + touch: long → sell at best ask, short →
                    // buy at best bid.
                    let (tp_side, touch) = if size > Decimal::ZERO {
                        (
                            tikr_core::Side::Ask,
                            current_book.asks.first().map(|l| l.price.0),
                        )
                    } else {
                        (
                            tikr_core::Side::Bid,
                            current_book.bids.first().map(|l| l.price.0),
                        )
                    };

                    take_profit.observe(size);

                    // A take-profit that got no answer, now looked up.
                    for (state, _) in live.unknown.take_settled(Origin::TakeProfit) {
                        take_profit.settled(state, size.abs());
                    }

                    // Manage a resting profit-lock. Cancel it if the move reversed
                    // back under the threshold (don't sell the bag cheaply), if a
                    // late fill of an earlier one made it too big, if an exit of
                    // the strategy waits for its side, OR re-peg it
                    // when the market has drifted too far (>10 bps) from where it
                    // rests — cancel here and let the placement block below
                    // re-rest it at the fresh touch on this same tick.
                    if let Some((id, price)) = take_profit.resting(&fill_sim) {
                        let repeg_tol = Decimal::new(1, 3); // 0.001 = 10 bps
                        let drifted = touch.is_some_and(|t| {
                            t > Decimal::ZERO && (t - price).abs() / t > repeg_tol
                        });
                        // In a rate limit the order is left as it rests.
                        if (unrealized < threshold
                            || drifted
                            || take_profit.outdated()
                            || live.exits.maker.live(size).is_some())
                            && !live.cooling()
                        {
                            match venue.cancel(id).await {
                                Ok(()) | Err(tikr_venue::VenueError::UnknownQuote) => {}
                                // It may still rest: owed like any other cancel,
                                // and no new one goes out until it is confirmed.
                                Err(e) => {
                                    warn!(error = ?e, "take-profit: cancel failed — retrying");
                                    live.note_rate_limit(&e);
                                    live.owe_cancel(id);
                                }
                            }
                            fill_sim.drop_quote(id);
                            if drifted && unrealized >= threshold {
                                info!(
                                    touch = ?touch,
                                    "take-profit: re-pegging to the touch (price drifted)"
                                );
                            }
                        }
                    }

                    // One that left the book, by whatever means, may have filled
                    // unheard: no other goes out until the venue's position is the
                    // one the runner's fills add up to.
                    if take_profit.gone(&fill_sim)
                        && !live.cooling()
                        && !live.owes_cancel()
                        && !live.unknown.holds(Origin::TakeProfit)
                    {
                        match venue.position(&symbol).await {
                            Ok(venue_pos)
                                if (venue_pos.size.0 - size).abs() <= POSITION_NOISE =>
                            {
                                // Its id stays marked as the runner's: a
                                // listing may still have it after its cancel.
                                take_profit.judge();
                            }
                            // The reconciliation replays the fills, or sets the
                            // position from the venue's.
                            Ok(_) if take_profit.disagrees() => recon_tick.reset_immediately(),
                            Ok(_) => {}
                            Err(e) => {
                                warn!(error = ?e, "take-profit: cannot read the position");
                                live.note_rate_limit(&e);
                            }
                        }
                    }

                    // Place a fresh order (or re-rest one just cancelled) when we
                    // hold a winning bag past the threshold and nothing is out.
                    // Reduce-only maker at the touch. None beside a held close,
                    // which would have to cancel it, or while a resting exit
                    // waits to be sent, which would take it for an order to
                    // leave the position to.
                    if let Some(half) = take_profit.next_size(size.abs())
                        && half >= config.min_qty
                        // With the bagger's order it offers no more than the
                        // position, and none goes out while that empties it.
                        && half <= size.abs() - bagger_order.offered(&fill_sim)
                        && !live.flattening
                        && !live.cooling()
                        && !live.owes_cancel()
                        && live.exits.close.live(size).is_none()
                        && live.exits.maker.live(size).is_none()
                        && threshold > Decimal::ZERO
                        && unrealized >= threshold
                        && let Some(px) = touch
                        && px > Decimal::ZERO
                    {
                        let intent = QuoteIntent {
                            symbol: symbol.clone(),
                            side: tp_side,
                            price: Price(px),
                            size: tikr_core::Size(half),
                            tif: tikr_core::TimeInForce::PostOnly,
                            kind: tikr_core::QuoteKind::Point,
                            reduce_only: true,
                        };
                        match venue
                            .reduce_only_limit(&symbol, tp_side, Price(px), tikr_core::Size(half))
                            .await
                        {
                            Ok(id) => {
                                let now_ts = last_event_ts.unwrap_or(Timestamp(0));
                                fill_sim.enqueue_place_with_id(intent, now_ts, id);
                                // Hide this reduce-only order from the
                                // strategy so it can't re-quote against or
                                // cancel the manager's profit-lock.
                                fill_sim.mark_manager(id);
                                take_profit.sent(Some(id), px, half, size.abs());
                                info!(
                                    unrealized = %unrealized,
                                    threshold = %threshold,
                                    half = %half,
                                    price = %px,
                                    "take-profit: resting reduce-only maker to lock in half the bag"
                                );
                            }
                            Err(e) => {
                                warn!(error = ?e, "take-profit: reduce_only_limit failed");
                                live.note_rate_limit(&e);
                                if matches!(e, tikr_venue::VenueError::ReduceOnlyRejected { .. }) {
                                    take_profit.refused();
                                }
                                if live
                                    .unknown
                                    .track_if_unknown(&e, &intent, Origin::TakeProfit)
                                {
                                    take_profit.sent(None, px, half, size.abs());
                                }
                            }
                        }
                    }
                }
                let fingerprint = (fills_emitted, open_buys, open_sells, pos.size.0);
                if last_status_fingerprint.as_ref() == Some(&fingerprint) {
                    continue;
                }
                last_status_fingerprint = Some(fingerprint);
                let pnl = tracker.report(last_mark);
                let elapsed = started.elapsed().as_secs() + resumed_runtime_secs;
                let fills_per_min = if elapsed > 0 {
                    (fills_emitted as f64) * 60.0 / (elapsed as f64)
                } else {
                    0.0
                };
                let base_value = pos.size.0 * last_mid.0;
                let acct = if let Some(sc) = skim_cfg.as_ref() {
                    sc.budget + pnl.net.0 + skim_total_usdt + base_stacked * last_mid.0
                } else {
                    pnl.net.0
                };
                info!(
                    target: "tikr_paper::status",
                    symbol = %symbol.base.0,
                    runtime_s = elapsed,
                    fills = fills_emitted,
                    buy = buy_fills,
                    sell = sell_fills,
                    fpm = format!("{:.1}", fills_per_min),
                    open_b = open_buys,
                    open_s = open_sells,
                    pos = %pos.size.0,
                    base_usdt = %base_value.round_dp(2),
                    last = %last_mid.0,
                    realized = %pnl.realized.0.round_dp(4),
                    fees = %pnl.fees.0.round_dp(4),
                    mtm = %pnl.net.0.round_dp(4),
                    acct = %acct.round_dp(4),
                    skims = skim_count,
                    skim_usd = %skim_total_usdt.round_dp(2),
                    base_stk = %base_stacked.round_dp(6),
                    "status"
                );
            }
            _ = recon_tick.tick(), if live_mode => {
                // ── 1) REST gap-fill: replay fills the WS stream missed. ──────
                // Authoritative source of truth for missed executions. Each
                // fetched trade carries its venue trade id; the dedup set skips
                // the ones already applied (WS or a prior tick), so only the
                // genuinely-missed fills are replayed — through the SAME
                // apply_fill path as live fills, preserving realized PnL, fees,
                // and fill counts. This is what makes a WS gap fully
                // attributable, unlike the force_reconcile fallback below which
                // only snaps the net size. The resting-order side is handled by
                // the open_orders reconciliation further down (a filled order's
                // FillSim ghost is dropped there).
                match venue.fills_since(&symbol, reconcile_from_ns).await {
                    Ok(trades) => {
                        let mut replayed = 0u32;
                        let mut max_ts_ms = reconcile_from_ns / 1_000_000;
                        for fill in trades {
                            let ts_ms = fill.ts.0 / 1_000_000;
                            if ts_ms > max_ts_ms {
                                max_ts_ms = ts_ms;
                            }
                            match fill.trade_id {
                                // Already applied (WS delivered it, or an
                                // earlier reconciliation tick) — skip.
                                Some(id) if !trade_dedup.insert(id, ts_ms) => continue,
                                // No trade id: can't dedup safely against the WS
                                // stream, so skip rather than risk double-apply.
                                None => continue,
                                Some(_) => {}
                            }
                            // `is_full` of a REST trade does not say whether
                            // the order is done: the listing below does.
                            fill_sim.fill_resting(fill.quote_id, fill.size);
                            take_profit.filled(fill.quote_id, fill.size.0);
                            bagger_order.filled(fill.quote_id, fill.size.0);
                            runner_fill_replayed |= fill_sim.is_manager(fill.quote_id);
                            apply_fill(
                                fill,
                                &mut tracker,
                                &mut risk_gate,
                                &mut fills_emitted,
                                &mut full_fills,
                                &mut partial_fills,
                                &mut buy_fills,
                                &mut sell_fills,
                                &mut buy_volume,
                                &mut sell_volume,
                                &mut fill_rate,                                alert_sink.as_deref(),
                                &symbol,
                            )
                            .await;
                            take_profit.observe(tracker.snapshot().size.0);
                            bagger_order.observe(tracker.snapshot().size.0, &mut live);
                            replayed += 1;
                        }
                        if replayed > 0 {
                            warn!(
                                replayed,
                                "fill reconciliation: replayed missed fills from REST userTrades (WS gap) with full PnL/fee attribution"
                            );
                        }
                        // Advance the look-back window + prune the dedup set,
                        // keeping a RECONCILE_LOOKBACK overlap so a boundary-
                        // straddling / out-of-order fill is still caught next
                        // tick.
                        let lookback_ms = RECONCILE_LOOKBACK.as_millis() as u64;
                        // Advance the window to (newest seen − lookback), but
                        // NEVER regress: on idle ticks `max_ts_ms` is stale, so
                        // an unconditional subtract would walk the window
                        // backward every tick and re-fetch an ever-growing
                        // range. Clamp to the current start to keep it
                        // monotonic while preserving the look-back overlap.
                        let cur_from_ms = reconcile_from_ns / 1_000_000;
                        let new_from_ms = cur_from_ms.max(max_ts_ms.saturating_sub(lookback_ms));
                        reconcile_from_ns = new_from_ms.saturating_mul(1_000_000);
                        trade_dedup.prune(new_from_ms);
                    }
                    Err(e) => {
                        warn!(error = ?e, "fill reconciliation: fills_since failed; will retry next tick")
                    }
                }

                // ── 2) Position-drift fallback: ground-truth via venue.position.
                // After the REST replay above, any remaining drift is a gap the
                // trade history could NOT explain (e.g. a brief resume window,
                // or a venue-side adjustment). Snap the net size as a last
                // resort — PnL for an unexplained gap stays unattributable, but
                // the explained common case (WS missed fills) is now handled by
                // step 1 with full attribution.
                match venue.position(&symbol).await {
                    Ok(venue_pos) => {
                        let tracker_size = tracker.snapshot().size.0;
                        let venue_size = venue_pos.size.0;
                        let drift = (tracker_size - venue_size).abs();
                        if drift > POSITION_NOISE {
                            warn!(
                                tracker_size = %tracker_size,
                                venue_size = %venue_size,
                                drift = %drift,
                                "position drift persists after REST trade replay — unexplained gap; force-reconciling tracker size to venue as last resort (PnL for this residual gap is not attributable)"
                            );
                            take_profit.drifted(tracker_size, venue_size);
                            bagger_order.drifted(tracker_size, venue_size);
                            tracker.force_reconcile(
                                SignedSize(venue_size),
                                venue_pos.avg_entry,
                            );
                            // The position now counts fills no order was told
                            // of.
                            fill_sim.forget_filled_for(&symbol);
                            bagger_order.observe(venue_size, &mut live);
                        }
                        live.unknown.reread_done();
                        if venue_size.is_zero() {
                            live.venue_flat();
                        }
                    }
                    Err(e) => {
                        warn!(error = ?e, "position drift check: venue.position failed");
                        live.unknown.reread_failed();
                    }
                }
                // Order reconciliation: ground-truth via venue.open_orders.
                // Drop any FillSim ghosts (silent cancel / expiry / lost WS
                // events). One REST call every 30 s per bot — cheap relative
                // to event rate.
                let asked = Instant::now();
                match venue.open_orders(&symbol).await {
                    Ok(orders) => {
                        let venue_open = orders.len();
                        // Orphan sweep: when the strategy's expected max
                        // open-order count is set and exceeded, wipe +
                        // let strategy re-emit on next event. Disabled
                        // (max=0) for grid strategies that deliberately
                        // keep many resting orders.
                        // `max_expected_open_orders` bounds the STRATEGY's
                        // orders; the runner's own resting take-profit is on
                        // the venue too, as is the bagger's order. Without
                        // headroom for them, a 2-order strategy + TP = 3 > 2 →
                        // this sweep would nuke the whole book (TP included)
                        // every 30s.
                        let manager_orders = usize::from(take_profit.resting(&fill_sim).is_some())
                            + usize::from(bagger_order.resting(&fill_sim).is_some());
                        let mut swept = false;
                        if config.max_expected_open_orders > 0
                            && venue_open > config.max_expected_open_orders + manager_orders
                        {
                            warn!(
                                venue_open,
                                max_expected = config.max_expected_open_orders,
                                manager_orders,
                                "order reconciliation: open count > max_expected, cancelling all"
                            );
                            let sent = Instant::now();
                            if live.cooling() {
                                // Sent once the venue takes requests again.
                                live.owe_cancel_all();
                            } else if let Err(e) = venue.cancel_all(&symbol).await {
                                warn!(error = ?e, "orphan sweep: cancel_all failed");
                                live.note_rate_limit(&e);
                                live.owe_cancel_all();
                            } else {
                                fill_sim.drop_quotes_for(&symbol);
                                live.unknown.cancel_all_confirmed(sent);
                                swept = true;
                            }
                            live.orders_cancelled();
                        }
                        // `orders` was listed before the sweep's cancel:
                        // reconciling with it would bring them all back.
                        let (removed, added) = if swept {
                            (0, 0)
                        } else {
                            fill_sim.reconcile_quotes_for(&symbol, &orders, asked)
                        };
                        if removed > 0 || added > 0 {
                            warn!(
                                ghosts = removed,
                                missing = added,
                                venue_open,
                                "order reconciliation: synced FillSim mirror to venue"
                            );
                publish_live(
                    &config.live_tap,
                    &tracker,
                    &fill_sim,
                    &symbol,
                    last_mid,
                    &current_book,
                    buy_fills,
                    sell_fills,
                    buy_volume,
                    sell_volume,
                    &last_fill,
                    peak_long_usdt,
                    peak_short_usdt,
                    || live_metrics(&strategy),
                    bagger_flattens,
                    &bagger_target,
                );
                        }
                    }
                    Err(e) => {
                        warn!(error = ?e, "order reconciliation: venue.open_orders failed");
                    }
                }
            }
        }
    }

    if live_mode {
        live.publish_own(&fill_sim, &symbol, tracker.snapshot().size.0);
    }

    // Drain pending FillSim actions and emit strategy on_shutdown actions.
    // Shutdown actions skip the risk gate — cancel-all is always allowed.
    let pos = tracker.snapshot();
    let now_ts = current_book.ts;
    let shutdown_quotes = fill_sim.live_quotes_for(&symbol);
    let liqs = liq_window.observe(now_ts.0);
    let ctx = StrategyContext {
        symbol: &symbol,
        now: now_ts,
        position: &pos,
        recent_fills: &[],
        latest_book: &current_book,
        open_quotes: &shutdown_quotes,
        recent_liqs: liqs,
    };
    let shutdown_actions = strategy.on_shutdown(&ctx);
    for action in shutdown_actions {
        fill_sim.on_action(action, now_ts);
    }

    // Final finalize. With a retrace tail this is the POST-retrace state (the
    // held bag rounded out); its NET becomes `projected_net`. The REAL report is
    // the boundary snapshot taken when the tail began. Without a tail there's no
    // boundary → this IS the real report and projected_net == net.
    let post = finalize(
        &tracker,
        last_mark,
        started,
        events_processed,
        fills_emitted,
        &risk_gate,
        first_event_ts,
        last_event_ts,
        skim_cfg,
        skim_count,
        skim_total_usdt,
        base_stacked,
        &symbol,
        buy_volume,
        sell_volume,
        buy_fills,
        sell_fills,
        peak_position_usdt,
        peak_long_usdt,
        peak_short_usdt,
        position_usdt_sum,
        position_samples,
        full_fills,
        partial_fills,
        liq_model.as_ref().map(|m| m.count()).unwrap_or(0),
        fill_rate.peak_per_min,
        rejected_orders,
    );
    let projected = post.net;
    let mut report = boundary_report.take().unwrap_or(post);
    report.runtime_secs = resumed_runtime_secs.saturating_add(report.runtime_secs);
    report.sim_duration_secs = resumed_sim_duration_secs.saturating_add(report.sim_duration_secs);
    report.projected_net = projected;
    // SPOT fields: populate from fill_sim when a spot seed was provided.
    if let Some((cash0, units0, p0)) = spot_seed {
        let spot_usd = fill_sim.spot_cash();
        let spot_asset = fill_sim.spot_units();
        report.spot_usd = Notional(spot_usd);
        report.spot_asset_units = Notional(spot_asset);
        report.spot_value_at_market = Notional((spot_usd + spot_asset * last_mark.0).round_dp(8));
        report.spot_harvest_at_start =
            Notional(((spot_usd + spot_asset * p0) - (cash0 + units0 * p0)).round_dp(8));
    }
    if let Err(e) = state::write_snapshot(&report, &config.state_dir, &run_id) {
        warn!("final snapshot write failed: {}", e);
    }
    if let Some(ref tap) = config.snapshot_tap
        && let Ok(mut guard) = tap.try_write()
    {
        *guard = Some(report.clone());
    }
    info!(
        runtime_secs = report.runtime_secs,
        events = events_processed,
        fills = fills_emitted,
        net = %report.net.0,
        "paper runner done"
    );
    report
}

/// Best-effort valuation price (top-of-book mid) from a snapshot, for position
/// notional checks. `None` when either side is empty.
fn snapshot_mid(book: &tikr_core::Snapshot) -> Option<Decimal> {
    let bid = book.bids.first()?.price.0;
    let ask = book.asks.first()?.price.0;
    Some((bid + ask) / Decimal::from(2))
}

/// Bot-side worst-case inventory cap, applied at order placement (the same
/// shape as the exchange margin check, but at the bot's own wallet limit
/// rather than `balance × leverage`). For each add-side Quote, the worst-case
/// fill is `current position + all resting same-side notional + everything
/// accepted earlier in this batch + this order`. Drop the order if that would
/// breach `cap`; reducing-side orders and Cancel/Requote/CancelAll always
/// pass. Checking worst-case (not just current position) is what bounds the
/// PEAK — otherwise a flat strategy can pre-place a deep ladder that later
/// sweeps far past the cap before any single order looks over-limit.
///
/// `signed_pos_notional` is the current signed position notional (+ = long);
/// `resting_bid`/`resting_ask` are the summed notionals of orders already
/// resting on each side. A non-positive `cap` disables the gate. In `live`
/// mode a reduce-only quote always passes.
fn apply_bot_inventory_cap(
    actions: Vec<tikr_strategy::Action>,
    signed_pos_notional: Decimal,
    mut resting_bid: Decimal,
    mut resting_ask: Decimal,
    cap: Decimal,
    live: bool,
) -> Vec<tikr_strategy::Action> {
    if cap <= Decimal::ZERO {
        return actions;
    }
    let mut out = Vec::with_capacity(actions.len());
    for action in actions {
        if let tikr_strategy::Action::Quote(intent) = &action {
            let n = intent.price.0 * intent.size.0;
            let breaches = match intent.side {
                // Worst case: all bids fill → long grows by resting_bids + n.
                Side::Bid => signed_pos_notional + resting_bid + n > cap,
                // Worst case: all asks fill → short grows → must stay > -cap.
                Side::Ask => signed_pos_notional - resting_ask - n < -cap,
            };
            // The venue keeps a live reduce-only order from growing anything.
            if breaches && !(live && intent.reduce_only) {
                continue;
            }
            match intent.side {
                Side::Bid => resting_bid += n,
                Side::Ask => resting_ask += n,
            }
        }
        out.push(action);
    }
    out
}

/// Scale the inventory-*reducing* side's Quote sizes up on a curve as the
/// signed position approaches the per-bot cap, leaving the growing side and
/// all non-Quote actions untouched. See [`InventoryBoostConfig`].
///
/// `signed_pos_notional` is the current signed position notional (+ = long);
/// `cap` is the per-bot position cap (the same value fed to
/// [`apply_bot_inventory_cap`]). A non-positive cap or `max_boost_pct`
/// disables the boost. The boosted size is rounded back to the original
/// size's decimal scale to stay on the venue lot grid, and never shrinks a
/// quote below its original size.
fn apply_inventory_size_boost(
    actions: Vec<tikr_strategy::Action>,
    signed_pos_notional: Decimal,
    cap: Decimal,
    avg_price: Decimal,
    cfg: InventoryBoostConfig,
) -> Vec<tikr_strategy::Action> {
    if cfg.max_boost_pct <= Decimal::ZERO {
        return actions;
    }
    // Target side. Default (chase=false): the inventory-REDUCING side — a long
    // (+) is reduced by Ask sells, a short (-) by Bid buys. With chase=true:
    // the inventory-ADDING side instead (long → Bid buys, short → Ask sells),
    // averaging the entry toward mid as the bag fills. Flat → pass through.
    let boost_side = match (signed_pos_notional.cmp(&Decimal::ZERO), cfg.chase) {
        (std::cmp::Ordering::Greater, false) => Side::Ask, // long, reduce
        (std::cmp::Ordering::Less, false) => Side::Bid,    // short, reduce
        (std::cmp::Ordering::Greater, true) => Side::Bid,  // long, add (chase)
        (std::cmp::Ordering::Less, true) => Side::Ask,     // short, add (chase)
        (std::cmp::Ordering::Equal, _) => return actions,
    };
    let exponent_of = |r: Decimal| -> Decimal {
        let e = if cfg.curve_exponent > Decimal::ZERO {
            cfg.curve_exponent
        } else {
            Decimal::ONE
        };
        if e == Decimal::ONE { r } else { r.powd(e) }
    };

    // Profit-gated mode: size each quote by how far its price sits past avg in
    // the relevant direction. The REDUCING side (boost_side) is boosted by its
    // FAVORABLE distance (banks a gain — `max_boost_pct`/`profit_full_bps`); the
    // ADDING side (the opposite) is boosted by its UNFAVORABLE distance (averages
    // down a long / up a short — `add_boost_pct`/`add_full_bps`), a tamer cousin
    // of `size_mult` that only fires when actually underwater. Needs no cap
    // reference (works cap-off). chase mode is left alone.
    if cfg.profit_gated && !cfg.chase {
        let add_side = match boost_side {
            Side::Ask => Side::Bid,
            Side::Bid => Side::Ask,
        };
        let reduce_on = cfg.max_boost_pct > Decimal::ZERO && cfg.profit_full_bps > Decimal::ZERO;
        let add_on = cfg.add_boost_pct > Decimal::ZERO && cfg.add_full_bps > Decimal::ZERO;
        if avg_price <= Decimal::ZERO || (!reduce_on && !add_on) {
            return actions;
        }
        let bps = Decimal::from(10_000);
        return actions
            .into_iter()
            .map(|action| {
                let tikr_strategy::Action::Quote(mut intent) = action else {
                    return action;
                };
                // Pick the knobs for this quote's side. Reducing side uses the
                // profit boost; adding side uses the (tamer) avg-down boost.
                let (pct, full) = if intent.side == boost_side && reduce_on {
                    (cfg.max_boost_pct, cfg.profit_full_bps)
                } else if intent.side == add_side && add_on {
                    (cfg.add_boost_pct, cfg.add_full_bps)
                } else {
                    return tikr_strategy::Action::Quote(intent);
                };
                // Side-appropriate distance past avg. Ask: priced above avg;
                // Bid: priced below avg. For the reducing side a positive value
                // means "in profit" (sell above / buy below avg); for the adding
                // side it means "underwater" (buy below / sell above avg). Either
                // way we only enlarge when the quote is on the correct side of
                // avg — a reducing quote that would lock a loss, or an adding
                // quote that would worsen the average, is left untouched.
                let dist_bps = match intent.side {
                    Side::Ask => (intent.price.0 - avg_price) / avg_price * bps,
                    Side::Bid => (avg_price - intent.price.0) / avg_price * bps,
                };
                if dist_bps <= Decimal::ZERO {
                    return tikr_strategy::Action::Quote(intent);
                }
                let ratio = (dist_bps / full).min(Decimal::ONE);
                let mult = Decimal::ONE + (pct / Decimal::from(100)) * exponent_of(ratio);
                if mult > Decimal::ONE {
                    let scale = intent.size.0.scale();
                    let boosted = (intent.size.0 * mult).round_dp(scale);
                    if boosted > intent.size.0 {
                        intent.size = tikr_core::Size(boosted);
                    }
                }
                tikr_strategy::Action::Quote(intent)
            })
            .collect();
    }

    if cap <= Decimal::ZERO {
        return actions;
    }
    let ratio = (signed_pos_notional.abs() / cap).min(Decimal::ONE);
    let exponent = if cfg.curve_exponent > Decimal::ZERO {
        cfg.curve_exponent
    } else {
        Decimal::ONE
    };
    let curved = if exponent == Decimal::ONE {
        ratio
    } else {
        ratio.powd(exponent)
    };
    let mult = Decimal::ONE + (cfg.max_boost_pct / Decimal::from(100)) * curved;
    if mult <= Decimal::ONE {
        return actions;
    }
    actions
        .into_iter()
        .map(|action| {
            if let tikr_strategy::Action::Quote(mut intent) = action {
                if intent.side == boost_side {
                    let scale = intent.size.0.scale();
                    let boosted = (intent.size.0 * mult).round_dp(scale);
                    if boosted > intent.size.0 {
                        intent.size = tikr_core::Size(boosted);
                    }
                }
                tikr_strategy::Action::Quote(intent)
            } else {
                action
            }
        })
        .collect()
}

/// Dispatch a list of post-fill strategy actions into `fill_sim` and,
/// optionally, the live venue.
///
/// **Paper mode** (`live_mode == false`): every action is fed directly to
/// `fill_sim.on_action`; no venue calls are made.
///
/// **Live mode** (`live_mode == true`): [`LiveDispatch::dispatch`] sends them.
#[allow(clippy::too_many_arguments)]
async fn dispatch_post_fill_actions<V: Venue>(
    actions: Vec<tikr_strategy::Action>,
    venue: &V,
    fill_sim: &mut FillSim,
    symbol: &Symbol,
    ts: Timestamp,
    post_fill_pos: &tikr_core::Position,
    current_book: &tikr_core::Snapshot,
    live_mode: bool,
    live: &mut LiveDispatch,
    min_notional: Decimal,
    min_qty: Decimal,
    max_position: Decimal,
    inventory_boost: Option<InventoryBoostConfig>,
) {
    // Inventory-aware order-size boost + bot-side worst-case inventory cap:
    // SimpleGap/MMR-style refills flow through this path, so apply the same
    // size boost (reducing side) and order-placement gate as the main loop.
    // Resting same-side exposure comes from FillSim's live quotes; sum it
    // before dispatching (drops the borrow before the `&mut fill_sim` use
    // below).
    // Profit-gated boost needs no cap reference, so it must run even with the
    // per-bot cap OFF (`max_position == 0`); the legacy |pos|/cap boost and the
    // worst-case cap only apply when the cap is set.
    let profit_gated_boost = matches!(
        inventory_boost,
        Some(b) if b.profit_gated && !b.chase && b.profit_full_bps > Decimal::ZERO
    );
    let actions: Vec<tikr_strategy::Action> = match snapshot_mid(current_book) {
        Some(mid) if max_position > Decimal::ZERO || profit_gated_boost => {
            // Value the cap at COST BASIS like the main loop (see the
            // comment there): marking a losing long down releases the cap
            // and the post-fill refill path would buy deeper into the drop.
            let avg = post_fill_pos.avg_entry.0;
            let cap_price = if avg > Decimal::ZERO { avg } else { mid };
            let signed_pos_notional = post_fill_pos.size.0 * cap_price;
            let actions = match inventory_boost {
                Some(boost) => apply_inventory_size_boost(
                    actions,
                    signed_pos_notional,
                    max_position,
                    avg,
                    boost,
                ),
                None => actions,
            };
            if max_position > Decimal::ZERO {
                let (resting_bid, resting_ask) = fill_sim.committed_notional_by_side(symbol);
                apply_bot_inventory_cap(
                    actions,
                    signed_pos_notional,
                    resting_bid,
                    resting_ask,
                    max_position,
                    live_mode,
                )
            } else {
                actions
            }
        }
        _ => actions,
    };
    if !live_mode {
        // Paper mode: pipe all actions straight into FillSim.
        for action in actions {
            fill_sim.on_action(action, ts);
        }
        return;
    }
    let market = Market {
        symbol,
        position: post_fill_pos.size.0,
        book: current_book,
        ts,
        min_notional,
        min_qty,
    };
    live.dispatch(actions, venue, fill_sim, &market).await;
}

/// Tracks the peak fills-per-minute via a 60s sliding window over fill
/// sim-timestamps (nanoseconds). The average rate (`fills_emitted` /
/// `sim_duration_secs`) hides bursts; this exposes the worst-case minute.
#[derive(Default)]
struct FillRateTracker {
    /// Fill timestamps (ns) within the trailing 60s window, oldest first.
    window: std::collections::VecDeque<u64>,
    /// Largest window size seen = peak fills in any 60s span.
    peak_per_min: u64,
}

impl FillRateTracker {
    /// Record a fill at `ts_ns` and update the running peak.
    fn observe(&mut self, ts_ns: u64) {
        const WINDOW_NS: u64 = 60 * 1_000_000_000;
        self.window.push_back(ts_ns);
        let cutoff = ts_ns.saturating_sub(WINDOW_NS);
        while let Some(&front) = self.window.front() {
            if front < cutoff {
                self.window.pop_front();
            } else {
                break;
            }
        }
        let n = self.window.len() as u64;
        if n > self.peak_per_min {
            self.peak_per_min = n;
        }
    }
}

/// Apply a fill to the tracker, update the risk gate, emit alerts.
///
/// Shared by paper mode (FillSim-synthesized fills) and live mode (external
/// venue fills). Keeping this as a standalone async fn avoids code duplication
/// in the two `select!` arms.
#[allow(clippy::too_many_arguments)]
async fn apply_fill(
    fill: Fill,
    tracker: &mut PositionTracker,
    risk_gate: &mut Option<Box<dyn RiskGate>>,
    fills_emitted: &mut u64,
    full_fills: &mut u64,
    partial_fills: &mut u64,
    buy_fills: &mut u64,
    sell_fills: &mut u64,
    buy_volume: &mut Decimal,
    sell_volume: &mut Decimal,
    fill_rate: &mut FillRateTracker,
    alert_sink: Option<&dyn AlertSink>,
    symbol: &Symbol,
) {
    info!(
        price = %fill.price.0,
        size = %fill.size.0,
        side = ?fill.side,
        fee_asset = %fill.fee_asset.0,
        fee_amount = %fill.fee_amount,
        fee_quote = %fill.fee_quote.0,
        "fill"
    );
    tracker.apply(&fill);
    if let Some(gate) = risk_gate.as_mut() {
        gate.record_fill(fill.ts);
    }
    // Display/report fill counters track every execution, including partials.
    *fills_emitted += 1;
    fill_rate.observe(fill.ts.0);
    if fill.is_full {
        *full_fills += 1;
    } else {
        *partial_fills += 1;
    }
    match fill.side {
        tikr_core::Side::Bid => {
            *buy_fills += 1;
            *buy_volume += fill.price.0 * fill.size.0;
        }
        tikr_core::Side::Ask => {
            *sell_fills += 1;
            *sell_volume += fill.price.0 * fill.size.0;
        }
    }
    if let Some(sink) = alert_sink {
        let _ = sink
            .send(Alert::Fill {
                quote_id: fill.quote_id,
                price: fill.price,
                size: fill.size,
                side: fill.side,
                symbol: symbol.clone(),
            })
            .await;
    }
}

#[allow(clippy::too_many_arguments)]
fn finalize(
    tracker: &PositionTracker,
    last_mark: Price,
    started: Instant,
    events_processed: u64,
    fills_emitted: u64,
    risk_gate: &Option<Box<dyn RiskGate>>,
    first_event_ts: Option<Timestamp>,
    last_event_ts: Option<Timestamp>,
    skim_cfg: Option<SkimConfig>,
    skim_count: u64,
    skim_total_usdt: Decimal,
    base_stacked: Decimal,
    symbol: &Symbol,
    buy_volume: Decimal,
    sell_volume: Decimal,
    buy_fills: u64,
    sell_fills: u64,
    peak_position_usdt: Decimal,
    peak_long_usdt: Decimal,
    peak_short_usdt: Decimal,
    position_usdt_sum: Decimal,
    position_samples: u64,
    full_fills: u64,
    partial_fills: u64,
    liquidations: u64,
    peak_fills_per_min: u64,
    rejected_orders: u64,
) -> PaperReport {
    let base = tracker.report(last_mark);
    let sim_duration_secs = match (first_event_ts, last_event_ts) {
        (Some(a), Some(b)) if b.0 >= a.0 => (b.0 - a.0) / 1_000_000_000,
        _ => 0,
    };
    let final_perp_balance = match skim_cfg {
        Some(sc) => {
            sc.budget + base.realized.0 + base.funding.0 - base.fees.0 - skim_total_usdt
                + base.unrealized.0
        }
        None => Decimal::ZERO,
    };
    let final_base_value = base_stacked * last_mark.0;
    let mean_position_usdt = if position_samples > 0 {
        (position_usdt_sum / Decimal::from(position_samples)).round_dp(8)
    } else {
        Decimal::ZERO
    };
    PaperReport {
        schema_version: SCHEMA_VERSION,
        realized: base.realized,
        unrealized: base.unrealized,
        fees: base.fees,
        funding: base.funding,
        net: base.net,
        runtime_secs: started.elapsed().as_secs(),
        sim_duration_secs,
        events_processed,
        fills_emitted,
        risk_state: risk_gate.as_ref().map(|g| g.state().clone()),
        skim_count,
        skim_total_usdt: Notional(skim_total_usdt),
        base_stacked: Notional(base_stacked),
        final_perp_balance: Notional(final_perp_balance),
        final_base_value: Notional(final_base_value),
        base_asset: if skim_cfg.is_some() {
            symbol.base.0.as_ref().to_string()
        } else {
            String::new()
        },
        buy_volume_usdt: Notional(buy_volume),
        sell_volume_usdt: Notional(sell_volume),
        buy_fills,
        sell_fills,
        peak_position_usdt: Notional(peak_position_usdt),
        peak_long_usdt: Notional(peak_long_usdt),
        peak_short_usdt: Notional(peak_short_usdt),
        mean_position_usdt: Notional(mean_position_usdt),
        full_fills,
        partial_fills,
        liquidations,
        peak_fills_per_min,
        rejected_orders,
        // Placeholder: the bag round-trip projection needs the strategy's grid
        // step, which `finalize` doesn't have. The caller (which holds the
        // strategy) overwrites this via `project_net_for`. Defaults to `net`.
        projected_net: base.net,
        // SPOT fields: populated by the runner after finalize() when spot_seed is Some.
        spot_usd: Notional(Decimal::ZERO),
        spot_asset_units: Notional(Decimal::ZERO),
        spot_value_at_market: Notional(Decimal::ZERO),
        spot_harvest_at_start: Notional(Decimal::ZERO),
    }
}

fn empty_snapshot(symbol: &Symbol) -> Snapshot {
    Snapshot {
        symbol: symbol.clone(),
        bids: Vec::new(),
        asks: Vec::new(),
        ts: Timestamp(0),
    }
}

/// Publish a fresh [`LiveSnapshot`] into `tap` if present.
///
/// Called on every fill and at every regular snapshot tick so dashboards
/// see position + open-order + last-fill state with sub-second latency.
#[allow(clippy::too_many_arguments)]
/// Collect the strategy's live introspection metrics as owned strings for the
/// `LiveSnapshot` (TUI bot-detail panel).
fn live_metrics<S: Strategy>(s: &S) -> Vec<(String, String)> {
    s.status_metrics()
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn publish_live(
    tap: &Option<std::sync::Arc<std::sync::RwLock<Option<LiveSnapshot>>>>,
    tracker: &PositionTracker,
    fill_sim: &FillSim,
    symbol: &Symbol,
    last_mid: Price,
    last_book: &Snapshot,
    buy_fills: u64,
    sell_fills: u64,
    buy_volume: Decimal,
    sell_volume: Decimal,
    last_fill: &Option<Fill>,
    peak_long_usdt: Decimal,
    peak_short_usdt: Decimal,
    // Lazy: strategy metrics format several Strings per call, and this runs
    // on EVERY market event — in backtests the tap is always None, so the
    // work must not happen before the guard below.
    metrics: impl FnOnce() -> Vec<(String, String)>,
    bagger_flattens: u64,
    bagger_target: &Option<String>,
) {
    let Some(tap) = tap.as_ref() else {
        return;
    };
    let metrics = metrics();
    let bagger_target = bagger_target.clone();
    let pos = tracker.snapshot();
    let quotes = fill_sim.live_quotes_for(symbol);
    let mut open_buys: u32 = 0;
    let mut open_sells: u32 = 0;
    // Best resting orders = nearest the touch: highest BUY price, lowest SELL
    // price. Track the best price per side and sum the size resting at it.
    let mut best_buy_price = Decimal::ZERO;
    let mut best_buy_size = Decimal::ZERO;
    let mut best_sell_price = Decimal::ZERO;
    let mut best_sell_size = Decimal::ZERO;
    for (_, q) in &quotes {
        let (price, size) = (q.price.0, q.size.0);
        match q.side {
            tikr_core::Side::Bid => {
                open_buys = open_buys.saturating_add(1);
                if best_buy_price.is_zero() || price > best_buy_price {
                    best_buy_price = price;
                    best_buy_size = size;
                } else if price == best_buy_price {
                    best_buy_size += size;
                }
            }
            tikr_core::Side::Ask => {
                open_sells = open_sells.saturating_add(1);
                if best_sell_price.is_zero() || price < best_sell_price {
                    best_sell_price = price;
                    best_sell_size = size;
                } else if price == best_sell_price {
                    best_sell_size += size;
                }
            }
        }
    }
    let last_bid = last_book
        .bids
        .first()
        .map(|l| l.price.0)
        .unwrap_or_default();
    let last_ask = last_book
        .asks
        .first()
        .map(|l| l.price.0)
        .unwrap_or_default();
    let snap = LiveSnapshot {
        position_size: pos.size.0,
        avg_entry: pos.avg_entry.0,
        last_mid: last_mid.0,
        last_bid,
        last_ask,
        buy_fills,
        sell_fills,
        buy_volume,
        sell_volume,
        open_quotes: open_buys.saturating_add(open_sells),
        open_buys,
        open_sells,
        best_buy_price,
        best_buy_size,
        best_sell_price,
        best_sell_size,
        last_fill_ts: last_fill.as_ref().map(|f| f.ts.0),
        last_fill_side: last_fill.as_ref().map(|f| f.side),
        last_fill_price: last_fill.as_ref().map(|f| f.price.0).unwrap_or_default(),
        last_fill_size: last_fill.as_ref().map(|f| f.size.0).unwrap_or_default(),
        inventory_usdt: pos.size.0 * last_mid.0,
        peak_long_usdt,
        peak_short_usdt,
        metrics,
        bagger_flattens,
        bagger_target,
    };
    // Non-blocking: dashboard reader can be holding the read lock
    // during a draw; the next fill / snapshot tick will refresh.
    if let Ok(mut guard) = tap.try_write() {
        *guard = Some(snap);
    }
}

fn event_ts(event: &MarketEvent) -> Timestamp {
    match event {
        MarketEvent::BookUpdate { snapshot } => snapshot.ts,
        MarketEvent::Trade { ts, .. } => *ts,
        MarketEvent::Fill(f) => f.ts,
        MarketEvent::Heartbeat { ts } => *ts,
    }
}

fn make_run_id(symbol: &Symbol) -> String {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let uuid_short = Uuid::new_v4().simple().to_string();
    let uuid_short = &uuid_short[..8];
    let base = symbol.base.0.to_string();
    format!("{base}_{now_secs}_{uuid_short}")
}

// --- mock Venue + tests below ---

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::dispatch::{
        MAX_FAILS_PER_SIDE,
        SIDE_FAILS_RESET_AFTER,
        record_side_failure,
    };
    use std::collections::HashMap;

    #[test]
    fn trade_dedup_applies_each_id_once() {
        let mut d = TradeDedup::default();
        // First sight of a trade id is "new"; a repeat is a duplicate.
        assert!(d.insert(100, 1_000), "first insert is new");
        assert!(!d.insert(100, 1_000), "repeat is a duplicate");
        assert!(d.insert(101, 1_010), "different id is new");
        // Models the WS-then-REST race: REST re-offers 100 → must be skipped.
        assert!(!d.insert(100, 1_000));
    }

    #[test]
    fn trade_dedup_prune_bounds_memory_and_forgets_old() {
        let mut d = TradeDedup::default();
        d.insert(1, 1_000);
        d.insert(2, 2_000);
        d.insert(3, 3_000);
        // Prune everything observed strictly before ts=3000.
        d.prune(3_000);
        assert_eq!(d.order.len(), 1, "only the ts=3000 entry survives");
        assert!(d.seen.contains(&3));
        assert!(!d.seen.contains(&1));
        assert!(!d.seen.contains(&2));
        // A pruned id is treated as new again (acceptable: it's far outside the
        // reconciliation look-back window, so it can never be re-offered).
        assert!(d.insert(1, 4_000));
    }

    use crate::multi::{
        MultiSymbolRun,
        run_multi,
    };
    use crate::unknown::tests::unanswered;
    use async_trait::async_trait;
    use futures::stream::{
        self,
        BoxStream,
    };
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{
        Arc,
        Mutex,
    };
    use tempfile::TempDir;
    use tikr_backtest::fill_sim::{
        FillSim,
        FillSimConfig,
        VenueFees,
    };
    use tikr_core::{
        Asset,
        Level,
        MarketKind,
        Notional,
        Size,
        VenueId,
    };
    use tikr_strategy::{
        LayeredGrid,
        LayeredGridConfig,
        Strategy,
    };
    use tikr_venue::{
        ClientId,
        OpenOrder,
        OrderState,
        QuoteId,
        QuoteIntent,
        Venue,
        VenueError,
    };
    use tokio::sync::watch;

    fn cap_test_symbol() -> Symbol {
        Symbol {
            base: Asset::new("SOL"),
            quote: Asset::new("USDT"),
            venue: VenueId::new("test"),
            kind: MarketKind::Perp,
        }
    }

    fn cap_quote(side: Side, notional: i64) -> tikr_strategy::Action {
        // price 100 × size = notional → size = notional / 100.
        tikr_strategy::Action::Quote(QuoteIntent {
            symbol: cap_test_symbol(),
            side,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::from(notional) / Decimal::from(100)),
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        })
    }

    fn count_quotes(actions: &[tikr_strategy::Action]) -> usize {
        actions
            .iter()
            .filter(|a| matches!(a, tikr_strategy::Action::Quote(_)))
            .count()
    }

    #[test]
    fn bot_inventory_cap_bounds_worst_case_batch() {
        // Flat, no resting, cap 600: ten $100 bids → only 6 survive
        // (6×100 = 600; the 7th would push worst-case to 700 > 600).
        let actions: Vec<_> = (0..10).map(|_| cap_quote(Side::Bid, 100)).collect();
        let out = apply_bot_inventory_cap(
            actions,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::from(600),
            false,
        );
        assert_eq!(count_quotes(&out), 6);
    }

    #[test]
    fn bot_inventory_cap_counts_resting_and_position() {
        // Already long $400 with $150 resting bids: only $50 of new bid
        // headroom remains (400 + 150 + 50 = 600), so one $100 bid is blocked
        // but a $100 ASK (reducing) always passes.
        let actions = vec![cap_quote(Side::Bid, 100), cap_quote(Side::Ask, 100)];
        let out = apply_bot_inventory_cap(
            actions,
            Decimal::from(400),
            Decimal::from(150),
            Decimal::ZERO,
            Decimal::from(600),
            false,
        );
        assert_eq!(count_quotes(&out), 1);
        assert!(matches!(
            out[0],
            tikr_strategy::Action::Quote(ref q) if q.side == Side::Ask
        ));
    }

    #[test]
    fn bot_inventory_cap_disabled_when_zero() {
        let actions: Vec<_> = (0..10).map(|_| cap_quote(Side::Bid, 100)).collect();
        let out = apply_bot_inventory_cap(
            actions,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ZERO,
            false,
        );
        assert_eq!(count_quotes(&out), 10);
    }

    fn quote_size(action: &tikr_strategy::Action) -> Decimal {
        match action {
            tikr_strategy::Action::Quote(q) => q.size.0,
            _ => Decimal::ZERO,
        }
    }

    // Quote with an explicit scale-3 lot size (1.000), so the boost's
    // round-to-original-scale leaves it on a 0.001 grid (realistic lot step).
    fn boost_quote(side: Side) -> tikr_strategy::Action {
        tikr_strategy::Action::Quote(QuoteIntent {
            symbol: cap_test_symbol(),
            side,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::new(1000, 3)), // 1.000
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        })
    }

    #[test]
    fn inventory_boost_scales_reducing_side_only() {
        // Short -$300 against a $600 cap → ratio 0.5, linear, 100% max boost
        // → reducing side (Bid) ×1.5; growing side (Ask) untouched.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: false,
            profit_full_bps: Decimal::ZERO,
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let actions = vec![boost_quote(Side::Bid), boost_quote(Side::Ask)];
        let out = apply_inventory_size_boost(
            actions,
            Decimal::from(-300),
            Decimal::from(600),
            Decimal::ZERO,
            boost,
        );
        assert_eq!(quote_size(&out[0]), Decimal::new(1500, 3)); // 1.000 × 1.5
        assert_eq!(quote_size(&out[1]), Decimal::new(1000, 3)); // ask unchanged
    }

    #[test]
    fn avg_chase_boost_scales_adding_side() {
        // chase=true inverts the side. Long at full cap → boost the ADDING side
        // (Bid buys) ×1.5, reducing side (Ask) untouched — averages entry down.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(50),
            curve_exponent: Decimal::ONE,
            chase: true,
            profit_gated: false,
            profit_full_bps: Decimal::ZERO,
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let actions = vec![boost_quote(Side::Bid), boost_quote(Side::Ask)];
        let out = apply_inventory_size_boost(
            actions,
            Decimal::from(600),
            Decimal::from(600),
            Decimal::ZERO,
            boost,
        );
        assert_eq!(quote_size(&out[0]), Decimal::new(1500, 3)); // bid (add) ×1.5
        assert_eq!(quote_size(&out[1]), Decimal::new(1000, 3)); // ask unchanged
        // Short → chase boosts the Ask (adding side for a short).
        let actions = vec![boost_quote(Side::Bid), boost_quote(Side::Ask)];
        let out = apply_inventory_size_boost(
            actions,
            Decimal::from(-600),
            Decimal::from(600),
            Decimal::ZERO,
            boost,
        );
        assert_eq!(quote_size(&out[0]), Decimal::new(1000, 3)); // bid unchanged
        assert_eq!(quote_size(&out[1]), Decimal::new(1500, 3)); // ask (add) ×1.5
    }

    #[test]
    fn inventory_boost_long_scales_sells() {
        // Long at full cap → ratio 1.0, 50% boost → Ask ×1.5, Bid untouched.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(50),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: false,
            profit_full_bps: Decimal::ZERO,
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let actions = vec![boost_quote(Side::Bid), boost_quote(Side::Ask)];
        let out = apply_inventory_size_boost(
            actions,
            Decimal::from(600),
            Decimal::from(600),
            Decimal::ZERO,
            boost,
        );
        assert_eq!(quote_size(&out[0]), Decimal::new(1000, 3)); // bid unchanged
        assert_eq!(quote_size(&out[1]), Decimal::new(1500, 3)); // 1.000 × 1.5
    }

    #[test]
    fn inventory_boost_curve_exponent_dampens_midrange() {
        // Ratio 0.5, exponent 2 → curve = 0.25, 100% max → ×1.25 (vs ×1.5
        // linear). Verifies the curve concentrates boost near the cap.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::from(2),
            chase: false,
            profit_gated: false,
            profit_full_bps: Decimal::ZERO,
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let actions = vec![boost_quote(Side::Bid)];
        let out = apply_inventory_size_boost(
            actions,
            Decimal::from(-300),
            Decimal::from(600),
            Decimal::ZERO,
            boost,
        );
        assert_eq!(quote_size(&out[0]), Decimal::new(1250, 3)); // 1.000 × 1.25
    }

    #[test]
    fn inventory_boost_flat_and_disabled_are_noops() {
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: false,
            profit_full_bps: Decimal::ZERO,
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        // Flat position: nothing to reduce.
        let flat = apply_inventory_size_boost(
            vec![boost_quote(Side::Bid)],
            Decimal::ZERO,
            Decimal::from(600),
            Decimal::ZERO,
            boost,
        );
        assert_eq!(quote_size(&flat[0]), Decimal::new(1000, 3));
        // Zero max_boost_pct disables.
        let off = apply_inventory_size_boost(
            vec![boost_quote(Side::Bid)],
            Decimal::from(-600),
            Decimal::from(600),
            Decimal::ZERO,
            InventoryBoostConfig {
                max_boost_pct: Decimal::ZERO,
                curve_exponent: Decimal::ONE,
                chase: false,
                profit_gated: false,
                profit_full_bps: Decimal::ZERO,
                add_boost_pct: Decimal::ZERO,
                add_full_bps: Decimal::ZERO,
            },
        );
        assert_eq!(quote_size(&off[0]), Decimal::new(1000, 3));
    }

    // Quote on `side` at an explicit price (scale-3 lot), for profit-gated tests.
    fn boost_quote_at(side: Side, price: Decimal) -> tikr_strategy::Action {
        tikr_strategy::Action::Quote(QuoteIntent {
            symbol: cap_test_symbol(),
            side,
            price: Price(price),
            size: Size(Decimal::new(1000, 3)), // 1.000
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        })
    }

    #[test]
    fn profit_gated_boosts_only_sells_above_avg() {
        // Long bag, avg 100. Profit-gated, 100% max boost, saturates at 50 bps
        // past avg. cap = 0 (off) → legacy curve would no-op; profit gate drives it.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: true,
            profit_full_bps: Decimal::from(50),
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let avg = Decimal::from(100);
        // Ask at 100.50 = +50 bps past avg → ratio 1.0 → ×2.0.
        // Ask at 100.25 = +25 bps → ratio 0.5 → ×1.5.
        // Ask at 99.90  = −10 bps (below avg, locks a loss) → untouched.
        // Bid (growing side) → untouched.
        let actions = vec![
            boost_quote_at(Side::Ask, Decimal::new(10050, 2)),
            boost_quote_at(Side::Ask, Decimal::new(10025, 2)),
            boost_quote_at(Side::Ask, Decimal::new(9990, 2)),
            boost_quote_at(Side::Bid, Decimal::new(9990, 2)),
        ];
        let out =
            apply_inventory_size_boost(actions, Decimal::from(600), Decimal::ZERO, avg, boost);
        assert_eq!(quote_size(&out[0]), Decimal::new(2000, 3)); // +50bps → ×2.0
        assert_eq!(quote_size(&out[1]), Decimal::new(1500, 3)); // +25bps → ×1.5
        assert_eq!(quote_size(&out[2]), Decimal::new(1000, 3)); // below avg → untouched
        assert_eq!(quote_size(&out[3]), Decimal::new(1000, 3)); // growing side → untouched
    }

    #[test]
    fn profit_gated_short_boosts_only_buys_below_avg() {
        // Short bag, avg 100. Reducing side = Bid (buys). Buys below avg bank a
        // gain; a buy above avg would lock a loss and must be left alone.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: true,
            profit_full_bps: Decimal::from(50),
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let avg = Decimal::from(100);
        let actions = vec![
            boost_quote_at(Side::Bid, Decimal::new(9950, 2)), // −50bps → ×2.0
            boost_quote_at(Side::Bid, Decimal::new(10010, 2)), // above avg → untouched
            boost_quote_at(Side::Ask, Decimal::new(10050, 2)), // growing side → untouched
        ];
        let out =
            apply_inventory_size_boost(actions, Decimal::from(-600), Decimal::ZERO, avg, boost);
        assert_eq!(quote_size(&out[0]), Decimal::new(2000, 3));
        assert_eq!(quote_size(&out[1]), Decimal::new(1000, 3));
        assert_eq!(quote_size(&out[2]), Decimal::new(1000, 3));
    }

    #[test]
    fn profit_gated_adding_boost_enlarges_below_avg_buys() {
        // Long bag, avg 100. Reduce boost 100%@50bps (asks above avg) PLUS an
        // adding boost 50%@50bps (bids below avg). cap = 0 (off).
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: true,
            profit_full_bps: Decimal::from(50),
            add_boost_pct: Decimal::from(50),
            add_full_bps: Decimal::from(50),
        };
        let avg = Decimal::from(100);
        let actions = vec![
            boost_quote_at(Side::Ask, Decimal::new(10050, 2)), // +50bps → reduce ×2.0
            boost_quote_at(Side::Bid, Decimal::new(9950, 2)),  // −50bps → add ×1.5
            boost_quote_at(Side::Bid, Decimal::new(9975, 2)),  // −25bps → add ×1.25
            boost_quote_at(Side::Bid, Decimal::new(10010, 2)), // above avg → untouched
        ];
        let out =
            apply_inventory_size_boost(actions, Decimal::from(600), Decimal::ZERO, avg, boost);
        assert_eq!(quote_size(&out[0]), Decimal::new(2000, 3)); // ask +50bps ×2.0
        assert_eq!(quote_size(&out[1]), Decimal::new(1500, 3)); // bid −50bps ×1.5
        assert_eq!(quote_size(&out[2]), Decimal::new(1250, 3)); // bid −25bps ×1.25
        assert_eq!(quote_size(&out[3]), Decimal::new(1000, 3)); // bid above avg → untouched
    }

    #[test]
    fn adding_boost_off_by_default_leaves_buys_alone() {
        // add_boost_pct = 0 → reducing-only, identical to the original behavior.
        let boost = InventoryBoostConfig {
            max_boost_pct: Decimal::from(100),
            curve_exponent: Decimal::ONE,
            chase: false,
            profit_gated: true,
            profit_full_bps: Decimal::from(50),
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        };
        let avg = Decimal::from(100);
        let actions = vec![boost_quote_at(Side::Bid, Decimal::new(9950, 2))];
        let out =
            apply_inventory_size_boost(actions, Decimal::from(600), Decimal::ZERO, avg, boost);
        assert_eq!(quote_size(&out[0]), Decimal::new(1000, 3)); // untouched
    }

    /// A write or an order lookup the runner asked of the venue, logged whether
    /// or not it failed.
    #[derive(Debug, Clone)]
    pub(crate) enum Call {
        Quote(QuoteIntent),
        Requote(QuoteId),
        Cancel(QuoteId),
        CancelAll,
        ReduceOnlyLimit,
        MarketClose(Side, Decimal),
        Lookup(ClientId),
    }

    /// The venue methods a test can script to fail.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(crate) enum Op {
        Quote,
        Requote,
        Cancel,
        CancelAll,
        MarketClose,
        Position,
        OpenOrders,
        /// Fails the first `OpenOrders` after a cancel.
        ListAfterCancel,
        Status,
        ReduceOnlyLimit,
    }

    pub(crate) type Amends = Arc<Mutex<Vec<(Decimal, Option<Decimal>)>>>;

    pub(crate) struct MockVenue {
        events: Mutex<Option<Vec<MarketEvent>>>,
        infinite: bool,
        // Recording of write-side venue calls (for live-mode tests).
        // Arc<Mutex<_>> so tests can keep a clone after the runner moves
        // the venue. When `live_mode` is off, these stay empty because
        // the runner never invokes the write methods.
        quote_calls: Arc<Mutex<Vec<QuoteIntent>>>,
        cancel_all_calls: Arc<Mutex<u32>>,
        /// Every write, in the order it arrived.
        pub(crate) log: Arc<Mutex<Vec<Call>>>,
        /// Each replace: the size to rest, and what it was told had filled.
        pub(crate) amends: Amends,
        /// Errors the next calls of a method answer with, oldest first.
        pub(crate) errors: Arc<Mutex<HashMap<Op, VecDeque<VenueError>>>>,
        /// The event stream stays open after its last event.
        quiet: bool,
        /// The wait before each event of a quiet venue.
        pub(crate) gap: Duration,
        /// Signed position size `position` answers with.
        pub(crate) position: Arc<Mutex<Decimal>>,
        /// What `open_orders` answers with; cancels remove from it.
        pub(crate) resting: Arc<Mutex<Vec<OpenOrder>>>,
        /// What `order_status` answers with.
        pub(crate) status: Arc<Mutex<OrderState>>,
        /// How often `fills_since` was asked: once per reconciliation.
        pub(crate) reconciles: Arc<Mutex<u32>>,
        /// What `fills_since` answers with.
        pub(crate) trades: Arc<Mutex<Vec<Fill>>>,
        /// Each `reduce_only_limit`: the id answered with, and the size.
        pub(crate) limits: Arc<Mutex<Vec<(QuoteId, Decimal)>>>,
        /// The id each accepted `market_close` answered with.
        pub(crate) closes: Arc<Mutex<Vec<QuoteId>>>,
        /// Each accepted `quote`: the id answered with, and the side.
        pub(crate) placed: Arc<Mutex<Vec<(QuoteId, Side)>>>,
        /// Any `quote` past this many never answers.
        pub(crate) quotes_answered: usize,
        /// How many of the next cancels never answer.
        pub(crate) silent_cancels: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl MockVenue {
        pub(crate) fn finite(events: Vec<MarketEvent>) -> Self {
            Self {
                events: Mutex::new(Some(events)),
                infinite: false,
                quote_calls: Arc::new(Mutex::new(Vec::new())),
                cancel_all_calls: Arc::new(Mutex::new(0)),
                log: Arc::new(Mutex::new(Vec::new())),
                amends: Amends::default(),
                errors: Arc::new(Mutex::new(HashMap::new())),
                quiet: false,
                gap: Duration::ZERO,
                position: Arc::new(Mutex::new(Decimal::ZERO)),
                resting: Arc::new(Mutex::new(Vec::new())),
                status: Arc::new(Mutex::new(OrderState::Absent)),
                reconciles: Arc::new(Mutex::new(0)),
                trades: Arc::default(),
                limits: Arc::default(),
                closes: Arc::default(),
                placed: Arc::default(),
                quotes_answered: usize::MAX,
                silent_cancels: Arc::default(),
            }
        }
        fn infinite_heartbeats() -> Self {
            Self {
                infinite: true,
                ..Self::finite(Vec::new())
            }
        }
        /// Make the next unscripted call of `op` fail with `error`.
        pub(crate) fn fail(&self, op: Op, error: VenueError) {
            self.errors
                .lock()
                .unwrap()
                .entry(op)
                .or_default()
                .push_back(error);
        }
        fn scripted(&self, op: Op) -> Result<(), VenueError> {
            match self
                .errors
                .lock()
                .unwrap()
                .get_mut(&op)
                .and_then(VecDeque::pop_front)
            {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
        fn record(&self, call: Call) {
            self.log.lock().unwrap().push(call);
        }
    }

    #[async_trait]
    impl Venue for MockVenue {
        fn id(&self) -> &str {
            "mock"
        }
        async fn snapshot(&self, _symbol: &Symbol) -> Result<Snapshot, VenueError> {
            unimplemented!()
        }
        async fn subscribe(
            &self,
            _symbol: &Symbol,
        ) -> Result<BoxStream<'_, MarketEvent>, VenueError> {
            if self.infinite {
                // Yield between items so the select! loop can poll the
                // shutdown branch; a purely-synchronous `repeat_with` would
                // hog the executor and the shutdown task would never run.
                let s = stream::unfold((), |()| async {
                    tokio::task::yield_now().await;
                    Some((MarketEvent::Heartbeat { ts: Timestamp(0) }, ()))
                });
                Ok(Box::pin(s))
            } else {
                let events = self.events.lock().unwrap().take().unwrap_or_default();
                if !self.gap.is_zero() {
                    let gap = self.gap;
                    let spaced = stream::iter(events).then(move |event| async move {
                        tokio::time::sleep(gap).await;
                        event
                    });
                    Ok(Box::pin(spaced.chain(stream::pending())))
                } else if self.quiet {
                    Ok(Box::pin(stream::iter(events).chain(stream::pending())))
                } else {
                    Ok(Box::pin(stream::iter(events)))
                }
            }
        }
        async fn quote(&self, intent: QuoteIntent) -> Result<QuoteId, VenueError> {
            let side = intent.side;
            self.quote_calls.lock().unwrap().push(intent.clone());
            self.record(Call::Quote(intent));
            let sent = self.quote_calls.lock().unwrap().len();
            if sent > self.quotes_answered {
                std::future::pending::<()>().await;
            }
            self.scripted(Op::Quote)?;
            let id = QuoteId::new();
            self.placed.lock().unwrap().push((id, side));
            Ok(id)
        }
        async fn requote(
            &self,
            id: QuoteId,
            intent: QuoteIntent,
            filled: Option<Size>,
        ) -> Result<(), VenueError> {
            self.amends
                .lock()
                .unwrap()
                .push((intent.size.0, filled.map(|f| f.0)));
            self.record(Call::Requote(id));
            self.scripted(Op::Requote)
        }
        async fn cancel(&self, id: QuoteId) -> Result<(), VenueError> {
            self.record(Call::Cancel(id));
            let order = std::sync::atomic::Ordering::Relaxed;
            let silent = |left: usize| left.checked_sub(1);
            if self.silent_cancels.try_update(order, order, silent).is_ok() {
                std::future::pending::<()>().await;
            }
            self.scripted(Op::Cancel)?;
            self.resting.lock().unwrap().retain(|order| order.id != id);
            if let Err(error) = self.scripted(Op::ListAfterCancel) {
                self.fail(Op::OpenOrders, error);
            }
            Ok(())
        }
        async fn cancel_all(&self, _symbol: &Symbol) -> Result<(), VenueError> {
            *self.cancel_all_calls.lock().unwrap() += 1;
            self.record(Call::CancelAll);
            self.scripted(Op::CancelAll)?;
            self.resting.lock().unwrap().clear();
            Ok(())
        }
        async fn position(&self, symbol: &Symbol) -> Result<Position, VenueError> {
            self.scripted(Op::Position)?;
            Ok(Position {
                symbol: symbol.clone(),
                size: SignedSize(*self.position.lock().unwrap()),
                avg_entry: Price(Decimal::from(100)),
                realized_pnl: Notional(Decimal::ZERO),
            })
        }
        async fn open_orders(&self, _symbol: &Symbol) -> Result<Vec<OpenOrder>, VenueError> {
            self.scripted(Op::OpenOrders)?;
            Ok(self.resting.lock().unwrap().clone())
        }
        async fn reduce_only_limit(
            &self,
            symbol: &Symbol,
            side: Side,
            price: Price,
            size: Size,
        ) -> Result<QuoteId, VenueError> {
            self.record(Call::ReduceOnlyLimit);
            let id = QuoteId::new();
            self.limits.lock().unwrap().push((id, size.0));
            self.scripted(Op::ReduceOnlyLimit)?;
            self.resting.lock().unwrap().push(OpenOrder {
                id,
                symbol: symbol.clone(),
                side,
                price,
                size,
            });
            Ok(id)
        }
        async fn market_close(
            &self,
            _: &Symbol,
            side: Side,
            qty: Size,
        ) -> Result<QuoteId, VenueError> {
            self.record(Call::MarketClose(side, qty.0));
            self.scripted(Op::MarketClose)?;
            let id = QuoteId::new();
            self.closes.lock().unwrap().push(id);
            Ok(id)
        }
        async fn order_status(
            &self,
            _: &Symbol,
            client_id: ClientId,
        ) -> Result<OrderState, VenueError> {
            self.record(Call::Lookup(client_id));
            self.scripted(Op::Status)?;
            Ok(*self.status.lock().unwrap())
        }
        async fn fills_since(&self, _: &Symbol, _: u64) -> Result<Vec<Fill>, VenueError> {
            *self.reconciles.lock().unwrap() += 1;
            Ok(self.trades.lock().unwrap().clone())
        }
    }

    #[tokio::test]
    async fn the_mock_venue_logs_writes_in_order_and_fails_as_scripted() {
        let venue = MockVenue::finite(Vec::new());
        let symbol = make_symbol();
        let id = QuoteId::new();
        *venue.position.lock().unwrap() = Decimal::ONE;
        venue.resting.lock().unwrap().push(OpenOrder {
            id,
            symbol: symbol.clone(),
            side: Side::Ask,
            price: Price(Decimal::from(101)),
            size: Size(Decimal::ONE),
        });
        venue.fail(Op::Cancel, VenueError::UnknownQuote);
        for op in [Op::Requote, Op::MarketClose, Op::Position, Op::OpenOrders] {
            venue.fail(op, VenueError::UnknownQuote);
        }
        let intent = QuoteIntent {
            symbol: symbol.clone(),
            side: Side::Ask,
            price: Price(Decimal::from(101)),
            size: Size(Decimal::ONE),
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        };

        assert!(venue.cancel(id).await.is_err());
        assert!(venue.requote(id, intent.clone(), None).await.is_err());
        assert!(
            venue
                .market_close(&symbol, Side::Ask, Size(Decimal::ONE))
                .await
                .is_err()
        );
        assert!(venue.position(&symbol).await.is_err());
        assert!(venue.open_orders(&symbol).await.is_err());
        assert_eq!(venue.position(&symbol).await.unwrap().size.0, Decimal::ONE);
        assert_eq!(venue.open_orders(&symbol).await.unwrap().len(), 1);
        venue.cancel(id).await.unwrap();
        assert!(venue.open_orders(&symbol).await.unwrap().is_empty());
        venue.quote(intent).await.unwrap();
        venue.cancel_all(&symbol).await.unwrap();
        venue
            .reduce_only_limit(
                &symbol,
                Side::Ask,
                Price(Decimal::from(101)),
                Size(Decimal::ONE),
            )
            .await
            .unwrap();

        let log = venue.log.lock().unwrap();
        assert!(
            matches!(
                log.as_slice(),
                [
                    Call::Cancel(a),
                    Call::Requote(b),
                    Call::MarketClose(Side::Ask, qty),
                    Call::Cancel(c),
                    Call::Quote(quote),
                    Call::CancelAll,
                    Call::ReduceOnlyLimit,
                ] if *a == id && *b == id && *c == id && *qty == Decimal::ONE
                    && quote.side == Side::Ask
            ),
            "{log:?}"
        );
    }

    pub(crate) fn make_symbol() -> Symbol {
        Symbol {
            base: Asset::new("BTC"),
            quote: Asset::new("USDC"),
            venue: VenueId::new("mock"),
            kind: MarketKind::Perp,
        }
    }

    fn layered_grid() -> LayeredGrid {
        LayeredGrid::new(LayeredGridConfig {
            notional_per_order: Decimal::from(25),
            levels_per_side: 1,
            inner_bps: 20,
            max_position_usdt: Decimal::ZERO,
            take_profit_bps: 0,
            stop_loss_bps: 0,
        })
    }

    pub(crate) fn fill_sim() -> FillSim {
        FillSim::new(FillSimConfig {
            submit_latency_ms: 0,
            cancel_latency_ms: 0,
            fees: VenueFees {
                maker_bps: 0,
                taker_bps: 0,
            },
            max_position_notional_usdt: None,
            leverage: rust_decimal::Decimal::ZERO,
            max_position_frac: rust_decimal::Decimal::ZERO,
            silent_cancel_rate_per_min: 0.0,
            rng_seed: 0,
            latency_jitter_ms: 0,
            max_open_orders: None,
            queue_cancel_decay_per_sec: 0.0,
            spot: false,
        })
    }

    pub(crate) fn test_config(state_dir: PathBuf) -> RunnerConfig {
        RunnerConfig {
            state_dir,
            snapshot_every_n_events: 100,
            skim: None,
            funding: None,
            snapshot_tap: None,
            live_tap: None,
            notional_rx: None,
            max_position_rx: None,
            wallet_rx: None,
            take_profit_pct: Decimal::ZERO,
            liq_window_secs: 0,
            seed_position: None,
            equity_csv_path: None,
            initial_balance: Decimal::ZERO,
            order_balance_pct: Decimal::ZERO,
            max_position_pct: Decimal::ZERO,
            min_notional: Decimal::ZERO,
            min_qty: Decimal::ZERO,
            max_expected_open_orders: 2,
            liquidation: None,
            mark_series: None,
            retrace_boundary_ts: None,
            inventory_boost: None,
            bagger: crate::bagger::BaggerConfig::default(),
            spot_seed: None,
            own_orders: Default::default(),
        }
    }

    #[tokio::test]
    async fn liquidation_force_closes_seeded_long() {
        let temp = TempDir::new().unwrap();
        let symbol = make_symbol();
        // Seed a long, size 1 @ entry 100. Cross-margin liq price (mmr=0) is
        // `entry − wallet/size = 100 − 10/1 = 90`, where wallet = the account's
        // initial balance (10) set below. Leverage no longer enters the trigger
        // (it only caps buying power); the wallet backs the bag.
        let seed = Position {
            symbol: symbol.clone(),
            size: tikr_core::SignedSize(Decimal::from(1)),
            avg_entry: Price(Decimal::from(100)),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let mut config = test_config(temp.path().into());
        config.seed_position = Some(seed);
        // Cross-margin liquidation is wallet-backed: wallet 10 → long liq price
        // = entry − wallet/size = 100 − 10 = 90.
        config.initial_balance = Decimal::from(10);
        config.liquidation = Some(LiquidationConfig {
            leverage: Decimal::from(10),
            maint_margin_rate: Decimal::ZERO,
            close_fee_bps: 0,
        });
        // Book mid = (88 + 90) / 2 = 89 < liq 90 → liquidation fires.
        let book = MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol.clone(),
                bids: vec![Level {
                    price: Price(Decimal::from(88)),
                    size: Size(Decimal::from(10)),
                }],
                asks: vec![Level {
                    price: Price(Decimal::from(90)),
                    size: Size(Decimal::from(10)),
                }],
                ts: Timestamp(1_000),
            },
        };
        let venue = MockVenue::finite(vec![book]);
        let (_tx, rx) = watch::channel(false);
        let report = run_with_resume(
            venue,
            layered_grid(),
            fill_sim(),
            symbol,
            rx,
            config,
            None,
            None,
            None,
            None, // paper mode
            None,
        )
        .await;
        assert_eq!(report.liquidations, 1, "seeded long must be liquidated");
        // Closed 1 @ liq 90 from entry 100 → realized −10.
        assert_eq!(report.realized.0, Decimal::from(-10));
    }

    #[tokio::test]
    async fn no_liquidation_when_mark_holds_above_liq() {
        let temp = TempDir::new().unwrap();
        let symbol = make_symbol();
        let seed = Position {
            symbol: symbol.clone(),
            size: tikr_core::SignedSize(Decimal::from(1)),
            avg_entry: Price(Decimal::from(100)),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let mut config = test_config(temp.path().into());
        config.seed_position = Some(seed);
        // Cross-margin liquidation is wallet-backed: wallet 10 → long liq price
        // = entry − wallet/size = 100 − 10 = 90.
        config.initial_balance = Decimal::from(10);
        config.liquidation = Some(LiquidationConfig {
            leverage: Decimal::from(10),
            maint_margin_rate: Decimal::ZERO,
            close_fee_bps: 0,
        });
        // Mid = 95.5 > liq 90 → no liquidation.
        let book = MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol.clone(),
                bids: vec![Level {
                    price: Price(Decimal::from(95)),
                    size: Size(Decimal::from(10)),
                }],
                asks: vec![Level {
                    price: Price(Decimal::from(96)),
                    size: Size(Decimal::from(10)),
                }],
                ts: Timestamp(1_000),
            },
        };
        let venue = MockVenue::finite(vec![book]);
        let (_tx, rx) = watch::channel(false);
        let report = run_with_resume(
            venue,
            layered_grid(),
            fill_sim(),
            symbol,
            rx,
            config,
            None,
            None,
            None,
            None,
            None,
        )
        .await;
        assert_eq!(report.liquidations, 0, "mark above liq must not liquidate");
    }

    #[tokio::test]
    async fn mark_series_drives_liquidation_over_mid() {
        let temp = TempDir::new().unwrap();
        let symbol = make_symbol();
        let seed = Position {
            symbol: symbol.clone(),
            size: tikr_core::SignedSize(Decimal::from(1)),
            avg_entry: Price(Decimal::from(100)),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let mut config = test_config(temp.path().into());
        config.seed_position = Some(seed);
        // Cross-margin liquidation is wallet-backed: wallet 10 → long liq price
        // = entry − wallet/size = 100 − 10 = 90.
        config.initial_balance = Decimal::from(10);
        config.liquidation = Some(LiquidationConfig {
            leverage: Decimal::from(10),
            maint_margin_rate: Decimal::ZERO,
            close_fee_bps: 0,
        });
        // Recorded mark dips to 89 (below liq 90) at t=500, while the book
        // mid stays at 95 — proving the trigger marks against the mark
        // series, not the order-book mid (which would NOT liquidate).
        config.mark_series = Some(tikr_backtest::mark::MarkSeries::from_points(vec![(
            500,
            Price(Decimal::from(89)),
        )]));
        let book = MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol.clone(),
                bids: vec![Level {
                    price: Price(Decimal::from(94)),
                    size: Size(Decimal::from(10)),
                }],
                asks: vec![Level {
                    price: Price(Decimal::from(96)),
                    size: Size(Decimal::from(10)),
                }],
                ts: Timestamp(1_000),
            },
        };
        let venue = MockVenue::finite(vec![book]);
        let (_tx, rx) = watch::channel(false);
        let report = run_with_resume(
            venue,
            layered_grid(),
            fill_sim(),
            symbol,
            rx,
            config,
            None,
            None,
            None,
            None,
            None,
        )
        .await;
        // Mid (95) alone could never breach liq 90 — so a liquidation here
        // proves the mark series (89) drove the trigger.
        assert_eq!(report.liquidations, 1, "mark below liq must liquidate");
        // Forced close executes at the liq price (90), not the mark: closed
        // 1 @ 90 from entry 100 → realized −10.
        assert_eq!(report.realized.0, Decimal::from(-10));
    }

    #[tokio::test]
    async fn recorded_funding_rate_overrides_flat_config() {
        let temp = TempDir::new().unwrap();
        let symbol = make_symbol();
        // Long 1 @ 100.
        let seed = Position {
            symbol: symbol.clone(),
            size: tikr_core::SignedSize(Decimal::from(1)),
            avg_entry: Price(Decimal::from(100)),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let mut config = test_config(temp.path().into());
        config.seed_position = Some(seed);
        // Flat fallback rate is ZERO — so any funding accrual must come from
        // the recorded series.
        config.funding = Some(FundingConfig {
            interval_secs: 28_800,
            rate_per_interval: Decimal::ZERO,
        });
        // Recorded mark 100 + funding 0.0001 (1 bp) per 8h interval, from t=0.
        config.mark_series = Some(tikr_backtest::mark::MarkSeries::from_points_with_funding(
            vec![(0, Price(Decimal::from(100)), Some(Decimal::new(1, 4)))],
        ));
        // Two heartbeats exactly one funding interval apart.
        let interval_ns = 28_800u64 * 1_000_000_000;
        let events = vec![
            MarketEvent::Heartbeat { ts: Timestamp(0) },
            MarketEvent::Heartbeat {
                ts: Timestamp(interval_ns),
            },
        ];
        let venue = MockVenue::finite(events);
        let (_tx, rx) = watch::channel(false);
        let report = run_with_resume(
            venue,
            layered_grid(),
            fill_sim(),
            symbol,
            rx,
            config,
            None,
            None,
            None,
            None,
            None,
        )
        .await;
        // dt = one full interval → funding = −pos × mark × rate × 1
        //                                  = −1 × 100 × 0.0001 = −0.01.
        // The flat config rate (0) would have produced 0, so −0.01 proves the
        // recorded rate drove the accrual.
        assert_eq!(report.funding.0, Decimal::new(-1, 2));
    }

    fn make_book_event(symbol: &Symbol, i: u64) -> MarketEvent {
        MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol.clone(),
                bids: vec![Level {
                    price: Price(Decimal::from(100)),
                    size: Size(Decimal::from(1)),
                }],
                asks: vec![Level {
                    price: Price(Decimal::from(101)),
                    size: Size(Decimal::from(1)),
                }],
                ts: Timestamp(i * 1_000_000),
            },
        }
    }

    #[tokio::test]
    async fn runner_handles_empty_event_stream() {
        let temp = TempDir::new().unwrap();
        let venue = MockVenue::finite(Vec::new());
        let (_tx, rx) = watch::channel(false);
        let report = run(
            venue,
            layered_grid(),
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
        )
        .await;
        assert_eq!(report.events_processed, 0);
        assert_eq!(report.fills_emitted, 0);
    }

    #[tokio::test]
    async fn runner_shutdown_signal_exits_promptly() {
        let temp = TempDir::new().unwrap();
        let venue = MockVenue::infinite_heartbeats();
        let (tx, rx) = watch::channel(false);
        let cfg = test_config(temp.path().into());

        // Trigger shutdown after a brief delay.
        let shutdown_handle = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let _ = tx.send(true);
        });

        let report = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            run(venue, layered_grid(), fill_sim(), make_symbol(), rx, cfg),
        )
        .await
        .expect("runner did not exit within 2s");

        shutdown_handle.await.unwrap();
        // Should have processed at least some heartbeats before shutdown.
        assert!(report.events_processed > 0);
    }

    #[tokio::test]
    async fn snapshot_writes_to_disk() {
        let temp = TempDir::new().unwrap();
        // Build 100+ BookUpdate events to trigger one snapshot write.
        let symbol = make_symbol();
        let events: Vec<MarketEvent> = (0..120u64)
            .map(|i| MarketEvent::BookUpdate {
                snapshot: Snapshot {
                    symbol: symbol.clone(),
                    bids: vec![Level {
                        price: Price(Decimal::from(100)),
                        size: Size(Decimal::from(1)),
                    }],
                    asks: vec![Level {
                        price: Price(Decimal::from(101)),
                        size: Size(Decimal::from(1)),
                    }],
                    ts: Timestamp(i * 1_000_000),
                },
            })
            .collect();

        let venue = MockVenue::finite(events);
        let (_tx, rx) = watch::channel(false);
        let cfg = test_config(temp.path().into());
        let report = run(venue, layered_grid(), fill_sim(), symbol, rx, cfg).await;

        assert_eq!(report.events_processed, 120);
        assert_eq!(report.schema_version, SCHEMA_VERSION);
        // Check that at least one snapshot was written to disk.
        let entries: Vec<_> = std::fs::read_dir(temp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("json"))
            .collect();
        assert!(
            !entries.is_empty(),
            "expected at least one JSON snapshot file"
        );

        // Verify the file parses back, including schema_version round-trip.
        let path = entries[0].path();
        let txt = std::fs::read_to_string(&path).unwrap();
        let parsed: PaperReport = serde_json::from_str(&txt).unwrap();
        assert!(parsed.events_processed >= 100);
        assert_eq!(parsed.schema_version, 1);
    }

    #[tokio::test]
    async fn run_with_resume_seeds_position_tracker() {
        let temp = TempDir::new().unwrap();
        let prior = PaperReport {
            schema_version: SCHEMA_VERSION,
            realized: Notional(Decimal::from(5)),
            unrealized: Notional(Decimal::ZERO),
            fees: Notional(Decimal::from(1)),
            funding: Notional(Decimal::ZERO),
            net: Notional(Decimal::from(4)),
            runtime_secs: 100,
            sim_duration_secs: 100,
            events_processed: 50,
            fills_emitted: 3,
            risk_state: None,
            skim_count: 0,
            skim_total_usdt: Notional(Decimal::ZERO),
            base_stacked: Notional(Decimal::ZERO),
            final_perp_balance: Notional(Decimal::ZERO),
            final_base_value: Notional(Decimal::ZERO),
            base_asset: String::new(),
            buy_volume_usdt: Notional(Decimal::ZERO),
            sell_volume_usdt: Notional(Decimal::ZERO),
            buy_fills: 0,
            sell_fills: 0,
            peak_position_usdt: Notional(Decimal::ZERO),
            peak_long_usdt: Notional(Decimal::ZERO),
            peak_short_usdt: Notional(Decimal::ZERO),
            mean_position_usdt: Notional(Decimal::ZERO),
            full_fills: 0,
            partial_fills: 0,
            liquidations: 0,
            peak_fills_per_min: 0,
            rejected_orders: 0,
            projected_net: Notional(Decimal::ZERO),
            spot_usd: Notional(Decimal::ZERO),
            spot_asset_units: Notional(Decimal::ZERO),
            spot_value_at_market: Notional(Decimal::ZERO),
            spot_harvest_at_start: Notional(Decimal::ZERO),
        };
        let venue = MockVenue::finite(Vec::new());
        let (_tx, rx) = watch::channel(false);
        let report = run_with_resume(
            venue,
            layered_grid(),
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
            Some(prior),
            None,
            None,
            None, // no external fills (paper mode)
            None, // no external liqs
        )
        .await;
        assert_eq!(report.realized.0, Decimal::from(5));
        assert_eq!(report.events_processed, 50);
        assert_eq!(report.fills_emitted, 3);
        // runtime accumulates: prior 100 + (~0 for empty stream)
        assert!(report.runtime_secs >= 100);
        assert_eq!(report.schema_version, SCHEMA_VERSION);
    }

    #[tokio::test]
    #[should_panic(expected = "unsupported PaperReport schema_version")]
    async fn run_with_resume_rejects_unknown_schema_version() {
        let temp = TempDir::new().unwrap();
        let prior = PaperReport {
            schema_version: 999,
            realized: Notional(Decimal::ZERO),
            unrealized: Notional(Decimal::ZERO),
            fees: Notional(Decimal::ZERO),
            funding: Notional(Decimal::ZERO),
            net: Notional(Decimal::ZERO),
            runtime_secs: 0,
            sim_duration_secs: 0,
            events_processed: 0,
            fills_emitted: 0,
            risk_state: None,
            skim_count: 0,
            skim_total_usdt: Notional(Decimal::ZERO),
            base_stacked: Notional(Decimal::ZERO),
            final_perp_balance: Notional(Decimal::ZERO),
            final_base_value: Notional(Decimal::ZERO),
            base_asset: String::new(),
            buy_volume_usdt: Notional(Decimal::ZERO),
            sell_volume_usdt: Notional(Decimal::ZERO),
            buy_fills: 0,
            sell_fills: 0,
            peak_position_usdt: Notional(Decimal::ZERO),
            peak_long_usdt: Notional(Decimal::ZERO),
            peak_short_usdt: Notional(Decimal::ZERO),
            mean_position_usdt: Notional(Decimal::ZERO),
            full_fills: 0,
            partial_fills: 0,
            liquidations: 0,
            peak_fills_per_min: 0,
            rejected_orders: 0,
            projected_net: Notional(Decimal::ZERO),
            spot_usd: Notional(Decimal::ZERO),
            spot_asset_units: Notional(Decimal::ZERO),
            spot_value_at_market: Notional(Decimal::ZERO),
            spot_harvest_at_start: Notional(Decimal::ZERO),
        };
        let venue = MockVenue::finite(Vec::new());
        let (_tx, rx) = watch::channel(false);
        let _ = run_with_resume(
            venue,
            layered_grid(),
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
            Some(prior),
            None,
            None,
            None, // no external fills (paper mode)
            None, // no external liqs
        )
        .await;
    }

    #[tokio::test]
    async fn run_multi_aggregates_per_symbol() {
        let symbol_a = Symbol {
            base: Asset::new("BTC"),
            quote: Asset::new("USDC"),
            venue: VenueId::new("mock"),
            kind: MarketKind::Perp,
        };
        let symbol_b = Symbol {
            base: Asset::new("ETH"),
            quote: Asset::new("USDC"),
            venue: VenueId::new("mock"),
            kind: MarketKind::Perp,
        };

        let (_tx, rx) = watch::channel(false);
        let rx_a = rx.clone();
        let rx_b = rx.clone();
        let temp = TempDir::new().unwrap();
        let cfg_a = test_config(temp.path().join("a"));
        let cfg_b = test_config(temp.path().join("b"));

        // 4 BookUpdate events per symbol.
        let events_a: Vec<MarketEvent> = (0..4u64).map(|i| make_book_event(&symbol_a, i)).collect();
        let events_b: Vec<MarketEvent> = (0..4u64).map(|i| make_book_event(&symbol_b, i)).collect();

        let symbol_a_clone = symbol_a.clone();
        let symbol_b_clone = symbol_b.clone();
        let fut_a: Pin<Box<dyn Future<Output = PaperReport> + Send>> = Box::pin(async move {
            run(
                MockVenue::finite(events_a),
                layered_grid(),
                fill_sim(),
                symbol_a_clone,
                rx_a,
                cfg_a,
            )
            .await
        });
        let fut_b: Pin<Box<dyn Future<Output = PaperReport> + Send>> = Box::pin(async move {
            run(
                MockVenue::finite(events_b),
                layered_grid(),
                fill_sim(),
                symbol_b_clone,
                rx_b,
                cfg_b,
            )
            .await
        });

        let runs = vec![
            MultiSymbolRun {
                symbol: symbol_a.clone(),
                future: fut_a,
            },
            MultiSymbolRun {
                symbol: symbol_b.clone(),
                future: fut_b,
            },
        ];

        let report = run_multi(runs, rx).await;
        assert_eq!(report.per_symbol.len(), 2);
        assert_eq!(report.sum.events_processed, 8);
        assert!(report.per_symbol.contains_key(&symbol_a));
        assert!(report.per_symbol.contains_key(&symbol_b));
        assert_eq!(report.sum.schema_version, SCHEMA_VERSION);
    }

    /// Live mode (external_fills = Some) dispatches strategy actions to the
    /// venue's quote / cancel_all methods. Paper mode skips them.
    ///
    /// Regression: pre-fix, the runner only called fill_sim.on_action and
    /// never invoked venue.quote() — Hyperliquid + DODO + Binance "live"
    /// runs all processed market events but placed zero real orders.
    #[tokio::test(flavor = "multi_thread")]
    async fn live_mode_dispatches_actions_to_venue() {
        let symbol = make_symbol();
        // Two BookUpdates so LayeredGrid emits a cold-start Quote on the first full book.
        let events = vec![
            MarketEvent::BookUpdate {
                snapshot: Snapshot {
                    symbol: symbol.clone(),
                    bids: vec![Level {
                        price: Price(Decimal::from(100)),
                        size: Size(Decimal::from(1)),
                    }],
                    asks: vec![Level {
                        price: Price(Decimal::from(101)),
                        size: Size(Decimal::from(1)),
                    }],
                    ts: Timestamp(1_000),
                },
            },
            MarketEvent::BookUpdate {
                snapshot: Snapshot {
                    symbol: symbol.clone(),
                    bids: vec![Level {
                        price: Price(Decimal::from(102)),
                        size: Size(Decimal::from(1)),
                    }],
                    asks: vec![Level {
                        price: Price(Decimal::from(103)),
                        size: Size(Decimal::from(1)),
                    }],
                    ts: Timestamp(2_000),
                },
            },
        ];
        let venue = MockVenue::finite(events);
        // Clone the recording handles before moving the venue.
        let quote_log = venue.quote_calls.clone();
        let cancel_all_log = venue.cancel_all_calls.clone();

        let strategy = LayeredGrid::new(LayeredGridConfig {
            notional_per_order: Decimal::from(25),
            levels_per_side: 1,
            inner_bps: 20,
            max_position_usdt: Decimal::ZERO,
            take_profit_bps: 0,
            stop_loss_bps: 0,
        });
        let fill_sim = FillSim::new(FillSimConfig {
            submit_latency_ms: 0,
            cancel_latency_ms: 0,
            fees: VenueFees {
                maker_bps: 0,
                taker_bps: 0,
            },
            max_position_notional_usdt: None,
            leverage: rust_decimal::Decimal::ZERO,
            max_position_frac: rust_decimal::Decimal::ZERO,
            silent_cancel_rate_per_min: 0.0,
            rng_seed: 0,
            latency_jitter_ms: 0,
            max_open_orders: None,
            queue_cancel_decay_per_sec: 0.0,
            spot: false,
        });

        let temp = TempDir::new().unwrap();
        let config = RunnerConfig {
            state_dir: temp.path().to_path_buf(),
            snapshot_every_n_events: 100,
            skim: None,
            funding: None,
            snapshot_tap: None,
            live_tap: None,
            notional_rx: None,
            max_position_rx: None,
            wallet_rx: None,
            take_profit_pct: Decimal::ZERO,
            liq_window_secs: 0,
            seed_position: None,
            equity_csv_path: None,
            initial_balance: Decimal::ZERO,
            order_balance_pct: Decimal::ZERO,
            max_position_pct: Decimal::ZERO,
            min_notional: Decimal::ZERO,
            min_qty: Decimal::ZERO,
            max_expected_open_orders: 2,
            liquidation: None,
            mark_series: None,
            retrace_boundary_ts: None,
            inventory_boost: None,
            bagger: crate::bagger::BaggerConfig::default(),
            spot_seed: None,
            own_orders: Default::default(),
        };
        // External fills channel: empty, never sends — but `Some` activates
        // live_mode.
        let (_fill_tx, fill_rx) = mpsc::unbounded_channel::<Fill>();
        let (_tx, rx) = watch::channel(false);

        let report = run_with_resume(
            venue,
            strategy,
            fill_sim,
            symbol,
            rx,
            config,
            None,
            None,
            None,
            Some(fill_rx),
            None,
        )
        .await;

        assert_eq!(report.events_processed, 2);

        // LayeredGrid emits Quotes on the first book update.
        // Verify live mode dispatched Quotes to the venue.
        let _ = cancel_all_log;
        let quote_count = quote_log.lock().unwrap().len();
        assert!(
            quote_count > 0,
            "live mode must dispatch Quote to venue (got {quote_count})"
        );
    }

    /// Paper mode (external_fills = None) does NOT call venue write methods.
    /// Strategy actions go to fill_sim only.
    #[tokio::test(flavor = "multi_thread")]
    async fn paper_mode_does_not_dispatch_to_venue() {
        let symbol = make_symbol();
        let events = vec![MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol.clone(),
                bids: vec![Level {
                    price: Price(Decimal::from(100)),
                    size: Size(Decimal::from(1)),
                }],
                asks: vec![Level {
                    price: Price(Decimal::from(101)),
                    size: Size(Decimal::from(1)),
                }],
                ts: Timestamp(1_000),
            },
        }];
        let venue = MockVenue::finite(events);
        let quote_log = venue.quote_calls.clone();
        let cancel_all_log = venue.cancel_all_calls.clone();

        let strategy = LayeredGrid::new(LayeredGridConfig {
            notional_per_order: Decimal::from(25),
            levels_per_side: 1,
            inner_bps: 20,
            max_position_usdt: Decimal::ZERO,
            take_profit_bps: 0,
            stop_loss_bps: 0,
        });
        let fill_sim = FillSim::new(FillSimConfig {
            submit_latency_ms: 0,
            cancel_latency_ms: 0,
            fees: VenueFees {
                maker_bps: 0,
                taker_bps: 0,
            },
            max_position_notional_usdt: None,
            leverage: rust_decimal::Decimal::ZERO,
            max_position_frac: rust_decimal::Decimal::ZERO,
            silent_cancel_rate_per_min: 0.0,
            rng_seed: 0,
            latency_jitter_ms: 0,
            max_open_orders: None,
            queue_cancel_decay_per_sec: 0.0,
            spot: false,
        });

        let temp = TempDir::new().unwrap();
        let config = RunnerConfig {
            state_dir: temp.path().to_path_buf(),
            snapshot_every_n_events: 100,
            skim: None,
            funding: None,
            snapshot_tap: None,
            live_tap: None,
            notional_rx: None,
            max_position_rx: None,
            wallet_rx: None,
            take_profit_pct: Decimal::ZERO,
            liq_window_secs: 0,
            seed_position: None,
            equity_csv_path: None,
            initial_balance: Decimal::ZERO,
            order_balance_pct: Decimal::ZERO,
            max_position_pct: Decimal::ZERO,
            min_notional: Decimal::ZERO,
            min_qty: Decimal::ZERO,
            max_expected_open_orders: 2,
            liquidation: None,
            mark_series: None,
            retrace_boundary_ts: None,
            inventory_boost: None,
            bagger: crate::bagger::BaggerConfig::default(),
            spot_seed: None,
            own_orders: Default::default(),
        };
        let (_tx, rx) = watch::channel(false);

        let _report = run_with_resume(
            venue, strategy, fill_sim, symbol, rx, config, None, None, None,
            None, // paper mode
            None,
        )
        .await;

        assert_eq!(
            *cancel_all_log.lock().unwrap(),
            0,
            "paper mode must not dispatch CancelAll to venue"
        );
        assert_eq!(
            quote_log.lock().unwrap().len(),
            0,
            "paper mode must not dispatch Quote to venue"
        );
    }

    #[test]
    fn a_live_reduce_only_quote_passes_the_bot_inventory_cap() {
        // Without reduce-only, the worst case of this sell is a short past the
        // cap.
        let close = tikr_strategy::Action::Quote(QuoteIntent {
            symbol: make_symbol(),
            side: Side::Ask,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::from(16)),
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: true,
        });
        let capped = |live| {
            apply_bot_inventory_cap(
                vec![close.clone()],
                Decimal::from(1_000),
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::from(500),
                live,
            )
            .len()
        };
        assert_eq!(capped(true), 1);
        assert_eq!(capped(false), 0, "paper behaves as before");
    }

    /// Cancels everything, closes and opens on every book update.
    struct Churner;

    impl Strategy for Churner {
        type Config = ();

        fn new((): ()) -> Self {
            Self
        }

        fn name(&self) -> &str {
            "churner"
        }

        fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<tikr_strategy::Action> {
            Vec::new()
        }

        fn on_event(
            &mut self,
            ctx: &StrategyContext<'_>,
            event: &MarketEvent,
        ) -> Vec<tikr_strategy::Action> {
            if !matches!(event, MarketEvent::BookUpdate { .. }) {
                return Vec::new();
            }
            let quote = |side, tif, reduce_only| {
                tikr_strategy::Action::Quote(QuoteIntent {
                    symbol: ctx.symbol.clone(),
                    side,
                    price: Price(Decimal::from(100)),
                    size: Size(Decimal::ONE),
                    tif,
                    kind: tikr_core::QuoteKind::Point,
                    reduce_only,
                })
            };
            vec![
                tikr_strategy::Action::CancelAll,
                quote(Side::Ask, tikr_core::TimeInForce::IOC, true),
                quote(Side::Bid, tikr_core::TimeInForce::PostOnly, false),
            ]
        }
    }

    /// Run `venue`'s events through a live runner and return what it was sent.
    /// A quiet venue is shut down after a minute.
    async fn run_live(venue: MockVenue) -> Vec<Call> {
        let temp = TempDir::new().unwrap();
        let log = venue.log.clone();
        let quiet = venue.quiet;
        let (_fill_tx, fill_rx) = mpsc::unbounded_channel::<Fill>();
        let (tx, rx) = watch::channel(false);
        let run = run_with_resume(
            venue,
            Churner,
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
            None,
            None,
            None,
            Some(fill_rx),
            None,
        );
        let stop = async {
            if quiet {
                tokio::time::sleep(Duration::from_secs(60)).await;
                tx.send(true).unwrap();
            }
        };
        tokio::join!(run, stop);
        log.lock().unwrap().clone()
    }

    fn cancel_alls(log: &[Call]) -> usize {
        log.iter()
            .filter(|call| matches!(call, Call::CancelAll))
            .count()
    }

    #[tokio::test(start_paused = true)]
    async fn the_status_tick_retries_a_failed_cancel_in_a_quiet_market() {
        let mut venue = MockVenue::finite(vec![book_event(1_000)]);
        venue.quiet = true;
        venue.fail(
            Op::CancelAll,
            VenueError::Network(std::io::Error::other("down")),
        );
        let log = run_live(venue).await;
        assert_eq!(cancel_alls(&log), 2, "{log:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_orphan_sweep_is_retried() {
        let mut venue = MockVenue::finite(Vec::new());
        venue.quiet = true;
        let (resting, errors) = (venue.resting.clone(), venue.errors.clone());
        let log = venue.log.clone();
        // Orphans turn up after the startup reconciliation, before the sweep.
        let orphans = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            for price in [90, 91, 92] {
                resting.lock().unwrap().push(OpenOrder {
                    id: QuoteId::new(),
                    symbol: make_symbol(),
                    side: Side::Bid,
                    price: Price(Decimal::from(price)),
                    size: Size(Decimal::ONE),
                });
            }
            errors
                .lock()
                .unwrap()
                .entry(Op::CancelAll)
                .or_default()
                .push_back(VenueError::Network(std::io::Error::other("down")));
            // Past one sweep and short of the next, which would cancel too.
            tokio::time::sleep(Duration::from_secs(35)).await;
            cancel_alls(&log.lock().unwrap())
        };
        let (_, by_then) = tokio::join!(run_live(venue), orphans);
        assert_eq!(by_then, 2, "the failed sweep and its retry");
    }

    #[tokio::test]
    async fn no_new_order_follows_an_unreadable_startup_state() {
        let venue = MockVenue::finite(vec![book_event(1_000)]);
        venue.fail(
            Op::OpenOrders,
            VenueError::Network(std::io::Error::other("down")),
        );
        let log = run_live(venue).await;
        assert!(
            log.iter()
                .all(|call| !matches!(call, Call::Quote(q) if !q.reduce_only)),
            "{log:?}"
        );
    }

    /// Bids once on every book update, or never.
    pub(crate) struct Bidder(pub(crate) bool);

    impl Strategy for Bidder {
        type Config = ();

        fn new((): ()) -> Self {
            Self(true)
        }

        fn name(&self) -> &str {
            "bidder"
        }

        fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<tikr_strategy::Action> {
            Vec::new()
        }

        fn on_event(
            &mut self,
            ctx: &StrategyContext<'_>,
            event: &MarketEvent,
        ) -> Vec<tikr_strategy::Action> {
            if !self.0 || !matches!(event, MarketEvent::BookUpdate { .. }) {
                return Vec::new();
            }
            vec![tikr_strategy::Action::Quote(QuoteIntent {
                symbol: ctx.symbol.clone(),
                side: Side::Bid,
                price: Price(Decimal::from(100)),
                size: Size(Decimal::ONE),
                tif: tikr_core::TimeInForce::PostOnly,
                kind: tikr_core::QuoteKind::Point,
                reduce_only: false,
            })]
        }
    }

    /// Run a quiet `venue` through a live runner for `seconds`.
    pub(crate) async fn run_live_for(
        venue: MockVenue,
        strategy: impl Strategy,
        tune: impl FnOnce(&mut RunnerConfig),
        seconds: u64,
    ) -> Vec<Call> {
        let temp = TempDir::new().unwrap();
        let log = venue.log.clone();
        let (_fill_tx, fill_rx) = mpsc::unbounded_channel::<Fill>();
        let (tx, rx) = watch::channel(false);
        let mut config = test_config(temp.path().into());
        tune(&mut config);
        let run = run_with_resume(
            venue,
            strategy,
            fill_sim(),
            make_symbol(),
            rx,
            config,
            None,
            None,
            None,
            Some(fill_rx),
            None,
        );
        let stop = async {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            tx.send(true).unwrap();
        };
        tokio::join!(run, stop);
        log.lock().unwrap().clone()
    }

    pub(crate) fn quiet_venue(events: Vec<MarketEvent>) -> MockVenue {
        let mut venue = MockVenue::finite(events);
        venue.quiet = true;
        venue
    }

    /// A long position of two, bought at `avg_entry`.
    pub(crate) fn long_two(avg_entry: i64) -> Position {
        Position {
            symbol: make_symbol(),
            size: SignedSize(Decimal::from(2)),
            avg_entry: Price(Decimal::from(avg_entry)),
            realized_pnl: Notional(Decimal::ZERO),
        }
    }

    fn placements(log: &[Call], wanted: fn(&Call) -> bool) -> usize {
        log.iter().filter(|call| wanted(call)).count()
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_order_that_filled_is_reconciled_at_once() {
        let venue = quiet_venue(vec![book_event(1_000), book_event(2_000)]);
        venue.fail(Op::Quote, unanswered());
        *venue.status.lock().unwrap() = OrderState::Filled(QuoteId::new());
        let reconciles = venue.reconciles.clone();
        let log = run_live_for(venue, Bidder(true), |_| {}, 5).await;
        // The second book update was handled, and its bid withheld.
        assert_eq!(
            placements(&log, |c| matches!(c, Call::Quote(_))),
            1,
            "{log:?}"
        );
        assert_eq!(
            placements(&log, |c| matches!(c, Call::Lookup(_))),
            1,
            "{log:?}"
        );
        // Long before the next regular one.
        assert_eq!(*reconciles.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_take_profit_with_no_answer_is_not_placed_twice() {
        let venue = quiet_venue(vec![book_event(1_000)]);
        venue.fail(Op::ReduceOnlyLimit, unanswered());
        *venue.status.lock().unwrap() = OrderState::Resting(QuoteId::new());
        let (_wallet, wallet_rx) = watch::channel(Decimal::from(1_000));
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(50));
            config.wallet_rx = Some(wallet_rx);
            config.take_profit_pct = Decimal::ONE;
        };
        let log = run_live_for(venue, Bidder(false), tune, 5).await;
        assert_eq!(
            placements(&log, |c| matches!(c, Call::ReduceOnlyLimit)),
            1,
            "{log:?}"
        );
        assert_eq!(
            placements(&log, |c| matches!(c, Call::Lookup(_))),
            1,
            "{log:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_new_take_profit_follows_an_unconfirmed_cancel_of_the_old() {
        let venue = quiet_venue(vec![book_event(1_000)]);
        *venue.position.lock().unwrap() = Decimal::from(2);
        for _ in 0..3 {
            venue.fail(
                Op::Cancel,
                VenueError::Network(std::io::Error::other("down")),
            );
        }
        let (wallet, wallet_rx) = watch::channel(Decimal::from(1_000));
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(50));
            config.wallet_rx = Some(wallet_rx);
            config.take_profit_pct = Decimal::ONE;
        };
        // Under the threshold for a second, so the take-profit is cancelled,
        // then over it again.
        let swing = async {
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            wallet.send(Decimal::from(1_000_000)).unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            wallet.send(Decimal::from(1_000)).unwrap();
        };
        let (log, ()) = tokio::join!(run_live_for(venue, Bidder(false), tune, 6), swing);
        assert_eq!(
            placements(&log, |c| matches!(c, Call::ReduceOnlyLimit)),
            1,
            "{log:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_maker_flatten_with_no_answer_is_not_placed_twice() {
        // The second update is due a flatten, and so is the third.
        let venue = quiet_venue(vec![
            book_event(10_000_000_000),
            book_event(12_000_000_000),
            book_event(30_000_000_000),
        ]);
        venue.fail(Op::ReduceOnlyLimit, unanswered());
        *venue.status.lock().unwrap() = OrderState::Resting(QuoteId::new());
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(100));
            config.bagger.periodic_flatten_secs = 1;
            config.bagger.exit_taker = false;
        };
        let log = run_live_for(venue, Bidder(false), tune, 5).await;
        assert_eq!(
            placements(&log, |c| matches!(c, Call::ReduceOnlyLimit)),
            1,
            "{log:?}"
        );
        assert_eq!(
            placements(&log, |c| matches!(c, Call::Lookup(_))),
            1,
            "{log:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_maker_flatten_does_not_hold_back_a_taker_one() {
        // The avg take-profit fires on the first update, the periodic flatten
        // on the second.
        let venue = quiet_venue(vec![book_event(10_000_000_000), book_event(30_000_000_000)]);
        venue.fail(Op::ReduceOnlyLimit, unanswered());
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(100));
            config.bagger.avg_tp_bps = Decimal::from(10);
            config.bagger.periodic_flatten_secs = 15;
        };
        let log = run_live_for(venue, Bidder(false), tune, 5).await;
        assert_eq!(
            placements(&log, |c| matches!(c, Call::ReduceOnlyLimit)),
            1,
            "{log:?}"
        );
        assert_eq!(
            placements(&log, |c| matches!(c, Call::MarketClose(..))),
            1,
            "{log:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_taker_flatten_has_the_position_read_at_once() {
        let venue = quiet_venue(vec![book_event(10_000_000_000), book_event(12_000_000_000)]);
        venue.fail(Op::MarketClose, unanswered());
        let reconciles = venue.reconciles.clone();
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(100));
            config.bagger.periodic_flatten_secs = 1;
        };
        run_live_for(venue, Bidder(false), tune, 5).await;
        // Long before the next regular one.
        assert_eq!(*reconciles.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_position_read_that_failed_is_made_again_at_once() {
        let venue = quiet_venue(vec![book_event(1_000)]);
        venue.fail(Op::Quote, unanswered());
        venue.fail(
            Op::Position,
            VenueError::Network(std::io::Error::other("down")),
        );
        *venue.status.lock().unwrap() = OrderState::Filled(QuoteId::new());
        let reconciles = venue.reconciles.clone();
        run_live_for(venue, Bidder(true), |_| {}, 5).await;
        // Both long before the next regular one.
        assert_eq!(*reconciles.lock().unwrap(), 2);
    }

    fn limited(retry_after_ms: u64) -> VenueError {
        VenueError::RateLimited { retry_after_ms }
    }

    /// Run `venue` for `seconds`, and give the log as it was at `look_at` too.
    async fn run_and_look(
        venue: MockVenue,
        strategy: impl Strategy,
        tune: impl FnOnce(&mut RunnerConfig),
        seconds: u64,
        look_at: Duration,
    ) -> (Vec<Call>, Vec<Call>) {
        let log = venue.log.clone();
        let look = async {
            tokio::time::sleep(look_at).await;
            log.lock().unwrap().clone()
        };
        tokio::join!(look, run_live_for(venue, strategy, tune, seconds))
    }

    #[tokio::test(start_paused = true)]
    async fn a_flatten_waits_out_a_rate_limit() {
        a_due_flatten_waits_out_a_rate_limit(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_maker_flatten_waits_out_a_rate_limit() {
        a_due_flatten_waits_out_a_rate_limit(false).await;
    }

    async fn a_due_flatten_waits_out_a_rate_limit(taker: bool) {
        // The timer starts on the first update; the second and third are due.
        let mut venue = quiet_venue(vec![
            book_event(10_000_000_000),
            book_event(12_000_000_000),
            book_event(13_000_000_000),
        ]);
        venue.gap = Duration::from_secs(1);
        // The first update's bid is limited, past the second update.
        venue.fail(Op::Quote, limited(1_500));
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(100));
            config.bagger.periodic_flatten_secs = 1;
            config.bagger.exit_taker = taker;
        };
        let look_at = Duration::from_millis(2_200);
        let (early, log) = run_and_look(venue, Bidder(true), tune, 5, look_at).await;
        let closes: fn(&Call) -> bool = if taker {
            |c| matches!(c, Call::MarketClose(..))
        } else {
            |c| matches!(c, Call::ReduceOnlyLimit)
        };
        assert_eq!(placements(&early, closes), 0, "{early:?}");
        // It was not counted as made: it goes out on the next update.
        assert_eq!(placements(&log, closes), 1, "{log:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limited_flatten_holds_the_other_orders_back() {
        let venue = quiet_venue(vec![book_event(10_000_000_000), book_event(30_000_000_000)]);
        venue.fail(Op::MarketClose, limited(60_000));
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(100));
            config.bagger.periodic_flatten_secs = 1;
        };
        let log = run_live_for(venue, Bidder(true), tune, 5).await;
        assert_eq!(
            placements(&log, |c| matches!(c, Call::MarketClose(..))),
            1,
            "{log:?}"
        );
        // The first update's bid only.
        assert_eq!(
            placements(&log, |c| matches!(c, Call::Quote(_))),
            1,
            "{log:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limited_take_profit_waits_it_out() {
        let venue = quiet_venue(vec![book_event(1_000)]);
        venue.fail(Op::ReduceOnlyLimit, limited(5_000));
        let (_wallet, wallet_rx) = watch::channel(Decimal::from(1_000));
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(50));
            config.wallet_rx = Some(wallet_rx);
            config.take_profit_pct = Decimal::ONE;
        };
        let look_at = Duration::from_millis(4_500);
        let (early, log) = run_and_look(venue, Bidder(false), tune, 9, look_at).await;
        let placed = |c: &Call| matches!(c, Call::ReduceOnlyLimit);
        assert_eq!(placements(&early, placed), 1, "{early:?}");
        assert_eq!(placements(&log, placed), 2, "{log:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_take_profit_is_not_cancelled_in_a_rate_limit() {
        let mut venue = quiet_venue(vec![book_event(1_000), book_event(2_000)]);
        venue.gap = Duration::from_secs(2);
        let errors = venue.errors.clone();
        let (wallet, wallet_rx) = watch::channel(Decimal::from(1_000));
        let tune = |config: &mut RunnerConfig| {
            config.seed_position = Some(long_two(50));
            config.wallet_rx = Some(wallet_rx);
            config.take_profit_pct = Decimal::ONE;
        };
        // With the take-profit resting, the second update's bid is limited;
        // then the profit falls under the threshold.
        let swing = async {
            tokio::time::sleep(Duration::from_millis(3_500)).await;
            errors
                .lock()
                .unwrap()
                .entry(Op::Quote)
                .or_default()
                .push_back(limited(5_000));
            tokio::time::sleep(Duration::from_secs(1)).await;
            wallet.send(Decimal::from(1_000_000)).unwrap();
        };
        let look_at = Duration::from_millis(8_500);
        let ((early, log), ()) =
            tokio::join!(run_and_look(venue, Bidder(true), tune, 12, look_at), swing);
        let cancels = |c: &Call| matches!(c, Call::Cancel(_));
        assert_eq!(placements(&early, cancels), 0, "{early:?}");
        assert_eq!(placements(&log, cancels), 1, "{log:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_sweep_waits_out_a_rate_limit() {
        let venue = quiet_venue(vec![book_event(1_000)]);
        venue.fail(Op::Quote, limited(45_000));
        let resting = venue.resting.clone();
        // Orphans turn up after the startup reconciliation, before the sweep.
        let orphans = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            for price in [90, 91] {
                resting.lock().unwrap().push(OpenOrder {
                    id: QuoteId::new(),
                    symbol: make_symbol(),
                    side: Side::Bid,
                    price: Price(Decimal::from(price)),
                    size: Size(Decimal::ONE),
                });
            }
        };
        let tune = |config: &mut RunnerConfig| config.max_expected_open_orders = 1;
        let look_at = Duration::from_secs(40);
        let ((early, log), ()) = tokio::join!(
            run_and_look(venue, Bidder(true), tune, 50, look_at),
            orphans
        );
        assert_eq!(cancel_alls(&early), 0, "{early:?}");
        assert_eq!(cancel_alls(&log), 1, "{log:?}");
    }

    /// Amends a resting exit, once.
    struct Amender(bool);

    impl Strategy for Amender {
        type Config = ();

        fn new((): ()) -> Self {
            Self(false)
        }

        fn name(&self) -> &str {
            "amender"
        }

        fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<tikr_strategy::Action> {
            Vec::new()
        }

        fn on_event(
            &mut self,
            ctx: &StrategyContext<'_>,
            event: &MarketEvent,
        ) -> Vec<tikr_strategy::Action> {
            if self.0 || !matches!(event, MarketEvent::BookUpdate { .. }) {
                return Vec::new();
            }
            self.0 = true;
            vec![tikr_strategy::Action::Requote {
                id: QuoteId::new(),
                intent: QuoteIntent {
                    symbol: ctx.symbol.clone(),
                    side: Side::Ask,
                    price: Price(Decimal::from(101)),
                    size: Size(Decimal::from(2)),
                    tif: tikr_core::TimeInForce::PostOnly,
                    kind: tikr_core::QuoteKind::Point,
                    reduce_only: true,
                },
            }]
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_gone_exit_is_sent_again_after_an_immediate_reconciliation() {
        // What the venue then reads as the position, and the exits that follow:
        // none if the order had filled.
        for (position, exits) in [(2, 1), (0, 0)] {
            let venue = quiet_venue(vec![book_event(1_000)]);
            venue.fail(Op::Requote, VenueError::UnknownQuote);
            *venue.position.lock().unwrap() = Decimal::from(position);
            let reconciles = venue.reconciles.clone();
            let tune = |config: &mut RunnerConfig| config.seed_position = Some(long_two(100));
            let log = run_live_for(venue, Amender(false), tune, 5).await;
            assert_eq!(
                placements(&log, |c| matches!(c, Call::Quote(q) if q.reduce_only)),
                exits,
                "{position}: {log:?}"
            );
            // Long before the next regular one.
            assert_eq!(*reconciles.lock().unwrap(), 1, "{position}");
        }
    }

    /// The orders a strategy was last shown, each as id and size.
    type Shown = Arc<Mutex<Vec<(QuoteId, Decimal)>>>;

    /// Bids once, and keeps what it sees resting on each book update.
    struct Watcher {
        bid: bool,
        shown: Shown,
    }

    impl Strategy for Watcher {
        type Config = ();

        fn new((): ()) -> Self {
            Self {
                bid: false,
                shown: Shown::default(),
            }
        }

        fn name(&self) -> &str {
            "watcher"
        }

        fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<tikr_strategy::Action> {
            Vec::new()
        }

        fn on_event(
            &mut self,
            ctx: &StrategyContext<'_>,
            event: &MarketEvent,
        ) -> Vec<tikr_strategy::Action> {
            if !matches!(event, MarketEvent::BookUpdate { .. }) {
                return Vec::new();
            }
            *self.shown.lock().unwrap() = ctx
                .open_quotes
                .iter()
                .map(|(id, quote)| (*id, quote.size.0))
                .collect();
            if std::mem::replace(&mut self.bid, true) {
                return Vec::new();
            }
            vec![tikr_strategy::Action::Quote(QuoteIntent {
                symbol: ctx.symbol.clone(),
                side: Side::Bid,
                price: Price(Decimal::from(100)),
                size: Size(Decimal::ONE),
                tif: tikr_core::TimeInForce::PostOnly,
                kind: tikr_core::QuoteKind::Point,
                reduce_only: false,
            })]
        }
    }

    /// Bids once, then replaces that bid on each book update.
    #[derive(Default)]
    struct Repricer {
        bid: bool,
        turn: i64,
    }

    impl Strategy for Repricer {
        type Config = ();

        fn new((): ()) -> Self {
            Self::default()
        }

        fn name(&self) -> &str {
            "repricer"
        }

        fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<tikr_strategy::Action> {
            Vec::new()
        }

        fn on_event(
            &mut self,
            ctx: &StrategyContext<'_>,
            event: &MarketEvent,
        ) -> Vec<tikr_strategy::Action> {
            if !matches!(event, MarketEvent::BookUpdate { .. }) {
                return Vec::new();
            }
            // A price of its own on each update.
            self.turn += 1;
            let intent = QuoteIntent {
                symbol: ctx.symbol.clone(),
                side: Side::Bid,
                price: Price(Decimal::from(99 + self.turn % 2)),
                size: Size(Decimal::ONE),
                tif: tikr_core::TimeInForce::PostOnly,
                kind: tikr_core::QuoteKind::Point,
                reduce_only: false,
            };
            match ctx.open_quotes.first() {
                Some((id, _)) => vec![tikr_strategy::Action::Requote { id: *id, intent }],
                None if !std::mem::replace(&mut self.bid, true) => {
                    vec![tikr_strategy::Action::Quote(intent)]
                }
                None => Vec::new(),
            }
        }
    }

    /// What the replaces of a bid were told had filled of it, each figure once,
    /// while `tell` acts on the venue and the fill stream.
    async fn filled_told(
        seconds: u64,
        tell: impl AsyncFnOnce(QuoteId, &Trouble, mpsc::UnboundedSender<Fill>),
    ) -> Vec<Option<Decimal>> {
        let temp = TempDir::new().unwrap();
        let venue = ticking_venue(seconds);
        let (log, amends) = (venue.log.clone(), venue.amends.clone());
        let trouble = Trouble {
            errors: venue.errors.clone(),
            position: venue.position.clone(),
        };
        let (fill_tx, fill_rx) = mpsc::unbounded_channel::<Fill>();
        let (tx, rx) = watch::channel(false);
        let run = run_with_resume(
            venue,
            Repricer::default(),
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
            None,
            None,
            None,
            Some(fill_rx),
            None,
        );
        let acts = async {
            tokio::time::sleep(Duration::from_millis(2_500)).await;
            let id = log.lock().unwrap().iter().find_map(|call| match call {
                Call::Requote(id) => Some(*id),
                _ => None,
            });
            tell(id.expect("replaced"), &trouble, fill_tx.clone()).await;
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            tx.send(true).unwrap();
        };
        tokio::join!(run, acts);
        let mut told: Vec<Option<Decimal>> = amends.lock().unwrap().iter().map(|a| a.1).collect();
        told.dedup();
        told
    }

    /// What a test changes on the venue while the runner trades.
    struct Trouble {
        errors: Arc<Mutex<HashMap<Op, VecDeque<VenueError>>>>,
        position: Arc<Mutex<Decimal>>,
    }

    #[tokio::test(start_paused = true)]
    async fn the_fills_the_runner_hears_are_counted_in_its_replaces() {
        let told = filled_told(8, async |id, _, fills| {
            // The first of them is heard twice.
            for trade_id in [7, 7] {
                fills.send(part_fill(id, Some(trade_id))).unwrap();
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
            fills.send(part_fill(id, Some(8))).unwrap();
        })
        .await;
        let heard = [0, 3, 6].map(|tenths| Some(Decimal::new(tenths, 1)));
        assert_eq!(told, heard);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fill_that_cannot_be_counted_leaves_the_replaces_no_figure() {
        let told = filled_told(6, async |id, _, fills| {
            fills.send(part_fill(id, None)).unwrap();
        })
        .await;
        assert_eq!(told, [Some(Decimal::ZERO), None]);
    }

    /// The position then counts fills no order was told of, also where the
    /// listing at 30 s that would show it fails.
    #[tokio::test(start_paused = true)]
    async fn a_position_set_from_the_venue_leaves_the_replaces_no_figure() {
        let told = filled_told(33, async |_, trouble, _fills| {
            *trouble.position.lock().unwrap() = Decimal::ONE;
            trouble
                .errors
                .lock()
                .unwrap()
                .entry(Op::OpenOrders)
                .or_default()
                .push_back(VenueError::Network(std::io::Error::other("down")));
        })
        .await;
        assert_eq!(told, [Some(Decimal::ZERO), None]);
    }

    /// A venue with a book update each second, for `seconds`.
    fn ticking_venue(seconds: u64) -> MockVenue {
        let mut venue = quiet_venue((1..=seconds).map(|n| book_event(n * 1_000)).collect());
        venue.gap = Duration::from_secs(1);
        venue
    }

    /// A partial fill of three tenths of the bid `id`.
    fn part_fill(id: QuoteId, trade_id: Option<u64>) -> Fill {
        Fill {
            quote_id: id,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::new(3, 1)),
            fee_asset: Asset::new("USDC"),
            fee_amount: Decimal::ZERO,
            fee_quote: Notional(Decimal::ZERO),
            side: Side::Bid,
            // The reconciliation forgets the ids of older trades.
            ts: Timestamp(wall_clock_ns()),
            is_full: false,
            trade_id,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_partial_fill_shrinks_the_mirrored_order_once() {
        let temp = TempDir::new().unwrap();
        let shown = Shown::default();
        let (fill_tx, fill_rx) = mpsc::unbounded_channel::<Fill>();
        let (tx, rx) = watch::channel(false);
        let run = run_with_resume(
            ticking_venue(3),
            Watcher {
                bid: false,
                shown: shown.clone(),
            },
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
            None,
            None,
            None,
            Some(fill_rx),
            None,
        );
        let fills = async {
            tokio::time::sleep(Duration::from_millis(2_500)).await;
            let id = shown.lock().unwrap()[0].0;
            // One fill twice, and one that cannot be told from a repeat.
            for trade_id in [Some(7), Some(7), None] {
                fill_tx.send(part_fill(id, trade_id)).unwrap();
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            tx.send(true).unwrap();
        };
        tokio::join!(run, fills);
        let sizes: Vec<Decimal> = shown
            .lock()
            .unwrap()
            .iter()
            .map(|(_, size)| *size)
            .collect();
        assert_eq!(sizes, [Decimal::new(7, 1)]);
    }

    /// What the strategy sees resting after the fill `change` makes of a partial
    /// one is replayed from the venue's trades, then delivered by the stream.
    async fn replayed_then_streamed(change: fn(&mut Fill)) -> Vec<Decimal> {
        let temp = TempDir::new().unwrap();
        let shown = Shown::default();
        let venue = ticking_venue(33);
        let (trades, errors) = (venue.trades.clone(), venue.errors.clone());
        let (fill_tx, fill_rx) = mpsc::unbounded_channel::<Fill>();
        let (tx, rx) = watch::channel(false);
        let run = run_with_resume(
            venue,
            Watcher {
                bid: false,
                shown: shown.clone(),
            },
            fill_sim(),
            make_symbol(),
            rx,
            test_config(temp.path().into()),
            None,
            None,
            None,
            Some(fill_rx),
            None,
        );
        let fills = async {
            tokio::time::sleep(Duration::from_millis(5_500)).await;
            let mut fill = part_fill(shown.lock().unwrap()[0].0, Some(7));
            change(&mut fill);
            trades.lock().unwrap().push(fill.clone());
            // The listing at 30 s fails, so only the trade tells of the fill.
            errors
                .lock()
                .unwrap()
                .entry(Op::OpenOrders)
                .or_default()
                .push_back(VenueError::Network(std::io::Error::other("down")));
            // The stream delivers it late.
            tokio::time::sleep(Duration::from_secs(26)).await;
            fill_tx.send(fill).unwrap();
            tokio::time::sleep(Duration::from_secs(3)).await;
            tx.send(true).unwrap();
        };
        tokio::join!(run, fills);
        shown
            .lock()
            .unwrap()
            .iter()
            .map(|(_, size)| *size)
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_fill_the_stream_missed_shrinks_the_mirrored_order_once() {
        let sizes = replayed_then_streamed(|_| {}).await;
        assert_eq!(sizes, [Decimal::new(7, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_fill_the_stream_repeats_late_removes_the_order() {
        let sizes = replayed_then_streamed(|fill| {
            fill.size = Size(Decimal::ONE);
            fill.is_full = true;
        })
        .await;
        assert!(sizes.is_empty(), "still resting: {sizes:?}");
    }

    pub(crate) fn book_event(ts: u64) -> MarketEvent {
        let level = |price: i64| Level {
            price: Price(Decimal::from(price)),
            size: Size(Decimal::ONE),
        };
        MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: make_symbol(),
                bids: vec![level(100)],
                asks: vec![level(101)],
                ts: Timestamp(ts),
            },
        }
    }

    #[tokio::test]
    async fn a_failed_cancel_all_lets_only_the_close_through() {
        let venue = MockVenue::finite(vec![book_event(1_000)]);
        venue.fail(
            Op::CancelAll,
            VenueError::Network(std::io::Error::other("down")),
        );
        let log = run_live(venue).await;
        assert!(
            matches!(
                log.as_slice(),
                [Call::CancelAll, Call::Quote(close)] if close.reduce_only
            ),
            "{log:?}"
        );
    }

    #[tokio::test]
    async fn no_new_order_follows_a_failed_startup_cancel_all() {
        let venue = MockVenue::finite(vec![book_event(1_000), book_event(2_000)]);
        venue.resting.lock().unwrap().push(OpenOrder {
            id: QuoteId::new(),
            symbol: make_symbol(),
            side: Side::Bid,
            price: Price(Decimal::from(90)),
            size: Size(Decimal::ONE),
        });
        venue.fail(
            Op::CancelAll,
            VenueError::Network(std::io::Error::other("down")),
        );
        let log = run_live(venue).await;
        assert!(
            log.iter()
                .all(|call| !matches!(call, Call::Quote(q) if !q.reduce_only)),
            "{log:?}"
        );
        assert!(matches!(log.first(), Some(Call::CancelAll)), "{log:?}");
    }

    #[tokio::test]
    async fn the_post_fill_path_withholds_quotes_after_a_failed_cancel_all() {
        let venue = MockVenue::finite(Vec::new());
        venue.fail(
            Op::CancelAll,
            VenueError::Network(std::io::Error::other("down")),
        );
        let symbol = make_symbol();
        let flat = Position {
            symbol: symbol.clone(),
            size: SignedSize(Decimal::ZERO),
            avg_entry: Price(Decimal::ZERO),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let entry = tikr_strategy::Action::Quote(QuoteIntent {
            symbol: symbol.clone(),
            side: Side::Bid,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::ONE),
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        });
        dispatch_post_fill_actions(
            vec![tikr_strategy::Action::CancelAll, entry],
            &venue,
            &mut fill_sim(),
            &symbol,
            Timestamp(1_000),
            &flat,
            &empty_snapshot(&symbol),
            true,
            &mut LiveDispatch::new(),
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ZERO,
            None,
        )
        .await;
        let log = venue.log.lock().unwrap();
        assert!(matches!(log.as_slice(), [Call::CancelAll]), "{log:?}");
    }

    #[tokio::test]
    async fn post_fill_non_transient_error_sets_side_fails_last() {
        /// Venue whose batch_quote always returns a non-transient error.
        struct FailQuoteVenue;

        #[async_trait]
        impl Venue for FailQuoteVenue {
            fn id(&self) -> &str {
                "fail"
            }
            async fn snapshot(&self, _: &Symbol) -> Result<Snapshot, VenueError> {
                unimplemented!()
            }
            async fn subscribe(
                &self,
                _: &Symbol,
            ) -> Result<BoxStream<'_, MarketEvent>, VenueError> {
                unimplemented!()
            }
            async fn quote(&self, _: QuoteIntent) -> Result<QuoteId, VenueError> {
                Err(VenueError::Rejected {
                    reason: "non-transient test error".into(),
                })
            }
            async fn requote(
                &self,
                _: QuoteId,
                _: QuoteIntent,
                _: Option<Size>,
            ) -> Result<(), VenueError> {
                Ok(())
            }
            async fn cancel(&self, _: QuoteId) -> Result<(), VenueError> {
                Ok(())
            }
            async fn cancel_all(&self, _: &Symbol) -> Result<(), VenueError> {
                Ok(())
            }
            async fn position(&self, _: &Symbol) -> Result<Position, VenueError> {
                unimplemented!()
            }
        }

        let symbol = Symbol {
            base: Asset::new("BTC"),
            quote: Asset::new("USDC"),
            venue: VenueId::new("test"),
            kind: MarketKind::Perp,
        };
        let mut live = LiveDispatch::new();
        let mut fill_sim = fill_sim();

        // One bid quote — batch_quote returns Rejected (non-transient).
        let actions = vec![tikr_strategy::Action::Quote(QuoteIntent {
            symbol: symbol.clone(),
            side: Side::Bid,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::ONE),
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        })];

        let pos = Position {
            symbol: symbol.clone(),
            size: SignedSize(Decimal::ZERO),
            avg_entry: Price(Decimal::ZERO),
            realized_pnl: Notional(Decimal::ZERO),
        };
        let book = Snapshot {
            symbol: symbol.clone(),
            bids: vec![],
            asks: vec![],
            ts: Timestamp(0),
        };

        dispatch_post_fill_actions(
            actions,
            &FailQuoteVenue,
            &mut fill_sim,
            &symbol,
            Timestamp(1000),
            &pos,
            &book,
            true,
            &mut live,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::ZERO,
            None,
        )
        .await;

        // Regression: post-fill non-transient error MUST record side_fails_last
        // so SIDE_FAILS_RESET_AFTER can clear the lockout.
        let key = symbol.base.0.to_string();
        assert!(
            live.side_fails_last.contains_key(&key),
            "post-fill non-transient error must set side_fails_last"
        );
        let &(bid_fails, ask_fails) = live.side_fails.get(&key).unwrap();
        assert_eq!(bid_fails, 1, "bid failure counter must increment");
        assert_eq!(ask_fails, 0, "ask failures must remain 0");
    }

    #[test]
    fn record_side_failure_accumulates_max_and_expires_via_time() {
        // Pure-unit regression: post-fill failures increment side_fails AND set
        // side_fails_last so the time-based reset (in the main dispatch) can
        // clear the lockout after SIDE_FAILS_RESET_AFTER.
        let mut state = (0u32, 0u32);
        let mut fails_last: HashMap<String, Instant> = HashMap::new();
        let key = "TEST";

        for _ in 0..MAX_FAILS_PER_SIDE {
            record_side_failure(Side::Bid, &mut state, &mut fails_last, key);
        }
        assert_eq!(state.0, MAX_FAILS_PER_SIDE, "bid must reach max");
        assert_eq!(state.1, 0, "ask must stay 0");
        assert!(
            fails_last.contains_key(key),
            "record_side_failure must set side_fails_last"
        );

        // Simulate time passing past SIDE_FAILS_RESET_AFTER.
        let stale = Instant::now() - SIDE_FAILS_RESET_AFTER - Duration::from_secs(1);
        fails_last.insert(key.to_string(), stale);

        // Verifies the main dispatch path's time-based clearing condition.
        assert!(
            fails_last
                .get(key)
                .is_some_and(|last| last.elapsed() >= SIDE_FAILS_RESET_AFTER),
            "stale side_fails_last must trip the reset condition"
        );
    }
}
