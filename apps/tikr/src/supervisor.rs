//! Auto-restart supervisor for bots. One supervisor task per bot.
//!
//! Wraps `spawn_bot` in a loop: when the underlying JoinHandle resolves
//! (either clean shutdown or crash), the supervisor decides whether to
//! restart with exponential backoff or stay down (if global shutdown
//! requested).
//!
//! A flat bot is not started before the account has been read. One with a
//! position is, so that its exits and stops go out.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{
    Context as _,
    Result,
};
use rust_decimal::Decimal;
use tikr_binance::BinanceClient;
use tikr_core::Position;
use tikr_paper::{
    BotHandle,
    CANCEL_BUDGET,
    InventoryBoostConfig,
    OwnOrders,
    PaperReport,
    PositionCap,
    close_at_market,
};
use tikr_venue::Venue;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{
    Instrument,
    error,
    info,
    warn,
};

use crate::build::to_spec;
use crate::config::BotConfig;
use crate::state::{
    BotStatus,
    SharedBotState,
};
use crate::venue;

/// How long a bot gets to stop before it is aborted.
const BOT_STOP_WAIT: Duration = Duration::from_secs(5);

/// The longest a supervisor takes to stop its bot and cancel its orders.
pub(crate) const STOP_BUDGET: Duration = BOT_STOP_WAIT
    .saturating_add(CANCEL_BUDGET)
    .saturating_add(Duration::from_secs(1));

/// How often a flat bot that waits for the account looks for a position.
const POSITION_RECHECK: Duration = Duration::from_secs(30);

/// Inputs needed to (re)build a bot incarnation.
pub struct SupervisorCtx {
    /// User-supplied bot config (parsed from TOML).
    pub cfg: BotConfig,
    /// Account environment.
    pub env: tikr_binance::BinanceEnv,
    /// API key string (shared across bots).
    pub api_key: String,
    /// Key material (Arc shared across bots).
    pub key_material: Arc<tikr_binance::BinanceKeyMaterial>,
    /// Base on-disk state directory; per-bot subdirs hang off this.
    pub base_state_dir: std::path::PathBuf,
    /// Per-symbol Binance leverage, sent at venue build time.
    pub leverage: u32,
    /// Optional account-level inventory-aware order-size boost, forwarded to
    /// every bot's `RunnerConfig`. `None` = disabled.
    pub inventory_boost: Option<InventoryBoostConfig>,
    /// Live per-bot notional updates from the account balance poller.
    pub notional_rx: watch::Receiver<Decimal>,
    /// Live per-bot position-cap updates from the account balance poller.
    /// Recomputed every 5s alongside `notional_rx` so the strategy's
    /// `max_position_usdt` tracks compounded wallet growth, not just
    /// per-order size. [`PositionCap::Unread`] until the first poll.
    pub max_position_rx: watch::Receiver<PositionCap>,
    /// Live account wallet balance from the poller — drives the take-profit
    /// threshold (`take_profit_pct` of this).
    pub wallet_rx: watch::Receiver<Decimal>,
    /// Take-profit threshold as a percent of wallet (`0` = disabled). When a
    /// bot's unrealized P&L exceeds this, the runner rests a reduce-only maker
    /// limit to lock in half the bag.
    pub take_profit_pct: Decimal,
    /// Account-level bagger (inventory-risk flatten), built from the
    /// `[account.bagger]` TOML table. Off when no mechanism is enabled.
    pub bagger: tikr_paper::bagger::BaggerConfig,
    /// Live BNBUSDT mid; user-stream parser uses this to convert BNB
    /// commissions → USDT-equivalent fee_quote. When BNB-fee mode is
    /// off (or autodetect fails), this stays at ZERO and the parser
    /// keeps the raw commission. Always provided so the supervisor
    /// doesn't need conditional plumbing.
    pub bnb_price_rx: watch::Receiver<Decimal>,
    /// When `true`, the first bot starts on a cleared symbol: orders cancelled
    /// and the position closed. A respawn never closes it. Either way a bot
    /// starts from the position the venue holds. `false` (default for `tikr`
    /// CLI) resumes the live state, for fast code-change / restart cycles
    /// without churning positions.
    pub clear_on_start: bool,
}

/// Spawn the supervisor for a single bot. Returns the supervisor's join
/// handle (resolves when global shutdown fires).
pub fn spawn_supervisor(
    ctx: SupervisorCtx,
    shared_state: SharedBotState,
    global_shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let symbol_str = ctx.cfg.symbol.clone();
    let span = tracing::info_span!("bot", symbol = %symbol_str);
    let reset = ctx.clear_on_start;
    let ctx = Arc::new(ctx);
    let (state, stop) = (shared_state.clone(), global_shutdown.clone());
    let spawn = move |reset| {
        let (ctx, state, stop) = (Arc::clone(&ctx), state.clone(), stop.clone());
        async move { run_once(&ctx, reset, &state, stop).await }
    };
    let supervisor = supervise(symbol_str, shared_state, global_shutdown, reset, spawn);
    tokio::spawn(supervisor.instrument(span))
}

/// Keep `symbol_str`'s bot, built by `spawn`, running until global shutdown.
/// With `reset`, `spawn` is told to clear the symbol until it has built a bot,
/// and never after: a respawn must not close what that bot holds.
async fn supervise<V, F, Fut>(
    symbol_str: String,
    shared_state: SharedBotState,
    mut global_shutdown: watch::Receiver<bool>,
    mut reset: bool,
    mut spawn: F,
) where
    V: Venue,
    F: FnMut(bool) -> Fut,
    Fut: Future<Output = Result<SpawnedBot<V>>>,
{
    let mut attempt: u32 = 0;
    // The last bot's venue and orders, for what its end left behind.
    let mut last = None;
    loop {
        if *global_shutdown.borrow() {
            info!("global shutdown observed before respawn — exiting supervisor");
            break;
        }

        // Account-wide rate-limit gate: if ANY component (another bot's
        // spawn, discovery, BNB refill, account poll) hit a venue
        // RateLimited, hold off here too — Binance limits are
        // per-account, so spawning into an active ban just extends it.
        let gate_ms = shared_state.rate_limit_remaining_ms();
        if gate_ms > 0 {
            warn!(
                wait_ms = gate_ms,
                "account rate-limited — holding spawn until the gate clears"
            );
            shared_state.set_status(
                &symbol_str,
                BotStatus::Restarting(format!("rate-limited {}s", gate_ms / 1000)),
            );
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(gate_ms)) => {}
                _ = global_shutdown.changed() => {
                    if *global_shutdown.borrow() { break; }
                }
            }
            continue;
        }

        shared_state.set_status(&symbol_str, BotStatus::Starting);

        // Honored rate-limit respawn floor (ms): set when a spawn fails
        // with a venue RateLimited so we wait out `retry_after` instead
        // of the (shorter) exponential backoff, which would just re-hit
        // the limit.
        let mut rate_limit_delay_ms: Option<u64> = None;
        let handle_result = spawn(reset).await;
        match handle_result {
            Ok(SpawnedBot {
                handle,
                us_shutdown_tx,
                price_decimals,
                symbol,
                own,
                canceller,
            }) => {
                reset = false;
                // Backoff is reset only after the bot proves it's
                // actually healthy (see below) — NOT just because it
                // spawned. A bot that spawns and crashes within
                // MIN_HEALTHY_UPTIME must keep growing the backoff,
                // or a crash-loop hammers the venue at a constant
                // ~1s cadence forever.
                let spawn_time = std::time::Instant::now();
                if let Some(d) = price_decimals {
                    shared_state.set_price_decimals(&symbol_str, d);
                }
                shared_state.attach_handle(&symbol_str, &handle);
                shared_state.watch_orders(&symbol_str, own.clone());
                let shutdown_tx = handle.shutdown_tx.clone();
                let mut join = handle.join;
                // Wait for either the bot to finish OR global shutdown.
                loop {
                    tokio::select! {
                        res = &mut join => {
                            match res {
                                Ok(report) => {
                                    info!(
                                        realized = %report.realized.0,
                                        unrealized = %report.unrealized.0,
                                        fees = %report.fees.0,
                                        funding = %report.funding.0,
                                        net = %report.net.0,
                                        fills = report.fills_emitted,
                                        "bot ended cleanly"
                                    );
                                    shared_state.set_final(&symbol_str, report.clone());
                                    shared_state.set_status(&symbol_str, BotStatus::Crashed("clean exit".into()));
                                }
                                Err(e) => {
                                    warn!("bot task join error: {e}");
                                    shared_state.set_status(&symbol_str, BotStatus::Crashed(format!("join error: {e}")));
                                }
                            }
                            // Bot is done — tell its dedicated user-stream
                            // tasks (keepalive + WS pump) to wind down so
                            // they don't outlive this incarnation.
                            let _ = us_shutdown_tx.send(true);
                            // Ended by itself, or panicked: the respawn
                            // may be long in coming.
                            cancel_left(&canceller, &symbol, &own).await;
                            break;
                        }
                        _ = global_shutdown.changed() => {
                            if *global_shutdown.borrow() {
                                info!("global shutdown — stopping bot");
                                let _ = shutdown_tx.send(true);
                                stop_and_cancel(&mut join, &canceller, &symbol, &own).await;
                                if let Some(position) = own.unprotected() {
                                    warn!("{position}");
                                }
                                let _ = us_shutdown_tx.send(true);
                                return;
                            }
                        }
                    }
                }
                last = Some((canceller, symbol, own));
                // Only forgive prior crash-loop backoff once the bot has
                // proven itself healthy for a minimum uptime — otherwise
                // a spawn-then-immediately-crash cycle would reset to a
                // ~1s backoff every time and hammer the venue REST API.
                // Below the threshold, `attempt` is left untouched so the
                // saturating_add below keeps growing it.
                const MIN_HEALTHY_UPTIME: Duration = Duration::from_secs(60);
                if spawn_time.elapsed() >= MIN_HEALTHY_UPTIME {
                    attempt = 0;
                }
            }
            Err(e) => {
                // A stop ends the wait for the account with an error.
                if *global_shutdown.borrow() {
                    break;
                }
                warn!("bot spawn failed: {e:#}");
                // Find a venue RateLimited anywhere in the error chain.
                rate_limit_delay_ms =
                    e.chain()
                        .find_map(|c| match c.downcast_ref::<tikr_venue::VenueError>() {
                            Some(tikr_venue::VenueError::RateLimited { retry_after_ms }) => {
                                Some(*retry_after_ms)
                            }
                            _ => None,
                        });
                // Publish to the account-wide gate so every OTHER bot's
                // supervisor (and the pollers) also waits this out.
                if let Some(ms) = rate_limit_delay_ms {
                    shared_state.note_rate_limit(ms);
                }
                shared_state.set_status(&symbol_str, BotStatus::Crashed(format!("spawn: {e}")));
            }
        }

        // Exponential backoff: 2^attempt seconds, capped at 60. If the
        // spawn was rate limited, honor `retry_after` as a floor (capped
        // at `MAX_RETRY_AFTER`) so we don't respawn into the same
        // active limit.
        let backoff = (1u64 << attempt.min(6)).min(60);
        let delay = match rate_limit_delay_ms {
            Some(ms) => backoff.max((ms / 1000).clamp(1, MAX_RETRY_AFTER.as_secs())),
            None => backoff,
        };
        warn!(delay_secs = delay, "respawning bot in {delay}s");
        shared_state.set_status(&symbol_str, BotStatus::Restarting(format!("in {delay}s")));
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(delay)) => {}
            _ = global_shutdown.changed() => {
                if *global_shutdown.borrow() {
                    break;
                }
            }
        }
        attempt = attempt.saturating_add(1);
    }
    // Stopped between two bots: what the last one left is tried once more.
    if let Some((canceller, symbol, own)) = &last {
        cancel_left(canceller, symbol, own).await;
    }
}

/// A bot + the shutdown sender for its dedicated user-stream tasks.
///
/// `us_shutdown_tx` is the per-incarnation watch sender that signals the
/// keepalive + WS pump tasks spawned by `subscribe_user_data_stream` to
/// exit. The supervisor fires it after the bot's join resolves (success
/// OR crash) so those tasks don't outlive the bot.
struct SpawnedBot<V = BinanceClient> {
    handle: BotHandle,
    us_shutdown_tx: watch::Sender<bool>,
    /// Price decimal places from the venue tick size, for coin-precision
    /// rendering in the TUI. `None` if the venue had no tick for the symbol.
    price_decimals: Option<u32>,
    symbol: tikr_core::Symbol,
    /// The bot's orders that a stop has to cancel.
    own: OwnOrders,
    /// A clone of the bot's venue, which can cancel what that placed.
    canceller: V,
}

/// Cancel what a bot that has stopped left, and log what may be left still.
async fn cancel_left<V: Venue>(venue: &V, symbol: &tikr_core::Symbol, own: &OwnOrders) {
    own.cancel(venue, symbol).await;
    for line in own.left_open() {
        error!("{line}");
    }
}

/// Wait for a bot that was told to stop, abort one that does not, and only then
/// cancel its orders: none of them can follow the cancel.
async fn stop_and_cancel<V: Venue>(
    join: &mut JoinHandle<PaperReport>,
    venue: &V,
    symbol: &tikr_core::Symbol,
    own: &OwnOrders,
) {
    // A bare timeout that elapses merely drops the JoinHandle, which DETACHES
    // the task — it keeps running and can re-quote / re-open a position after
    // rampage flattens it. Abort + reap on timeout so the task cannot outlive
    // the supervisor.
    if tokio::time::timeout(BOT_STOP_WAIT, &mut *join)
        .await
        .is_err()
    {
        warn!(
            "bot did not stop within 5s — aborting task to prevent a zombie re-quoting after shutdown"
        );
        join.abort();
        let _ = join.await;
    }
    cancel_left(venue, symbol, own).await;
}

/// Decimal places implied by a price tick size (e.g. `0.0001` → 4, `1` → 0).
fn decimals_from_tick(tick: tikr_core::Decimal) -> u32 {
    tick.normalize().scale()
}

/// Clear `symbol` for a new bot, `subscribe` to its fills, and read the
/// position it starts from, `None` when flat. With `reset` the orders are
/// cancelled and the position is closed, as `--clear` asks; without it only the
/// orders are cancelled. The position is read either way, as a close can fail.
///
/// # Errors
///
/// When `subscribe` fails, or the position cannot be read: a bot must not start
/// as if flat.
async fn ready_symbol<V, T, Fut>(
    venue: &V,
    symbol: &tikr_core::Symbol,
    reset: bool,
    min_notional: Option<Decimal>,
    subscribe: impl FnOnce() -> Fut,
) -> Result<(T, Option<Position>)>
where
    V: Venue,
    Fut: Future<Output = Result<T>>,
{
    if reset {
        info!("startup reset (cancel + flatten) — --clear was set");
        if !reset_symbol_state(venue, symbol, min_notional).await {
            warn!("startup reset failed — the bot starts from what is left");
        }
    } else {
        // Always cancel pre-existing open orders even when resuming —
        // the strategy boots with an empty resting tracker and would
        // otherwise leave orphans on the venue forever (no Cancel ever
        // issued for orders it doesn't know about). Position is left
        // intact; only resting orders are wiped.
        info!("resuming live state — cancel-all orphan orders, position preserved");
        if let Err(e) = venue.cancel_all(symbol).await {
            warn!(error = ?e, "startup cancel_all failed (continuing)");
        }
    }

    // Subscribed after the reset, whose fills are not the bot's, and before the
    // position is read, so that no later fill is missed.
    info!("subscribing user data stream");
    let stream = subscribe().await?;
    // Without the position the strategy would think it flat while the venue
    // holds inventory, over-quote, and its `max_position_usdt` cap would not
    // engage.
    let position = venue.position(symbol).await.context(
        "position lookup failed: the position is unmanaged and its exits were just cancelled",
    )?;
    Ok((
        stream,
        (position.size.0 != Decimal::ZERO).then_some(position),
    ))
}

/// [`ready_symbol`], for a flat symbol only once the account has been read: a
/// flat bot has nothing to manage, and without a cap it may place nothing. With
/// a position it returns at once, so that the exits and stops go out, and the
/// runner holds back what would add to it. `waiting` is called before a wait,
/// whose looks for a position keep to the rate limit in `shared_state`.
///
/// # Errors
///
/// As [`ready_symbol`]; when `stop` says so during the wait; and when nothing
/// is left to read the account.
#[expect(clippy::too_many_arguments, reason = "the parts of one start")]
async fn ready_bot<V, T, Fut>(
    venue: &V,
    symbol: &tikr_core::Symbol,
    reset: bool,
    min_notional: Option<Decimal>,
    account: &mut watch::Receiver<PositionCap>,
    stop: &mut watch::Receiver<bool>,
    shared_state: &SharedBotState,
    waiting: impl FnOnce(),
    mut subscribe: impl FnMut() -> Fut,
) -> Result<(T, Option<Position>)>
where
    V: Venue,
    Fut: Future<Output = Result<T>>,
{
    let ready = ready_symbol(venue, symbol, reset, min_notional, &mut subscribe).await?;
    if ready.1.is_some() || *account.borrow() != PositionCap::Unread {
        return Ok(ready);
    }
    // Not kept over the wait, in which the stream could drop.
    drop(ready);
    waiting();
    loop {
        // Each block lets go of the channel's lock before anything is awaited.
        let read = async {
            account
                .wait_for(|cap| *cap != PositionCap::Unread)
                .await
                .map(|_| ())
        };
        let stopped = async {
            let _ = stop.wait_for(|stop| *stop).await;
        };
        tokio::select! {
            outcome = read => {
                outcome.context("nothing is left to read the account")?;
                break;
            }
            () = stopped => anyhow::bail!("stopped while waiting for the account"),
            () = tokio::time::sleep(POSITION_RECHECK) => {}
        }
        if shared_state.rate_limit_remaining_ms() > 0 {
            continue;
        }
        // One opened meanwhile must not wait for its stop.
        match venue.position(symbol).await {
            Ok(position) if position.size.0 != Decimal::ZERO => break,
            Ok(_) => {}
            Err(e) => {
                if let tikr_venue::VenueError::RateLimited { retry_after_ms } = &e {
                    shared_state.note_rate_limit(*retry_after_ms);
                }
                warn!(error = ?e, "position lookup failed while waiting");
            }
        }
    }
    ready_symbol(venue, symbol, false, min_notional, subscribe).await
}

/// One spawn cycle: build venue, clear the symbol, subscribe fills, spawn bot.
async fn run_once(
    ctx: &SupervisorCtx,
    reset: bool,
    shared_state: &SharedBotState,
    mut stop: watch::Receiver<bool>,
) -> Result<SpawnedBot> {
    let symbol = venue::perp_symbol(&ctx.cfg.symbol);

    info!("building venue for runner");
    let venue_for_run = venue::build_venue(
        ctx.env,
        &ctx.api_key,
        &ctx.key_material,
        &symbol,
        ctx.leverage,
    )
    .await?;

    let min_notional = venue_for_run.min_notional(&symbol);
    let ((fill_rx, us_shutdown_tx), position) = ready_bot(
        &venue_for_run,
        &symbol,
        reset,
        min_notional,
        &mut ctx.max_position_rx.clone(),
        &mut stop,
        shared_state,
        || {
            warn!("flat, and the account is not read yet — placing nothing until it is");
            shared_state.set_status(&ctx.cfg.symbol, BotStatus::Waiting);
        },
        // Dropping the sender ends the stream's tasks.
        || {
            let (us_shutdown_tx, us_shutdown_rx) = watch::channel(false);
            let subscribed = venue::subscribe_fills(
                ctx.env,
                &ctx.api_key,
                ctx.key_material.clone(),
                &symbol,
                us_shutdown_rx,
                Some(ctx.bnb_price_rx.clone()),
            );
            async move { Ok::<_, anyhow::Error>((subscribed.await?, us_shutdown_tx)) }
        },
    )
    .await?;

    // Zero and no cap for a bot with a position that starts before the account
    // is read: the runner updates both.
    let default_notional = *ctx.notional_rx.borrow();
    let max_pos_default = ctx
        .max_position_rx
        .borrow()
        .limit()
        .unwrap_or(Decimal::ZERO);
    let mut spec = to_spec(
        &ctx.cfg,
        symbol.clone(),
        &venue_for_run,
        &ctx.base_state_dir,
        default_notional,
        Some(ctx.notional_rx.clone()),
        Some(ctx.max_position_rx.clone()),
        max_pos_default,
        ctx.inventory_boost,
        Some(ctx.wallet_rx.clone()),
        ctx.take_profit_pct,
        ctx.bagger,
    )?;

    if let Some(position) = &position {
        info!(
            size = %position.size.0,
            entry = %position.avg_entry.0,
            "seeding tracker from the venue's position"
        );
    }
    spec.runner_config.seed_position = position;

    info!(strategy = %spec.strategy.label(), default_notional = %default_notional, "spawning bot");
    // LiqFade needs the `@forceOrder` mainnet stream. For other
    // strategies the channel is unused, so we only subscribe when the
    // strategy is liq-fade AND env is futures-mainnet (testnet returns
    // an error from `subscribe_liq_fade`).
    let external_liqs = if spec.strategy.label() == "liq-fade"
        && ctx.env == tikr_binance::BinanceEnv::FuturesMainnet
    {
        let raw_symbol = format!(
            "{}{}",
            spec.symbol.base.0.as_ref(),
            spec.symbol.quote.0.as_ref()
        )
        .to_uppercase();
        match tikr_binance::liquidation_stream::subscribe_liq_fade(ctx.env, raw_symbol.clone())
            .await
        {
            Ok(rx) => {
                info!(symbol = %raw_symbol, "subscribed @forceOrder for LiqFade");
                Some(rx)
            }
            Err(e) => {
                tracing::warn!(error = %e, "subscribe_liq_fade failed — LiqFade will see no liqs");
                None
            }
        }
    } else {
        None
    };
    // Capture the coin's price precision before the venue is moved into the bot.
    let price_decimals = venue_for_run.tick_size(&symbol).map(decimals_from_tick);
    let own = OwnOrders::default();
    spec.runner_config.own_orders = own.clone();
    let canceller = venue_for_run.clone();
    let handle = tikr_paper::spawn_bot(spec, venue_for_run, Some(fill_rx), external_liqs);
    Ok(SpawnedBot {
        handle,
        us_shutdown_tx,
        price_decimals,
        symbol,
        own,
        canceller,
    })
}

/// Cancel resting orders and close any open position for `symbol`, one under
/// `min_notional` at market. Returns `true` only when the position is confirmed
/// flat (or was already flat) afterward; `false` if a cancel/close step failed
/// and the position may still be open — callers MUST NOT treat the symbol as
/// safely retired when this returns `false` (see `flatten_symbols` in
/// rampage.rs).
pub(crate) async fn reset_symbol_state<V: Venue>(
    venue: &V,
    symbol: &tikr_core::Symbol,
    min_notional: Option<Decimal>,
) -> bool {
    use rust_decimal::Decimal;
    use tikr_core::{
        Side,
        Size,
    };
    use tracing::info;

    let mut ok = true;
    if let Err(e) = venue.cancel_all(symbol).await {
        warn!(error = ?e, "cancel_all failed (continuing)");
        ok = false;
    }
    match venue.position(symbol).await {
        Ok(pos) if pos.size.0 != Decimal::ZERO => {
            let qty = pos.size.0.abs();
            let close_side = if pos.size.0 > Decimal::ZERO {
                Side::Ask
            } else {
                Side::Bid
            };
            let notional_approx = qty * pos.avg_entry.0;
            let avg_entry_known = pos.avg_entry.0 > Decimal::ZERO;
            if let Some(min_n) = min_notional
                && avg_entry_known
                && notional_approx < min_n
            {
                // Dust (below minNotional). Not worth a limit order and a
                // 10 s wait: close it with a reduce-only MARKET order, which
                // is exempt from the minNotional filter. Leaving it (the old
                // behavior) orphaned dust on the account when the bot rotated
                // out.
                info!(
                    qty = %qty,
                    entry = %pos.avg_entry.0,
                    notional = %notional_approx,
                    min_notional = %min_n,
                    "flattening dust position below minNotional via reduce-only market"
                );
                return close_position(venue, symbol, close_side, Size(qty)).await && ok;
            }
            if !flatten_with_limit_fallback(venue, symbol, close_side, Size(qty)).await {
                ok = false;
            }
        }
        Ok(_) => {}
        Err(e) => {
            warn!(error = ?e, "venue.position failed");
            ok = false;
        }
    }
    ok
}

/// The longest a venue's `Retry-After` is waited out.
const MAX_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(600);

/// Tries of a market close before it is given up.
const CLOSE_ATTEMPTS: u32 = 3;

/// Wait between those tries, unless the venue asks for longer.
const CLOSE_RETRY: std::time::Duration = std::time::Duration::from_secs(2);

/// Close with a reduce-only market order, trying a few times. Returns `false`
/// if the position may still be open.
async fn close_position<V: Venue>(
    venue: &V,
    symbol: &tikr_core::Symbol,
    side: tikr_core::Side,
    qty: tikr_core::Size,
) -> bool {
    for attempt in 1..=CLOSE_ATTEMPTS {
        let (_, result) = close_at_market(venue, symbol, side, qty).await;
        let Err(e) = result else {
            return true;
        };
        error!(error = ?e, qty = %qty.0, attempt, "market close FAILED — position left open");
        if attempt < CLOSE_ATTEMPTS {
            let wait = match e {
                tikr_venue::VenueError::RateLimited { retry_after_ms } => {
                    let asked = std::time::Duration::from_millis(retry_after_ms);
                    CLOSE_RETRY.max(asked.min(MAX_RETRY_AFTER))
                }
                _ => CLOSE_RETRY,
            };
            tokio::time::sleep(wait).await;
        }
    }
    false
}

/// Try to close with a limit order at mid; fall back to market after 10s.
/// Returns `true` only if the position is confirmed closed (or the close
/// order was accepted without a follow-up failure); `false` if any close
/// attempt errored and the position may still be open.
async fn flatten_with_limit_fallback<V: Venue>(
    venue: &V,
    symbol: &tikr_core::Symbol,
    side: tikr_core::Side,
    qty: tikr_core::Size,
) -> bool {
    use std::time::Duration;
    use tikr_core::{
        Price,
        QuoteKind,
        Size,
        TimeInForce,
    };
    use tikr_venue::{
        QuoteIntent,
        VenueError,
    };
    use tracing::info;

    let limit_price = match venue.snapshot(symbol).await {
        Ok(snap) => {
            let bid = snap
                .bids
                .first()
                .map(|l| l.price.0)
                .unwrap_or(Decimal::ZERO);
            let ask = snap
                .asks
                .first()
                .map(|l| l.price.0)
                .unwrap_or(Decimal::ZERO);
            if bid <= Decimal::ZERO || ask <= Decimal::ZERO || ask <= bid {
                info!("invalid book for limit close, using market order");
                return close_position(venue, symbol, side, qty).await;
            }
            // Use mid price — aggressive enough to likely fill within 10s
            Price((bid + ask) / Decimal::from(2))
        }
        Err(e) => {
            warn!(error = ?e, "snapshot failed for limit close, using market order");
            return close_position(venue, symbol, side, qty).await;
        }
    };

    info!(
        symbol = %tikr_venue::Venue::id(venue),
        side = ?side,
        qty = %qty.0,
        price = %limit_price.0,
        "flattening with limit order at mid"
    );

    let intent = QuoteIntent {
        symbol: symbol.clone(),
        side,
        price: limit_price,
        size: qty,
        tif: TimeInForce::GTC,
        kind: QuoteKind::Point,
        reduce_only: true,
    };

    match venue.quote(intent).await {
        // With no answer the limit may rest: it gets its time, and is then
        // cancelled, like one that does.
        Ok(_) | Err(VenueError::Unknown { .. }) => {
            tokio::time::sleep(Duration::from_secs(10)).await;

            match venue.position(symbol).await {
                Ok(new_pos) if new_pos.size.0.abs() > Decimal::ZERO => {
                    let remaining = new_pos.size.0.abs();
                    info!(
                        remaining = %remaining,
                        "limit close did not fully fill in 10s, using market order for remainder"
                    );
                    // The close goes out either way: it is reduce-only, and
                    // cancels the limit itself if the venue refuses it.
                    if let Err(e) = venue.cancel_all(symbol).await {
                        warn!(error = ?e, "cancel_all of the limit close failed");
                    }
                    close_position(venue, symbol, side, Size(remaining)).await
                }
                Ok(_) => {
                    info!("limit close fully filled");
                    true
                }
                Err(e) => {
                    warn!(error = ?e, "position check after limit close failed");
                    false
                }
            }
        }
        Err(e) => {
            warn!(error = ?e, "limit close failed, falling back to market order");
            close_position(venue, symbol, side, qty).await
        }
    }
}

#[cfg(test)]
mod tests;
