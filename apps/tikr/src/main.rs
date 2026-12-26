//! tikr — multi-bot live trading orchestrator.
//!
//! ```bash
//! tikr                  # auto-discover config, launch TUI
//! tikr --headless       # same but no TUI (for SSH / CI / smoke tests)
//! tikr --config <path>  # explicit override
//! tikr --check          # validate + exit
//! ```
//!
//! Config discovery (when `--config` is not passed):
//!   1. `./config.toml`                       — cwd, wins if present
//!   2. `$XDG_CONFIG_HOME/tikr/config.toml`   — defaults to `~/.config/tikr/config.toml`

mod bagboy;
mod bnb_refill;
mod build;
mod clear;
mod config;
mod logs;
mod rampage;
mod selection;
mod signals;
mod state;
mod supervisor;
mod theme;
mod tui;
mod venue;

use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tikr_binance::BinanceClient;
use tikr_binance::futs::AssetBalance;
use tikr_paper::PositionCap;
use tikr_venue::Venue;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::logs::LogStore;
use crate::state::{
    ApiAccountSnapshot,
    ApiPositionSnapshot,
    BotStatus,
    BotView,
    SharedBotState,
};
use crate::supervisor::{
    STOP_BUDGET,
    SupervisorCtx,
    spawn_supervisor,
};

/// How long shutdown waits for the bots and their cancels.
const SHUTDOWN_WAIT: std::time::Duration =
    STOP_BUDGET.saturating_add(std::time::Duration::from_secs(2));

/// Write one line about the stop. A terminal that is gone must not end the stop
/// part way, as `eprintln!` would: the Ctrl-C of `tikr | tee` takes `tee` too.
fn tell(out: &mut impl std::io::Write, line: std::fmt::Arguments<'_>) {
    let _ = writeln!(out, "tikr: {line}");
}

#[derive(Parser, Debug)]
#[command(name = "tikr", about = "Multi-bot live trading orchestrator")]
struct Args {
    /// Path to the dashboard config TOML. If omitted, the loader looks
    /// at `./config.toml` first, then `$XDG_CONFIG_HOME/tikr/config.toml`.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Validate the config and exit without spawning bots.
    #[arg(long)]
    check: bool,

    /// Run without a TUI — spawn bots, log to stdout, exit on Ctrl-C.
    /// Useful for SSH sessions, CI/smoke tests, or any place where the
    /// interactive TUI is in the way.
    #[arg(long)]
    headless: bool,

    /// Headless-only: stop after `--minutes` (0 = run until Ctrl-C).
    /// Ignored in TUI mode.
    #[arg(long, default_value_t = 0u32)]
    minutes: u32,

    /// Override [account].order_balance_pct for computed per-order notional.
    /// Per-bot, NOT split: every bot orders this percent of wallet.
    #[arg(long)]
    order_balance_pct: Option<Decimal>,

    /// Override [account].leverage for the POST /fapi/v1/leverage call
    /// applied to each bot's symbol at startup.
    #[arg(long)]
    leverage: Option<u32>,

    /// Start from a clean slate. Cancels every open order and closes every
    /// position on the whole futures account, hand-made ones and symbols
    /// outside the config included, and wipes the session data, which restarts
    /// `bagboy`'s hard cap. Default `false`: the bots resume the live state.
    /// Refused, with nothing touched, on mainnet without
    /// `TIKR_BINANCE_ENABLE_MAINNET=1`.
    #[arg(long, default_value_t = false)]
    clear: bool,
}

/// Resolve the config path using cwd-first → XDG fallback discovery.
///
/// Returns the resolved path (display-able) AND the path that was
/// actually opened, so the TUI can surface the source.
fn resolve_config_path(cli: Option<&std::path::Path>) -> anyhow::Result<PathBuf> {
    if let Some(p) = cli {
        if !p.exists() {
            anyhow::bail!("--config '{}' does not exist", p.display());
        }
        return Ok(p.to_path_buf());
    }
    let cwd = std::path::Path::new("./config.toml");
    if cwd.exists() {
        return Ok(cwd.to_path_buf());
    }
    let xdg = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|h| {
                let mut p = PathBuf::from(h);
                p.push(".config");
                p
            })
        });
    if let Some(mut base) = xdg {
        base.push("tikr");
        base.push("config.toml");
        if base.exists() {
            return Ok(base);
        }
    }
    anyhow::bail!(
        "no config found. searched: ./config.toml, $XDG_CONFIG_HOME/tikr/config.toml \
         (default ~/.config/tikr/config.toml). Pass --config <path> to override."
    )
}

/// Base directory for session/snapshot data, derived automatically from the
/// config file path — no manual `state_dir` configuration. Each distinct
/// config gets its own session dir under the XDG cache:
///
///   `$XDG_CACHE_HOME/tikr/<hash>`   (defaults to `~/.cache/tikr/<hash>`)
///
/// where `<hash>` is a stable hash of the config file's CANONICAL (absolute)
/// path — so the same config launched from any cwd maps to the same session
/// dir, and two different configs never share state. Per-bot subdirs (keyed by
/// symbol) are created under this base by `per_bot_state_dir`.
fn session_state_dir(config_path: &std::path::Path) -> PathBuf {
    // Canonicalize so cwd-relative and absolute spellings of the same file
    // collapse to one session dir; fall back to the raw path if the file can't
    // be canonicalized (shouldn't happen — it was just opened).
    let full = std::fs::canonicalize(config_path).unwrap_or_else(|_| config_path.to_path_buf());

    // FNV-1a over the canonical path's bytes, implemented inline (no new
    // dependency needed for a few lines of arithmetic). Deliberately NOT
    // `std::hash::DefaultHasher` / `RandomState` — their algorithm is
    // explicitly unspecified and CAN change between Rust releases, which
    // would silently remap every existing session dir to a new hash on a
    // toolchain upgrade and orphan all prior session state. FNV-1a is a
    // fixed, tiny, well-known algorithm, so the mapping is stable forever
    // (barring a deliberate, one-time change to this function itself, which
    // has the same one-time migration cost as the bug this replaces).
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut hash: u64 = FNV_OFFSET_BASIS;
    for byte in full.to_string_lossy().as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }

    let mut base = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| {
            let mut p = std::env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_default();
            p.push(".cache");
            p
        });
    base.push("tikr");
    base.push(format!("{hash:016x}"));
    base
}

/// Flatten EVERY open position on the futures account — used by `--clear` for a
/// clean-slate start, including positions on symbols NOT in this config (e.g.
/// left by a prior version / different config). Two passes, each concurrent:
/// PASS 1 cancels ALL open orders account-wide (so nothing can fill mid-flatten
/// and re-open a position — covers order-only symbols too); PASS 2 reduce-only
/// closes every position (dust-safe via `reset_symbol_state`). Every write goes
/// through a `BinanceClient`, which applies the mainnet gate: PASS 1 through
/// `account`. Awaited so it completes BEFORE the account poller records the
/// session start balance — otherwise the realized PnL of the flatten (which can
/// swing the wallet either way) would skew every session-relative stat.
async fn flatten_all_open_positions(
    account: &BinanceClient,
    env: tikr_binance::BinanceEnv,
    api_key: &str,
    key_material: &Arc<tikr_binance::BinanceKeyMaterial>,
    leverage: u32,
) {
    let http = reqwest::Client::new();
    let base_url = env.rest_base_url();

    // PASS 1 — cancel EVERY open order account-wide FIRST, before touching any
    // position. If we closed positions first and cancelled after, a resting
    // order could fill in the gap and re-open a position. Covers symbols that
    // have orders but no position too. Cancels run concurrently.
    match tikr_binance::futs::list_open_order_symbols(&http, base_url, api_key, key_material).await
    {
        Ok(symbols) if !symbols.is_empty() => {
            tracing::info!(
                count = symbols.len(),
                "--clear: cancelling all open orders before flatten"
            );
            let cancels = symbols.into_iter().map(|sym| async move {
                if let Err(e) = account.cancel_all(&venue::perp_symbol(&sym)).await {
                    tracing::warn!(symbol = %sym, error = ?e, "--clear: cancel_all_orders failed");
                }
            });
            futures::future::join_all(cancels).await;
        }
        Ok(_) => {}
        Err(e) => {
            tracing::warn!(error = ?e, "--clear: list open orders failed; proceeding to flatten anyway")
        }
    }

    // PASS 2 — flatten every open position (reduce-only, dust-safe). All orders
    // are already cancelled, so nothing can fill underneath. Runs concurrently.
    let positions = match tikr_binance::futs::list_open_positions(
        &http,
        base_url,
        api_key,
        key_material,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(error = ?e, "--clear: failed to list open positions; skipping flatten");
            return;
        }
    };
    let open: Vec<(String, Decimal)> = positions
        .into_iter()
        .filter(|(_, amt)| *amt != Decimal::ZERO)
        .collect();
    if open.is_empty() {
        tracing::info!("--clear: no open positions to flatten");
        return;
    }
    tracing::info!(
        count = open.len(),
        "--clear: flattening all open positions before recording session start"
    );
    let closes = open.into_iter().map(|(sym, amt)| {
        let key_material = key_material.clone();
        async move {
            let symbol = venue::perp_symbol(&sym);
            match venue::build_venue(env, api_key, &key_material, &symbol, leverage).await {
                Ok(v) => {
                    tracing::info!(symbol = %sym, amount = %amt, "--clear: flatten position");
                    crate::supervisor::reset_symbol_state(&v, &symbol, v.min_notional(&symbol))
                        .await;
                }
                Err(e) => {
                    tracing::warn!(symbol = %sym, error = ?e, "--clear: venue build failed; position left open")
                }
            }
        }
    });
    futures::future::join_all(closes).await;
}

/// Derive the wallet-aware active-bot count and per-bot order notional.
///
/// Auto-scale ON: the bot count is margin-gated —
/// `N = clamp(floor(wallet / min_bot_capital), 1, top_n)` — and each bot orders
/// `(wallet / N) × order_balance_pct`, so the N bots together commit ≈ the same
/// `wallet × pct` total regardless of N (the safety invariant). As the wallet
/// grows it fills bots up to `top_n` first, then grows per-bot order size.
///
/// Auto-scale OFF (legacy): `N = top_n` and every bot orders `wallet × pct`.
///
/// The returned notional is PRE-floor — the venue min-notional clamp is applied
/// downstream at order placement.
fn auto_scale_plan(
    wallet: Decimal,
    min_bot_capital: Decimal,
    top_n: u32,
    order_balance_pct: Decimal,
    auto_scale: bool,
    fixed_notional: Option<Decimal>,
) -> (u32, Decimal) {
    let top_n = top_n.max(1);
    let active = if auto_scale && min_bot_capital > Decimal::ZERO {
        (wallet / min_bot_capital)
            .floor()
            .to_u32()
            .unwrap_or(1)
            .clamp(1, top_n)
    } else {
        top_n
    };
    // A configured fixed notional overrides the wallet-relative sizing entirely
    // (the bot COUNT still scales). Avoids the per-balance compounding.
    let notional = match fixed_notional {
        Some(n) if n > Decimal::ZERO => n,
        _ => {
            let sizing_base = if auto_scale {
                wallet / Decimal::from(active.max(1))
            } else {
                wallet
            };
            sizing_base * order_balance_pct / Decimal::from(100)
        }
    };
    (active, notional)
}

struct AccountPollerConfig {
    shared_state: SharedBotState,
    notional_tx: watch::Sender<Decimal>,
    /// [`PositionCap::Unread`] until a poll has read the balances.
    max_position_tx: watch::Sender<PositionCap>,
    wallet_tx: watch::Sender<Decimal>,
    /// Active-bot-count target, derived from the wallet when `auto_scale` is on.
    /// Rampage reads this instead of the static `top_n`. When `auto_scale` is
    /// off it stays pinned at `top_n`.
    active_bots_tx: watch::Sender<u32>,
    /// Wallet-aware auto-scaling (see [`AccountConfig::auto_scale`]).
    auto_scale: bool,
    /// Margin gate: minimum wallet per bot. `N = min(top_n, floor(wallet/this))`.
    min_bot_capital: Decimal,
    /// Bot-count ceiling (rampage `top_n`); also the fixed count when `auto_scale` is off.
    top_n: u32,
    max_position_pct: Decimal,
    env: tikr_binance::BinanceEnv,
    api_key: String,
    key_material: Arc<tikr_binance::BinanceKeyMaterial>,
    symbols: Vec<String>,
    order_balance_pct: Decimal,
    /// Fixed per-order notional from the strategy config (`Some` → overrides the
    /// wallet-relative `order_balance_pct` sizing; bot COUNT still scales).
    fixed_notional: Option<Decimal>,
    /// Margin asset polled for wallet balance + displayed in TUI.
    /// Typically "USDT" for USDT-M perps, "USDC" for USDC-M.
    wallet_asset: String,
    shutdown: watch::Receiver<bool>,
    /// Published price (USDT per BNB) for the user-stream parser to
    /// convert BNB commissions → USDT-equivalent. Set to ZERO when
    /// BNB-pays-fees is disabled on the account.
    bnb_price_tx: watch::Sender<Decimal>,
}

/// Spawn a 10-Hz watcher that reads each bot's LiveSnapshot and pushes
/// `last_bid` as a price-history sample + any new fills as markers.
/// Single source for the TUI price-chart panel — works across tide,
/// SS, bagboy, etc. without touching the runner. Polls at bot-tick rate
/// (100 ms) so chart resolution matches what strategies actually see.
fn spawn_price_history_watcher(
    state: SharedBotState,
    env: tikr_binance::BinanceEnv,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        use std::collections::{
            HashMap,
            HashSet,
        };
        let http = reqwest::Client::new();
        let base_url = env.rest_base_url().to_string();
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Per-symbol last_fill_ts seen, so we only push new fills.
        let mut last_fill_ts: HashMap<String, u64> = HashMap::new();
        // Symbols whose chart history has been backfilled from klines already.
        let mut seeded: HashSet<String> = HashSet::new();
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = shutdown.changed() => if *shutdown.borrow() { return; }
            }
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            for view in state.views() {
                // A rotated-out bot's chart freezes in time — stop feeding it
                // samples / flat candles so it stays as it was at rotation.
                if matches!(view.status, BotStatus::Rotated) {
                    continue;
                }
                // Backfill the candle chart from recent agg trades the first
                // time we see a symbol, so the graph isn't blank on startup.
                if seeded.insert(view.symbol.clone()) {
                    let state = state.clone();
                    let http = http.clone();
                    let base_url = base_url.clone();
                    let symbol = view.symbol.clone();
                    tokio::spawn(async move {
                        // 300s = 5 minutes of 1s candles (paged from aggTrades).
                        match tikr_binance::futs::get_1s_agg_candles(&http, &base_url, &symbol, 300)
                            .await
                        {
                            Ok(candles) if !candles.is_empty() => {
                                state.seed_history(&symbol, &candles);
                            }
                            Ok(_) => {}
                            Err(e) => {
                                tracing::debug!(%symbol, error = %e, "chart candle backfill failed");
                            }
                        }
                    });
                }
                // Sample best_bid (fallback to last_mid).
                let (bid, fill_ts, fill_side, fill_price) = match view.live.as_ref() {
                    Some(s) => (
                        if s.last_bid > Decimal::ZERO {
                            s.last_bid
                        } else {
                            s.last_mid
                        },
                        s.last_fill_ts,
                        s.last_fill_side,
                        s.last_fill_price,
                    ),
                    None => (Decimal::ZERO, None, None, Decimal::ZERO),
                };
                if bid > Decimal::ZERO {
                    state.push_price_sample(&view.symbol, now_ms, bid);
                }
                // Advance the timeline even when the price didn't move, so quiet
                // seconds push flat candles into storage (sliding old ones off).
                state.advance_history(&view.symbol, now_ms);
                // Detect new fill via last_fill_ts delta.
                if let (Some(ts_ns), Some(side)) = (fill_ts, fill_side)
                    && fill_price > Decimal::ZERO
                {
                    let prev = last_fill_ts.get(&view.symbol).copied().unwrap_or(0);
                    if ts_ns > prev {
                        let is_buy = matches!(side, tikr_core::Side::Bid);
                        state.push_fill_marker(&view.symbol, ts_ns / 1_000_000, fill_price, is_buy);
                        last_fill_ts.insert(view.symbol.clone(), ts_ns);
                    }
                }
            }
        }
    });
}

/// If `e` is a rate-limit error, the duration to back off before the next
/// request — honoring the venue's `retry_after_ms` (floored at 1s so a `0`
/// doesn't busy-loop, capped at 10min so a wild value can't wedge the poller).
fn rate_limit_backoff(e: &tikr_venue::VenueError) -> Option<std::time::Duration> {
    match e {
        tikr_venue::VenueError::RateLimited { retry_after_ms } => Some(
            std::time::Duration::from_millis((*retry_after_ms).clamp(1_000, 600_000)),
        ),
        _ => None,
    }
}

/// USD-pegged margin assets valued at ~$1 (no `{ASSET}USDT` lookup needed).
fn is_usd_stable(asset: &str) -> bool {
    matches!(
        asset,
        "USDT" | "USDC" | "BUSD" | "FDUSD" | "TUSD" | "USDP" | "DAI"
    )
}

/// USD value of `amount` of `asset`: stables ≈ $1, everything else via the
/// futures `{ASSET}USDT` bookTicker mid. `None` if the asset can't be priced
/// (no USDT pair in the map) — the caller excludes it from the total and logs.
fn asset_usd_value(
    asset: &str,
    amount: Decimal,
    tickers: &std::collections::HashMap<String, (Decimal, Decimal)>,
) -> Option<Decimal> {
    if amount.is_zero() {
        return Some(Decimal::ZERO);
    }
    if is_usd_stable(asset) {
        return Some(amount);
    }
    let (bid, ask) = tickers.get(&format!("{asset}USDT"))?;
    Some(amount * (*bid + *ask) / Decimal::from(2))
}

/// The wallet's USD value over every margin asset, and the assets left out for
/// lack of a price. `None` when the rest is worth nothing and some were left
/// out: that is not an empty wallet.
fn wallet_value(
    balances: &[AssetBalance],
    tickers: &std::collections::HashMap<String, (Decimal, Decimal)>,
) -> (Option<Decimal>, Vec<String>) {
    let mut total = Decimal::ZERO;
    let mut unpriced = Vec::new();
    for b in balances {
        match asset_usd_value(&b.asset, b.wallet_balance, tickers) {
            Some(v) => total += v,
            None => unpriced.push(b.asset.clone()),
        }
    }
    let value = (unpriced.is_empty() || total > Decimal::ZERO).then_some(total);
    (value, unpriced)
}

/// The cap on each bot's position for a wallet worth `wallet_usd`. An empty one
/// allows nothing; otherwise `max_position_pct = 0` wants no cap.
fn account_cap(wallet_usd: Decimal, max_position_pct: Decimal) -> PositionCap {
    if wallet_usd <= Decimal::ZERO {
        PositionCap::Limit(Decimal::ZERO)
    } else if max_position_pct <= Decimal::ZERO {
        PositionCap::Off
    } else {
        PositionCap::Limit(wallet_usd * max_position_pct / Decimal::from(100))
    }
}

/// Tell the bots and the dashboard what a poll read of the balances. An empty
/// wallet, which a reply with no rows reads as, is told to the cap alone: the
/// bot count, the order size and the bagger's thresholds keep the last figures
/// rather than take zero from one such reply.
fn publish_balances(
    cfg: &AccountPollerConfig,
    balances: &[AssetBalance],
    tickers: &std::collections::HashMap<String, (Decimal, Decimal)>,
) {
    // WALLET = USD value of EVERY asset (the multi-asset total).
    let (wallet_usd, unpriced) = wallet_value(balances, tickers);
    let Some(wallet_usd) = wallet_usd else {
        tracing::warn!(
            ?unpriced,
            "wallet: no {{ASSET}}USDT price for what it holds — not read, so a flat bot waits"
        );
        return;
    };
    if wallet_usd > Decimal::ZERO {
        // AVAILABLE + cross-unrealized are ACCOUNT-LEVEL: in multi-asset
        // margin Binance reports the cross available (already crediting
        // other assets' collateral) on the margin-asset row, so taking
        // that row directly is correct — summing per-asset would
        // double-count the shared collateral.
        let primary = balances.iter().find(|b| b.asset == cfg.wallet_asset);
        let avail_usd = primary
            .and_then(|b| asset_usd_value(&b.asset, b.available_balance, tickers))
            .unwrap_or(Decimal::ZERO);
        let cross_usd = primary
            .and_then(|b| asset_usd_value(&b.asset, b.cross_unrealized_pnl, tickers))
            .unwrap_or(Decimal::ZERO);
        if !unpriced.is_empty() {
            tracing::warn!(
                ?unpriced,
                "wallet: assets excluded from USD total (no {{ASSET}}USDT price)"
            );
        }

        cfg.shared_state.set_api_account(ApiAccountSnapshot {
            asset: cfg.wallet_asset.clone(),
            wallet_balance: wallet_usd,
            available_balance: avail_usd,
            cross_unrealized_pnl: cross_usd,
            fetched_at_ms: current_time_ms(),
        });

        // Wallet-aware auto-scaling: derive the active bot count + per-bot
        // order notional from the live wallet (margin gate + slice split),
        // so total order flow stays ≈ `wallet × pct` as bots fan out. Off →
        // legacy behavior: every bot orders `wallet × pct`, count = top_n.
        let (active_bots, notional) = auto_scale_plan(
            wallet_usd,
            cfg.min_bot_capital,
            cfg.top_n,
            cfg.order_balance_pct,
            cfg.auto_scale,
            cfg.fixed_notional,
        );
        if active_bots != *cfg.active_bots_tx.borrow() {
            let _ = cfg.active_bots_tx.send(active_bots);
        }
        // The venue min-notional floor is applied downstream at order
        // placement; leverage only affects the venue margin call.
        if notional != *cfg.notional_tx.borrow() {
            let _ = cfg.notional_tx.send(notional);
        }
        // Wallet base for the take-profit threshold (`take_profit_pct`).
        if wallet_usd != *cfg.wallet_tx.borrow() {
            let _ = cfg.wallet_tx.send(wallet_usd);
        }
        let breakdown: Vec<String> = balances
            .iter()
            .map(|b| format!("{}={}", b.asset, b.wallet_balance.normalize()))
            .collect();
        tracing::info!(
            wallet_usd = %wallet_usd.round_dp(2),
            assets = balances.len(),
            breakdown = ?breakdown,
            "account balance poll (multi-asset USD total)"
        );
    }
    // Last: a bot that waits for the cap reads the other figures.
    let cap = account_cap(wallet_usd, cfg.max_position_pct);
    let changed = cfg
        .max_position_tx
        .send_if_modified(|sent| std::mem::replace(sent, cap) != cap);
    if changed && wallet_usd <= Decimal::ZERO {
        tracing::error!(
            "wallet is empty — no order that adds exposure goes out until it is funded"
        );
    }
}

fn spawn_account_balance_poller(cfg: AccountPollerConfig) {
    tokio::spawn(async move {
        let http = reqwest::Client::new();
        let mut shutdown = cfg.shutdown.clone();
        let key_material = match cfg.key_material.as_ref() {
            tikr_binance::BinanceKeyMaterial::Hmac { secret } => {
                tikr_binance::BinanceKeyMaterial::Hmac {
                    secret: secret.clone(),
                }
            }
            tikr_binance::BinanceKeyMaterial::Ed25519 { signing_key } => {
                tikr_binance::BinanceKeyMaterial::Ed25519 {
                    signing_key: signing_key.clone(),
                }
            }
        };

        // BNB-fee autodetect: one-time at startup, cached for the
        // remainder of the process. Cheap (1 REST call) but logs
        // loudly so operators can see which mode they're in.
        let bnb_fee_enabled = match tikr_binance::futs::get_fee_burn_status(
            &http,
            cfg.env.rest_base_url(),
            &cfg.api_key,
            &key_material,
        )
        .await
        {
            Ok(on) => {
                tracing::info!(
                    enabled = on,
                    "feeBurn status: BNB-pays-fees {}",
                    if on { "ENABLED" } else { "disabled" }
                );
                on
            }
            Err(e) => {
                tracing::warn!(error = ?e, "feeBurn check failed; assuming disabled");
                false
            }
        };

        // Honored rate-limit cooldown: when a poll returns RateLimited we wait
        // out its `retry_after_ms` before issuing ANY further requests, instead
        // of hammering the API on the fixed cadence (which just keeps the limit
        // armed). Set on the first rate-limited call of a cycle.
        let mut cooldown: Option<std::time::Instant> = None;
        loop {
            // Wait out an active rate-limit cooldown before doing any requests.
            if let Some(until) = cooldown.take() {
                let now = std::time::Instant::now();
                if until > now {
                    let wait = until - now;
                    tracing::warn!(
                        wait_ms = wait.as_millis() as u64,
                        "rate limited — backing off before next account poll cycle"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        _ = shutdown.changed() => if *shutdown.borrow() { return; }
                    }
                }
            }
            // Also honor the account-wide gate (another component may have hit a
            // limit since our last cycle) before issuing any REST this cycle.
            let gate_ms = cfg.shared_state.rate_limit_remaining_ms();
            if gate_ms > 0 {
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(gate_ms)) => {}
                    _ = shutdown.changed() => if *shutdown.borrow() { return; }
                }
            }
            // Set when any call this cycle is rate limited → skip the rest and
            // back off for this long at the top of the next iteration.
            let mut limited: Option<std::time::Duration> = None;

            // Wallet base = USD value of EVERY margin asset (multi-asset
            // margin: USDT, USDC, BNB, …). Fetch all balances + the all-symbol
            // price map once; value each asset (stables ≈ $1, others via
            // {ASSET}USDT mid) and sum. This total drives every %-based config
            // (order size, position cap, take-profit), so holding a large BNB
            // balance for VIP-tier fees still counts toward sizing.
            let balances = match tikr_binance::futs::get_all_balances(
                &http,
                cfg.env.rest_base_url(),
                &cfg.api_key,
                &key_material,
                &cfg.wallet_asset,
            )
            .await
            {
                // Empty for an empty wallet: zero rows are dropped.
                Ok(b) => Some(b),
                Err(e) => {
                    limited = limited.or_else(|| rate_limit_backoff(&e));
                    tracing::warn!(error = ?e, "account balance poll failed");
                    None
                }
            };
            let tickers = match tikr_binance::futs::get_all_book_tickers(
                &http,
                cfg.env.rest_base_url(),
            )
            .await
            {
                Ok(t) => t,
                Err(e) => {
                    limited = limited.or_else(|| rate_limit_backoff(&e));
                    std::collections::HashMap::new()
                }
            };

            // BNB accounting (fee conversion + refill) sourced from the bulk
            // fetches — only when feeBurn is on.
            if bnb_fee_enabled {
                let bnb_balance = balances
                    .iter()
                    .flatten()
                    .find(|b| b.asset == "BNB")
                    .map(|b| b.wallet_balance)
                    .unwrap_or(Decimal::ZERO);
                let bnb_price = tickers
                    .get("BNBUSDT")
                    .map(|(b, a)| (*b + *a) / Decimal::from(2))
                    .unwrap_or(Decimal::ZERO);
                cfg.shared_state.set_bnb(crate::state::BnbState {
                    enabled: true,
                    balance: bnb_balance,
                    price_usdt: bnb_price,
                });
                if bnb_price > Decimal::ZERO && bnb_price != *cfg.bnb_price_tx.borrow() {
                    let _ = cfg.bnb_price_tx.send(bnb_price);
                }
            }

            if let Some(balances) = &balances {
                publish_balances(&cfg, balances, &tickers);
            }

            let symbols = cfg.shared_state.symbols();
            let symbols = if symbols.is_empty() {
                cfg.symbols.clone()
            } else {
                symbols
            };
            for symbol in &symbols {
                // Stop polling the moment a call is rate limited this cycle.
                if limited.is_some() {
                    break;
                }
                match tikr_binance::futs::get_position_risk(
                    &http,
                    cfg.env.rest_base_url(),
                    &cfg.api_key,
                    &key_material,
                    symbol,
                )
                .await
                {
                    Ok(pos) => {
                        tracing::info!(
                            symbol,
                            amount = %pos.position_amount,
                            entry = %pos.entry_price,
                            breakeven = %pos.break_even_price,
                            mark = %pos.mark_price,
                            api_unrealized = %pos.unrealized_profit,
                            "position risk poll"
                        );
                        cfg.shared_state.set_api_position(
                            symbol,
                            ApiPositionSnapshot {
                                position_amount: pos.position_amount,
                                entry_price: pos.entry_price,
                                break_even_price: pos.break_even_price,
                                mark_price: pos.mark_price,
                                unrealized_profit: pos.unrealized_profit,
                                liquidation_price: pos.liquidation_price,
                                fetched_at_ms: current_time_ms(),
                            },
                        );
                    }
                    Err(e) => {
                        limited = limited.or_else(|| rate_limit_backoff(&e));
                        tracing::warn!(symbol, error = ?e, "position risk poll failed");
                    }
                }
            }

            // Rate limited this cycle → arm the cooldown and skip the normal
            // inter-cycle wait; the top of the loop backs off for `retry_after`.
            // Also publish to the account-wide gate so every OTHER component
            // (bot spawns, rampage discovery, BNB refill) waits it out too.
            if let Some(d) = limited {
                cfg.shared_state.note_rate_limit(d.as_millis() as u64);
                cooldown = Some(std::time::Instant::now() + d);
                continue;
            }

            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
            }
        }
    });
}

fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let _ = dotenvy::dotenv();

    let args = Args::parse();
    let config_path = resolve_config_path(args.config.as_deref())?;
    // Session/snapshot data lives under the XDG cache, in a dir auto-named from
    // a hash of the config file's full path (no manual `state_dir`).
    let base_state_dir = session_state_dir(&config_path);
    run(args, config_path, base_state_dir).await
}

/// The whole run, with its session data in `base_state_dir`.
async fn run(args: Args, config_path: PathBuf, base_state_dir: PathBuf) -> anyhow::Result<()> {
    let mut cfg = config::load(&config_path)?;
    // Load the persisted session manifest (skipped with --clear, which wipes
    // the dir below). Restored into shared_state once it exists.
    let restored_session = if args.clear {
        None
    } else {
        state::load_session(&base_state_dir)
    };
    if let Some(pct) = args.order_balance_pct {
        cfg.account.order_balance_pct = pct;
    }
    if let Some(lev) = args.leverage {
        cfg.account.leverage = lev;
    }
    // `order_balance_pct = 0` is valid: fixed-notional mode (no wallet-relative
    // compounding) — the per-order size comes from the strategy's `notional`.
    if cfg.account.order_balance_pct < Decimal::ZERO {
        anyhow::bail!("order_balance_pct must be >= 0");
    }
    if cfg.account.leverage == 0 {
        anyhow::bail!("leverage must be >= 1");
    }

    if args.check {
        println!(
            "config OK ({}): {} bots configured",
            config_path.display(),
            cfg.bots.len()
        );
        for b in &cfg.bots {
            println!("  - {} ({})", b.symbol, b.strategy);
        }
        return Ok(());
    }

    // Tracing setup differs by mode:
    // - TUI mode: per-bot LogStore + custom Layer routes events to the
    //   active tab's log pane (no stdout writes, the TUI owns the screen).
    // - Headless mode: standard fmt::layer to stdout for SSH / CI runs.
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new(
            "info,\
             tikr=info,\
             tikr_paper=info,\
             tikr_binance=info,\
             tikr_strategy=info,\
             tikr_backtest=info,\
             tikr_venue=info,\
             tikr_risk=info",
        )
    });
    let log_store = LogStore::new();
    if args.headless {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tikr_paper::logs::without_wire_dumps())
            .with(tracing_subscriber::fmt::layer())
            .init();
    } else {
        let log_layer = crate::logs::LogLayer::new(log_store.clone());
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tikr_paper::logs::without_wire_dumps())
            .with(log_layer)
            .init();
    }

    // Account-wide credentials.
    let env = venue::parse_env(&cfg.account.env)?;
    let (api_key, key_material) = venue::load_credentials(env, cfg.account.key_file.as_deref())?;
    let key_material: Arc<tikr_binance::BinanceKeyMaterial> = key_material;

    // --clear wipes ALL session data (per-bot PnL snapshots + the manifest) for
    // a true fresh start; otherwise everything persists and resumes. Only once
    // nothing is left that can refuse the run, and before anything writes the
    // dir.
    if args.clear {
        clear::start(env.check_write_gate(), &base_state_dir)?;
    }

    let shared_state = SharedBotState::new();
    // Let `remove`/`purge_rotated_snapshots` find per-symbol snapshot dirs.
    shared_state.set_state_dir(base_state_dir.clone());

    // Restore the persisted session: balance baselines + retired totals (so the
    // account summary stays continuous across restarts) and the saved rotation
    // lineup (re-spawned by the rampage manager before its first discovery tick).
    let restored_roster = restored_session
        .map(|s| {
            let roster = shared_state.restore_session(s);
            tracing::info!(bots = roster.len(), "restored session state");
            roster
        })
        .unwrap_or_default();

    // rampage owns the symbol set when enabled, so the static `[[bot]]` loop
    // must NOT also spawn those bots — a rampage Template config carries `[[bot]]`
    // templates that rampage clones; spawning them statically too would double up.
    let rotation_enabled = cfg.rampage.as_ref().is_some_and(|r| r.enabled);

    // Pre-seed static BotViews so the TUI has tabs from frame 1. Rotating
    // modes insert real active symbols after the volatility scan; do not
    // insert template bots or they appear stuck in `starting` forever.
    if !rotation_enabled {
        for b in &cfg.bots {
            let view = BotView {
                symbol: b.symbol.clone(),
                strategy: b.strategy.clone(),
                status: BotStatus::Starting,
                snapshot: Arc::new(std::sync::RwLock::new(None)),
                live: Arc::new(std::sync::RwLock::new(None)),
                shutdown_tx: None,
                api_position: Arc::new(std::sync::RwLock::new(None)),
                banked: false,
            };
            shared_state.insert(&b.symbol, view);
        }
    }

    // Global shutdown channel — TUI flips it on `q`; supervisors observe.
    let (global_shutdown_tx, global_shutdown_rx) = watch::channel(false);
    let (notional_tx, notional_rx) = watch::channel(Decimal::ZERO);
    let (max_position_tx, max_position_rx) = watch::channel(PositionCap::Unread);
    // Wallet-derived active-bot-count target (auto-scale). Seeded at top_n so the
    // legacy path and the first pre-poll spawn behave exactly as before.
    let rampage_top_n = cfg
        .rampage
        .as_ref()
        .filter(|c| c.enabled)
        .map(|c| c.top_n as u32)
        .unwrap_or(1);
    let (active_bots_tx, active_bots_rx) = watch::channel(rampage_top_n);
    // Live account wallet balance (wallet + BNB value); drives take-profit.
    let (wallet_tx, wallet_rx) = watch::channel(Decimal::ZERO);
    // Live BNBUSDT mid; account poller refreshes when feeBurn is on.
    // Subscribers (user_stream parser, refill task) read latest via `borrow()`.
    let (bnb_price_tx, bnb_price_rx) = watch::channel(Decimal::ZERO);

    // Margin asset priority:
    // 1. rampage.quote_asset (when auto-rotation enabled)
    // 2. account.asset (explicit override for fixed-bot configs)
    // 3. "USDT" (default)
    let wallet_asset = cfg
        .rampage
        .as_ref()
        .filter(|c| c.enabled)
        .map(|c| c.quote_asset.clone())
        .unwrap_or_else(|| cfg.account.asset.clone());

    // Bring the TUI up FIRST so it renders immediately and the (potentially
    // slow) --clear flatten streams its progress into the dashboard log panel
    // instead of blocking on a blank screen. Headless has no TUI. The flatten
    // still runs BEFORE the trading managers + account poller spawn below, so a
    // fresh-start clear can't race a bot re-opening a position we're closing,
    // and the session-start balance is still captured post-flatten.
    let tui_handle = if args.headless {
        None
    } else {
        let tui_state = shared_state.clone();
        let tui_logs = log_store.clone();
        let tui_shutdown = global_shutdown_tx.clone();
        let tui_config_path = config_path.clone();
        Some(
            std::thread::Builder::new()
                .name("tikr-tui".into())
                .spawn(move || tui::run(tui_state, tui_logs, tui_shutdown, tui_config_path))?,
        )
    };

    // --clear: flatten EVERY open position account-wide (reduce-only, dust-safe,
    // incl. symbols not in this config). Runs with the TUI already live; the
    // flatten's realized PnL must not skew session stats, so it completes before
    // the account poller below records the session-start balance.
    if args.clear {
        let account =
            BinanceClient::for_account(env, api_key.clone(), key_material.as_ref().clone());
        flatten_all_open_positions(&account, env, &api_key, &key_material, cfg.account.leverage)
            .await;
    }

    spawn_account_balance_poller(AccountPollerConfig {
        shared_state: shared_state.clone(),
        notional_tx,
        max_position_tx,
        wallet_tx,
        active_bots_tx,
        auto_scale: cfg.account.auto_scale,
        min_bot_capital: cfg.account.min_bot_capital_usdc,
        top_n: rampage_top_n,
        max_position_pct: cfg.account.max_position_pct,
        env,
        api_key: api_key.clone(),
        key_material: key_material.clone(),
        symbols: cfg.bots.iter().map(|b| b.symbol.clone()).collect(),
        order_balance_pct: cfg.account.order_balance_pct,
        fixed_notional: cfg
            .rampage
            .as_ref()
            .and_then(|r| r.strategy.strategy_notional()),
        wallet_asset: wallet_asset.clone(),
        shutdown: global_shutdown_rx.clone(),
        bnb_price_tx,
    });
    // Silence unused-rx warning until user_stream parser wires it up.
    let _bnb_price_rx_for_parser = bnb_price_rx.clone();

    // Price-history watcher — drives the TUI chart panel.
    spawn_price_history_watcher(shared_state.clone(), env, global_shutdown_rx.clone());

    // BNB auto-refill — when BNB-pays-fees is on and the BNB value drops below
    // the low bound, converts USDT→BNB on the futures wallet (Convert API) up to
    // the target. No-ops when bnb_refill_enabled=false OR the account doesn't
    // have BNB-pays-fees enabled.
    bnb_refill::spawn_bnb_monitor(bnb_refill::BnbMonitorConfig {
        shared_state: shared_state.clone(),
        env,
        api_key: api_key.clone(),
        key_material: key_material.clone(),
        min_balance_usdt: cfg.account.bnb_min_balance_usdt,
        target_balance_usdt: cfg.account.bnb_target_balance_usdt,
        margin_asset: wallet_asset.clone(),
        refill_enabled: cfg.account.bnb_refill_enabled,
        shutdown: global_shutdown_rx.clone(),
    });

    // Spawn supervisors. rampage is the single auto-rotation manager.
    let mut supervisors = Vec::new();
    if let Some(bagboy_cfg) = cfg.bagboy.clone().filter(|c| c.enabled) {
        supervisors.push(bagboy::spawn_bagboy(
            bagboy_cfg,
            shared_state.clone(),
            global_shutdown_rx.clone(),
            base_state_dir.clone(),
        ));
    }
    if let Some(auto) = cfg.rampage.clone().filter(|c| c.enabled) {
        supervisors.push(rampage::spawn_rampage_manager(
            auto,
            rampage::RampageAccountCtx {
                env,
                api_key: api_key.clone(),
                key_material: key_material.clone(),
                base_state_dir: base_state_dir.clone(),
                leverage: cfg.account.leverage,
                inventory_boost: cfg.account.inventory_boost(),
                notional_rx: notional_rx.clone(),
                max_position_rx: max_position_rx.clone(),
                wallet_rx: wallet_rx.clone(),
                active_bots_rx: active_bots_rx.clone(),
                take_profit_pct: cfg.account.take_profit_pct,
                bagger: cfg.account.bagger(),
                bnb_price_rx: bnb_price_rx.clone(),
                stop_rx: global_shutdown_rx.clone(),
            },
            shared_state.clone(),
            global_shutdown_rx.clone(),
            restored_roster,
            cfg.bots.clone(),
        ));
    }
    if !rotation_enabled {
        supervisors.reserve(cfg.bots.len());
        for b in &cfg.bots {
            let ctx = SupervisorCtx {
                cfg: b.clone(),
                env,
                api_key: api_key.clone(),
                key_material: key_material.clone(),
                base_state_dir: base_state_dir.clone(),
                leverage: cfg.account.leverage,
                inventory_boost: cfg.account.inventory_boost(),
                notional_rx: notional_rx.clone(),
                max_position_rx: max_position_rx.clone(),
                wallet_rx: wallet_rx.clone(),
                take_profit_pct: cfg.account.take_profit_pct,
                bagger: cfg.account.bagger(),
                bnb_price_rx: bnb_price_rx.clone(),
                clear_on_start: args.clear,
            };
            let h = spawn_supervisor(ctx, shared_state.clone(), global_shutdown_rx.clone());
            supervisors.push(h);
        }
    }

    // Persist the session manifest periodically so a crash/kill still leaves a
    // recent roster + baselines to resume from. A final save runs on graceful
    // shutdown below.
    {
        let persist_state = shared_state.clone();
        let persist_dir = base_state_dir.clone();
        let mut persist_shutdown = global_shutdown_rx.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        if let Err(e) = state::save_session(&persist_dir, &persist_state.session_state()) {
                            tracing::debug!(error = ?e, "session persist failed");
                        }
                    }
                    _ = persist_shutdown.changed() => if *persist_shutdown.borrow() { return; }
                }
            }
        });
    }

    // From here a signal no longer kills the process: the bots' orders are
    // cancelled first.
    let mut signals = signals::StopSignals::listen()?;
    if args.headless {
        // No TUI — wait for a signal (or the --minutes timer if set).
        if args.minutes > 0 {
            let dur = std::time::Duration::from_secs(args.minutes as u64 * 60);
            tracing::info!(
                bots = cfg.bots.len(),
                minutes = args.minutes,
                "headless mode — running until time cap or Ctrl-C"
            );
            tokio::select! {
                name = signals.recv() => tracing::info!("{name} received"),
                _ = tokio::time::sleep(dur) => tracing::info!("time cap reached"),
            }
        } else {
            tracing::info!(
                bots = cfg.bots.len(),
                "headless mode — running until Ctrl-C"
            );
            let name = signals.recv().await;
            tracing::info!("{name} received");
        }
    } else if let Some(tui_thread) = tui_handle {
        // The TUI thread was started earlier (so it renders during startup /
        // --clear). It runs on a dedicated OS thread OFF the tokio runtime —
        // crossterm event-poll + ratatui draws are sync I/O. Wait for it to
        // exit (user `q`, or the shutdown a signal asks for), which restores
        // the terminal.
        let mut joined = tokio::task::spawn_blocking(move || tui_thread.join());
        tokio::select! {
            _ = &mut joined => {}
            _ = signals.recv() => {
                let _ = global_shutdown_tx.send(true);
                let _ = joined.await;
            }
        }
    }

    // Tell supervisors to wind down (the TUI thread already did this
    // on exit, but redundant signaling is harmless).
    let _ = global_shutdown_tx.send(true);
    let since = tokio::time::Instant::now();
    let mut stderr = std::io::stderr();
    tell(
        &mut stderr,
        format_args!("stopping bots and cancelling the orders that add exposure"),
    );

    // Each supervisor cancels after its bot has stopped, all at once, so the
    // wait does not grow with the number of bots.
    tokio::select! {
        _ = futures::future::join_all(supervisors) => {}
        () = tokio::time::sleep(SHUTDOWN_WAIT) => {
            tell(&mut stderr, format_args!("shutdown timed out"));
        }
        () = signals.again(since) => {
            tell(&mut stderr, format_args!("asked again, not waiting for the bots"));
        }
    }
    // Said on stderr, as the TUI's log panel is gone by now.
    for line in shared_state.left_open() {
        tell(&mut stderr, format_args!("{line}"));
    }

    // Drop snapshots of rotated-out bots BEFORE the final save: session_state
    // banks their P&L into the retired totals and leaves them off the roster, so
    // a leftover snapshot must not resume that already-counted P&L next start.
    shared_state.purge_rotated_snapshots();

    // Final session save AFTER bots wound down, so the manifest reflects the
    // last roster + retired totals (rotations folded in) for the next start.
    if let Err(e) = state::save_session(&base_state_dir, &shared_state.session_state()) {
        tracing::warn!(error = ?e, "final session save failed");
    }

    // Returning would wait for blocking work still under way, as a DNS lookup
    // with the network down: after a second signal nothing is to be waited for.
    std::process::exit(0)
}

#[cfg(test)]
mod stop_tests {
    use super::tell;

    /// A stderr whose reader is gone.
    struct Closed;

    impl std::io::Write for Closed {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_closed_stderr_does_not_end_the_stop() {
        tell(&mut Closed, format_args!("stopping bots"));
    }
}

#[cfg(test)]
mod auto_scale_tests {
    use super::auto_scale_plan;
    use rust_decimal::Decimal;

    // 0.1% as a Decimal (the order_balance_pct value, a percent).
    fn pct_tenth() -> Decimal {
        Decimal::new(1, 1) // 0.1
    }

    // Notional is PRE-min-notional-floor; the venue clamps to $5 downstream.
    fn plan(wallet: i64, mbc: i64, top_n: u32, pct: Decimal, on: bool) -> (u32, Decimal) {
        auto_scale_plan(
            Decimal::from(wallet),
            Decimal::from(mbc),
            top_n,
            pct,
            on,
            None,
        )
    }

    #[test]
    fn fixed_notional_overrides_pct_but_count_still_scales() {
        // $2000, $500/bot, top_n 4, fixed $5 → 4 bots, every order $5 (count
        // scales with wallet, size does NOT compound).
        let (n, notional) = auto_scale_plan(
            Decimal::from(2_000),
            Decimal::from(500),
            4,
            Decimal::ZERO,
            true,
            Some(Decimal::from(5)),
        );
        assert_eq!(n, 4);
        assert_eq!(notional, Decimal::from(5));
        // $500 wallet → 1 bot, still fixed $5.
        let (n1, notional1) = auto_scale_plan(
            Decimal::from(500),
            Decimal::from(500),
            4,
            Decimal::ZERO,
            true,
            Some(Decimal::from(5)),
        );
        assert_eq!(n1, 1);
        assert_eq!(notional1, Decimal::from(5));
    }

    #[test]
    fn off_keeps_legacy_full_wallet_sizing() {
        // Auto-scale off: N = top_n, every bot orders wallet × pct (not split).
        let (n, notional) = plan(519, 250, 2, pct_tenth(), false);
        assert_eq!(n, 2);
        assert_eq!(notional, Decimal::new(519, 3)); // 519 × 0.1% = 0.519, floors to $5
    }

    #[test]
    fn user_example_519_gives_2_bots() {
        // $519, $250/bot, top_n 2, 0.1% → 2 bots; slice 259.5 × 0.1% = $0.2595
        // (floors to the $5 min-notional at placement).
        let (n, notional) = plan(519, 250, 2, pct_tenth(), true);
        assert_eq!(n, 2);
        assert_eq!(notional, Decimal::new(2595, 4)); // 0.2595
    }

    #[test]
    fn fills_bots_up_to_top_n_then_grows_orders() {
        let pct = pct_tenth();
        // Phase 1: count grows 1 per $250, capped at top_n=10.
        assert_eq!(plan(519, 250, 10, pct, true).0, 2);
        assert_eq!(plan(750, 250, 10, pct, true).0, 3);
        assert_eq!(plan(2_500, 250, 10, pct, true).0, 10);
        assert_eq!(plan(9_999, 250, 10, pct, true).0, 10); // saturated
        // Phase 2: count pinned at 10, order notional grows with the slice.
        let (n, notional) = plan(100_000, 250, 10, pct, true);
        assert_eq!(n, 10);
        assert_eq!(notional, Decimal::from(10)); // (100000/10) × 0.1% = $10
    }

    #[test]
    fn never_zero_bots_on_tiny_wallet() {
        // Below one min_bot_capital still runs a single bot (clamped to 1).
        let (n, notional) = plan(100, 250, 5, pct_tenth(), true);
        assert_eq!(n, 1);
        assert_eq!(notional, Decimal::new(1, 1)); // 100 × 0.1% = 0.1
    }

    #[test]
    fn total_order_flow_is_invariant_to_n() {
        // The safety invariant: N bots each at (wallet/N)×pct = wallet×pct total.
        let pct = Decimal::new(5, 1); // 0.5%
        let (n, per_bot) = plan(2_000, 250, 10, pct, true);
        assert_eq!(n, 8); // floor(2000/250)
        assert_eq!(
            per_bot * Decimal::from(n),
            Decimal::from(2_000) * pct / Decimal::from(100)
        );
    }
}

#[cfg(test)]
mod account_cap_tests {
    use super::{
        AccountPollerConfig,
        AssetBalance,
        PositionCap,
        SharedBotState,
        account_cap,
        publish_balances,
        wallet_value,
    };
    use rust_decimal::Decimal;
    use tokio::sync::watch;

    #[test]
    fn an_empty_wallet_allows_nothing_whatever_the_percent() {
        let cap = |wallet: i64, pct: i64| account_cap(Decimal::from(wallet), Decimal::from(pct));
        assert_eq!(cap(0, 0), PositionCap::Limit(Decimal::ZERO));
        assert_eq!(cap(0, 80), PositionCap::Limit(Decimal::ZERO));
        assert_eq!(cap(100, 0), PositionCap::Off);
        assert_eq!(cap(100, 80), PositionCap::Limit(Decimal::from(80)));
    }

    #[test]
    fn a_wallet_nothing_can_price_is_not_an_empty_one() {
        let bnb = AssetBalance {
            asset: "BNB".to_string(),
            wallet_balance: Decimal::ONE,
            available_balance: Decimal::ONE,
            cross_unrealized_pnl: Decimal::ZERO,
        };
        let no_prices = std::collections::HashMap::new();
        assert_eq!(wallet_value(&[bnb], &no_prices).0, None);
        // The venue lists no row for an asset with nothing in it.
        assert_eq!(wallet_value(&[], &no_prices).0, Some(Decimal::ZERO));
    }

    #[test]
    fn an_empty_reply_is_told_to_the_cap_alone() {
        let (notional_tx, notional) = watch::channel(Decimal::ZERO);
        let (max_position_tx, cap) = watch::channel(PositionCap::Unread);
        let (wallet_tx, wallet) = watch::channel(Decimal::ZERO);
        let (active_bots_tx, active_bots) = watch::channel(4);
        let cfg = AccountPollerConfig {
            shared_state: SharedBotState::new(),
            notional_tx,
            max_position_tx,
            wallet_tx,
            active_bots_tx,
            auto_scale: true,
            min_bot_capital: Decimal::from(250),
            top_n: 4,
            max_position_pct: Decimal::from(80),
            env: tikr_binance::BinanceEnv::FuturesTestnet,
            api_key: String::new(),
            key_material: std::sync::Arc::new(tikr_binance::BinanceKeyMaterial::Hmac {
                secret: String::new(),
            }),
            symbols: Vec::new(),
            order_balance_pct: Decimal::ONE,
            fixed_notional: None,
            wallet_asset: "USDT".to_string(),
            shutdown: watch::channel(false).1,
            bnb_price_tx: watch::channel(Decimal::ZERO).0,
        };
        let usdt = AssetBalance {
            asset: "USDT".to_string(),
            wallet_balance: Decimal::from(1_000),
            available_balance: Decimal::from(1_000),
            cross_unrealized_pnl: Decimal::ZERO,
        };
        let no_prices = std::collections::HashMap::new();
        let told = || {
            let account = cfg.shared_state.api_account().map(|a| a.wallet_balance);
            (
                *notional.borrow(),
                *wallet.borrow(),
                *active_bots.borrow(),
                account,
            )
        };

        publish_balances(&cfg, &[usdt], &no_prices);
        let funded = told();
        assert_eq!(funded.1, Decimal::from(1_000));
        publish_balances(&cfg, &[], &no_prices);

        assert_eq!(told(), funded);
        assert_eq!(*cap.borrow(), PositionCap::Limit(Decimal::ZERO));
    }
}
