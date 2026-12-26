//! Run a fixed suite of strategy presets against the same recorded parquet
//! data and print a comparison table.
//!
//! Each preset gets a fresh `ParquetReplay` + `FillSim` + `run_with_resume`
//! pass, so results are apples-to-apples on identical historical events.

use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{
    Arc,
    Mutex,
    OnceLock,
};

// Concurrent preset sweeps are allocation-heavy (Decimal ops, per-event Vec
// churn, Symbol clones across many tasks). The default system allocator
// serializes under that contention — a single Hawk preset runs in ~5s solo
// but ~70s when 6 run concurrently (15x). mimalloc's per-thread heaps remove
// the global-lock bottleneck so per-preset cost stays near its solo time.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use async_trait::async_trait;
use clap::{
    Parser,
    ValueEnum,
};
use futures::stream::{
    self,
    BoxStream,
};
use tikr_backtest::fill_sim::{
    FillSim,
    FillSimConfig,
    VenueFees,
};
use tikr_backtest::liquidation::LiquidationConfig;
use tikr_backtest::replay::{
    LoadedReplayData,
    ParquetReplay,
    ReplayConfig,
    deep_clone_symbol,
};
use tikr_core::{
    Asset,
    Decimal,
    Fill,
    MarketEvent,
    MarketKind,
    Position,
    SignedSize,
    Size,
    Snapshot,
    Symbol,
    VenueId,
};
use tikr_paper::{
    FundingConfig,
    InventoryBoostConfig,
    PaperReport,
    RunnerConfig,
    SkimConfig,
    run_with_resume,
};
use tikr_strategy::{
    AvellanedaStoikov,
    AvellanedaStoikovConfig,
    EwmaConfig,
    FlatMm,
    FlatMmConfig,
    Glft,
    GlftConfig,
    Hawk,
    HawkConfig,
    Hydra,
    HydraConfig,
    Keel,
    KeelConfig,
    KeelMode,
    LadderReentry,
    LadderReentryConfig,
    LayeredGrid,
    LayeredGridConfig,
    LiqFade,
    LiqFadeConfig,
    MicroMeanReversion,
    MicroMeanReversionConfig,
    MicroPrice,
    MicroPriceConfig,
    Rebalance,
    RebalanceConfig,
    SimpleGap,
    SimpleGapConfig,
    SpreadScalp,
    SpreadScalpConfig,
    StaticGrid,
    StaticGridConfig,
    Strategy,
    Tidal,
    TidalConfig,
    Tide,
    TideConfig,
    TopOfBook,
    TopOfBookConfig,
    Wave,
    WaveConfig,
};
use tikr_venue::{
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{
    info,
    warn,
};

/// Venue environment for `--autodetect-filters` exchangeInfo lookups. Local
/// (not `tikr_binance::BinanceEnv`) because tikr-binance depends on tikr-paper,
/// so this crate can't depend back on it — the fetch is done inline here.
#[derive(Debug, Clone, Copy, ValueEnum)]
enum EnvArg {
    #[value(name = "spot-mainnet")]
    SpotMainnet,
    #[value(name = "futures-mainnet")]
    FuturesMainnet,
    #[value(name = "spot-testnet")]
    SpotTestnet,
    #[value(name = "futures-testnet")]
    FuturesTestnet,
}

impl EnvArg {
    fn base_url(self) -> &'static str {
        match self {
            EnvArg::SpotMainnet => "https://api.binance.com",
            EnvArg::FuturesMainnet => "https://fapi.binance.com",
            EnvArg::SpotTestnet => "https://testnet.binance.vision",
            EnvArg::FuturesTestnet => "https://testnet.binancefuture.com",
        }
    }
    fn is_futures(self) -> bool {
        matches!(self, EnvArg::FuturesMainnet | EnvArg::FuturesTestnet)
    }
}

/// Fetch `exchangeInfo` for `env` and return `(tick_size, step_size,
/// min_notional)` strings for `symbol`, or `None` if the symbol isn't listed
/// or the fetch/parse fails. Inline (no tikr-binance dep — see [`EnvArg`]).
async fn autodetect_filters(env: EnvArg, symbol: &str) -> Option<(String, String, String)> {
    let path = if env.is_futures() {
        "/fapi/v1/exchangeInfo"
    } else {
        "/api/v3/exchangeInfo"
    };
    let url = format!("{}{}", env.base_url(), path);
    let resp = reqwest::Client::new().get(&url).send().await.ok()?;
    let json: serde_json::Value = resp.json().await.ok()?;
    let want = symbol.to_uppercase();
    let syms = json.get("symbols")?.as_array()?;
    let s = syms
        .iter()
        .find(|s| s.get("symbol").and_then(|v| v.as_str()) == Some(want.as_str()))?;
    let filters = s.get("filters")?.as_array()?;
    let mut tick = None;
    let mut step = None;
    let mut min_notional = None;
    for f in filters {
        match f.get("filterType").and_then(|v| v.as_str()) {
            Some("PRICE_FILTER") => {
                tick = f.get("tickSize").and_then(|v| v.as_str()).map(String::from)
            }
            Some("LOT_SIZE") => step = f.get("stepSize").and_then(|v| v.as_str()).map(String::from),
            Some("MIN_NOTIONAL") | Some("NOTIONAL") => {
                min_notional = f.get("notional").and_then(|v| v.as_str()).map(String::from)
            }
            _ => {}
        }
    }
    Some((tick?, step?, min_notional?))
}

/// Backtest balance-compounding config: `(initial_balance, order_balance_pct,
/// max_position_pct)`. Set once in `main` from CLI args; read by every spawn
/// helper. Default = all zeros → compounding disabled, static notional path.
static BALANCE_COMPOUNDING: OnceLock<(Decimal, Decimal, Decimal)> = OnceLock::new();
static INVENTORY_BOOST: OnceLock<Option<InventoryBoostConfig>> = OnceLock::new();
/// Isolated-margin liquidation model, set once in `main` from `--liquidation`
/// and `--leverage`. `None` (default) disables forced-close modeling so a
/// backtest rides drawdowns a real leveraged account would be liquidated out
/// of. Read by the `run_one` / `spawn_preset_with_liqs` RunnerConfig builders.
static LIQUIDATION: OnceLock<Option<LiquidationConfig>> = OnceLock::new();
/// Bagger (inventory-risk flatten) config, set once in `main` from the
/// `--bagger-*` flags. Default-off. Read by the RunnerConfig builders.
static BAGGER: OnceLock<tikr_paper::bagger::BaggerConfig> = OnceLock::new();
/// Per-symbol venue `min_notional` (from exchangeInfo autodetect), read by the
/// `run_one` / `spawn_preset_with_liqs` RunnerConfig builders. Settable (not a
/// `OnceLock`) because basket mode resolves a different value per symbol; safe
/// because basket runs symbols sequentially and presets within a symbol only
/// read it at spawn time after it's been set.
static RUNNER_MIN_NOTIONAL: Mutex<Decimal> = Mutex::new(Decimal::ZERO);
/// Equity-curve CSV sampling cadence (events per row), from
/// `--equity-csv-every-n-events`. Read by the `run_one` /
/// `spawn_preset_with_liqs` RunnerConfig builders when a CSV path is set.
static EQUITY_CSV_EVERY_N: OnceLock<u32> = OnceLock::new();
/// Boundary ts of the appended retrace-to-origin tail (last real event), or
/// `None` when no tail was appended. Read by the RunnerConfig builders so the
/// runner snapshots the real NET at the boundary and projects the post-retrace
/// close-out into `projected_net`. Settable (not a `OnceLock`) because basket
/// mode derives a different boundary per symbol — with a write-once cell,
/// every symbol after the first ran with symbol 1's boundary, freezing
/// `boundary_report` mid-real-data (or counting synthetic tail as real NET)
/// and corrupting the headline NET/ROI for the rest of the basket. Same
/// sequential-per-symbol safety argument as `RUNNER_MIN_NOTIONAL`.
static RETRACE_BOUNDARY_TS: Mutex<Option<u64>> = Mutex::new(None);
/// SPOT account mode seed PER SYMBOL: `symbol → (cash0, units0, p0)`. Each
/// symbol's `run_compare_for_symbol` derives its own P0 from that symbol's
/// first mid (prices differ wildly across a basket — NEAR ~$2.5 vs ZEC ~$500),
/// so the seed MUST be keyed by symbol. A single shared P0 (the old `OnceLock`)
/// seeded every symbol at the first symbol's price → 200×-mispriced phantom
/// units for high-priced coins. Empty map = futures mode. Read by `run_one` /
/// `spawn_preset_with_liqs` to wire `RunnerConfig::spot_seed` AND override
/// `FillSimConfig::spot = true`.
/// SPOT seed triple: `(cash0, units0, p0)`.
type SpotSeed = (Decimal, Decimal, Decimal);
static SPOT_SEED: OnceLock<Mutex<HashMap<Symbol, SpotSeed>>> = OnceLock::new();

fn spot_seed_map() -> &'static Mutex<HashMap<Symbol, SpotSeed>> {
    SPOT_SEED.get_or_init(|| Mutex::new(HashMap::new()))
}

fn balance_compounding() -> (Decimal, Decimal, Decimal) {
    BALANCE_COMPOUNDING
        .get()
        .copied()
        .unwrap_or((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO))
}

/// SPOT seed for `symbol`, or `None` if that symbol runs in futures mode.
fn spot_seed_for(symbol: &Symbol) -> Option<SpotSeed> {
    spot_seed_map().lock().unwrap().get(symbol).copied()
}

/// `true` when `--spot` armed the spot-account mode (any symbol seeded).
fn spot_mode_active() -> bool {
    !spot_seed_map().lock().unwrap().is_empty()
}

fn runner_min_notional() -> Decimal {
    *RUNNER_MIN_NOTIONAL.lock().unwrap()
}

/// Equity-curve sampling cadence (events per row); defaults to 1000 when unset.
fn equity_csv_every_n() -> u32 {
    EQUITY_CSV_EVERY_N.get().copied().unwrap_or(1000)
}

/// Runner orphan-sweep threshold per strategy, as apps/tikr
/// `build.rs::max_open_orders_for` sets it, but for micro-mean-reversion, whose
/// limit there comes from its config. Strategies that keep many orders resting
/// have the sweep disabled (`0`); plain 1-per-side strategies emit at most 2.
/// Keyed on `Strategy::name()` (canonical, no aliases). Only a live run sweeps,
/// so a backtest never acts on this.
fn max_expected_open_for(name: &str) -> usize {
    match name {
        "tide" | "joker" | "rsi-mr" | "wave" | "flat-mm" | "volley" | "strangler"
        | "static-grid" | "layered-grid" | "spread-scalp" | "rebalance" | "simple-gap"
        | "ladder-reentry" => 0,
        _ => 2,
    }
}

fn inventory_boost() -> Option<InventoryBoostConfig> {
    INVENTORY_BOOST.get().copied().flatten()
}

fn liquidation() -> Option<LiquidationConfig> {
    LIQUIDATION.get().copied().flatten()
}

fn bagger() -> tikr_paper::bagger::BaggerConfig {
    BAGGER.get().copied().unwrap_or_default()
}

/// `true` when `--liquidation` armed the forced-close model — used to decide
/// whether the table prints a `liq` column (a column of zeros confirms the
/// run was modeled and survived; absent column means it was never checked).
fn liquidation_modeled() -> bool {
    liquidation().is_some()
}

#[derive(Parser, Debug, Clone)]
#[command(
    name = "compare",
    about = "Run a strategy suite over recorded parquet data and print a comparison",
    // `--config` injects TOML-derived flags BEFORE the CLI flags; allowing an
    // arg to repeat (last-wins) is what lets an explicit CLI flag override the
    // config value. Without this clap errors "cannot be used multiple times".
    args_override_self = true
)]
struct Args {
    /// Directory containing `book_<BASE>_*.parquet` + `trades_<BASE>_*.parquet`.
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,

    /// Binance-style symbol (e.g. `BTCUSDT`).
    #[arg(long, default_value = "BTCUSDT")]
    symbol: String,

    /// Basket mode: directory containing one subdir per symbol (e.g.
    /// `./data/24h/{BTCUSDT,ETHUSDT,DOGEUSDT}/`). When set, overrides
    /// `--data-dir` + `--symbol` and runs the full sweep for every
    /// matching subdir, printing a per-symbol table followed by a
    /// summary row totalling each symbol's best-preset NET.
    /// Empty (default) = single-symbol mode.
    #[arg(long, default_value = "")]
    data_root: String,

    /// Basket mode allow-list — only run for symbols whose subdir name
    /// matches one of these (comma-separated). Empty (default) accepts
    /// every subdir whose name matches `*USDT`/`*USDC`. Use to limit a
    /// basket sweep to a subset without trimming the directory.
    #[arg(long, default_value = "")]
    symbols_filter: String,

    /// Score-dump mode (basket only): instead of running backtests, compute
    /// the live rampage `grid_vol` selection metric per symbol over a sweep
    /// of `net_penalty` values and print a ranking table, then exit. Use to
    /// pick a `[rampage.score].net_penalty` that admits chop markets and
    /// rejects trends BEFORE committing to a live config.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    score_dump: bool,

    /// `--score-dump` rolling window length in candles (mirrors
    /// `[rampage.score].candle_count`; live default 60).
    #[arg(long, default_value_t = 60usize)]
    score_window: usize,

    /// `--score-dump` candle bucket size in seconds (live klines are 1m = 60).
    #[arg(long, default_value_t = 60u64)]
    score_bucket_secs: u64,

    /// `--score-dump` comma-separated `net_penalty` values to sweep across
    /// the columns of the ranking table.
    #[arg(long, default_value = "0,0.5,1,1.5,2,3")]
    score_net_penalties: String,

    /// Output format: `table` (default, pretty-aligned columns), `csv`
    /// (one row per preset, header on first line), or `markdown`
    /// (pipe-separated table). CSV is suitable for piping into
    /// spreadsheets or downstream plotting; markdown for pasting into
    /// commit messages or Github discussions.
    #[arg(long, default_value = "table")]
    output: String,

    /// Optional path to dump the full per-preset `PaperReport` list as
    /// JSON (array of `{ "strategy": <name>, "report": <PaperReport> }`).
    /// Complements the human-readable `--output` table — use this for a
    /// single-preset run (one-element sweep list) to get the same
    /// machine-readable report the old `backtest` binary emitted, or for
    /// a full sweep to post-process results programmatically. Empty
    /// (default) skips the dump.
    #[arg(long, default_value = "")]
    report_json: String,

    /// Sort rows by NET descending before printing (best-first). Set
    /// `false` to keep spawn-order (the original behaviour) — useful
    /// when comparing the same preset across runs by row index.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    sort_by_net: bool,

    /// Drop presets with fewer than this many fills from the output
    /// (and from cross-symbol totals). `0` (default) keeps every row.
    /// `1` is the common "trim 0-fill noise" setting on big sweeps.
    #[arg(long, default_value_t = 0u64)]
    min_fills: u64,

    /// Maximum number of presets to run concurrently. `0` (default) =
    /// unlimited (tokio runtime decides). Set to `cpus` or a smaller
    /// number to keep the machine usable while a big sweep runs —
    /// 135-preset sweeps can otherwise pin every core for 20+ minutes.
    #[arg(long, default_value_t = 0usize)]
    parallel: usize,

    /// Baseline preset name (or substring match). When set, the table
    /// gets an extra ΔNET column showing each preset's NET minus the
    /// baseline's NET. Lets you A/B knob changes against a reference
    /// without eyeballing the numeric diff. The baseline row itself
    /// shows ΔNET = `0.0000`. Empty (default) skips the column.
    /// Example: `--baseline "SG in=3 st=3 lv=3"` (partial match OK).
    #[arg(long, default_value = "")]
    baseline: String,

    /// Directory where per-preset equity-curve CSVs are written. One
    /// file per preset (`<dir>/<sanitized_preset_name>.csv`) with
    /// header `ts_ns,sim_secs,fills,pos_size,realized,unrealized,fees,funding,net`.
    /// Rows are appended at each snapshot tick (defaults to every event
    /// — see `RunnerConfig::snapshot_every_n_events`). Empty (default)
    /// disables the export. Basket mode (`--data-root`) suffixes the
    /// symbol so per-symbol files don't collide.
    #[arg(long, default_value = "")]
    equity_csv_dir: String,

    /// Equity-curve CSV sampling cadence: write a row every N processed
    /// events. Only used when `--equity-csv-dir` is set. Default `1000`
    /// (coarse — fine for million-event 72h runs). Set to `1` for a
    /// per-event curve on short synthetic scenarios.
    #[arg(long, default_value_t = 1000)]
    equity_csv_every_n_events: u32,

    /// Order size per quote (applied to ALL presets).
    #[arg(long, default_value = "0.001")]
    size: String,

    /// Maker fee in bps (default = Binance Futures USD-M tier 0).
    #[arg(long, default_value_t = 2i32)]
    maker_bps: i32,

    /// Taker fee in bps.
    #[arg(long, default_value_t = 5u32)]
    taker_bps: u32,

    /// Heartbeat synthesis cadence (ms).
    #[arg(long, default_value_t = 1000u64)]
    heartbeat_ms: u64,

    /// Auto-detect price tick / lot step / min-notional from Binance
    /// `exchangeInfo` for `--symbol`. On by default; needs network. When it
    /// succeeds it OVERRIDES `--tick-size` / `--step-size` and supplies the
    /// venue `min_notional` (the data-derived sniff has no min-notional
    /// source). On failure it falls back to the data-derived tick/step with a
    /// zero min-notional. Use `--no-autodetect-filters` for fully offline /
    /// deterministic runs against the CLI values.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    autodetect_filters: bool,

    /// Venue env used only for the `--autodetect-filters` exchangeInfo lookup.
    /// Default `futures-mainnet` (matches the live USDC/USDT perp bots).
    #[arg(long, value_enum, default_value = "futures-mainnet")]
    venue_env: EnvArg,

    /// Venue tick size (price increment). Defaults to `auto` — detected
    /// from a static map of known Binance USD-M perps, falling back to
    /// sniffing the first `book_*.parquet` for the smallest non-zero
    /// price gap. Pass an explicit decimal (`0.1`, `0.00001`, etc.) to
    /// override. Ignored when `--autodetect-filters` succeeds.
    #[arg(long, default_value = "auto")]
    tick_size: String,

    /// Venue lot step size (quantity rounding). `auto` (default) → same
    /// detection path as `--tick-size` (static map → parquet sniff on
    /// the trades file). `""` (empty) falls back to `tick_size` — kept
    /// for back-compat with old invocations.
    #[arg(long, default_value = "auto")]
    step_size: String,

    /// Skim mode: starting USDT budget per preset. `0` disables (default).
    /// When enabled, each preset's perp account starts at this budget and
    /// profit is moved to spot in `skim_pct` chunks.
    #[arg(long, default_value_t = 0.0_f64)]
    budget: f64,

    /// Skim threshold as percent of budget. `5` = skim every 5% gain.
    #[arg(long, default_value_t = 5.0_f64)]
    skim_pct: f64,

    /// Fraction of each skim chunk that moves to spot. `1.0` = classic
    /// (all → spot). `0.5` = half to spot, half compounds in perp.
    /// `0.0` = no spot buys, all profits stay in perp.
    #[arg(long, default_value_t = 1.0_f64)]
    skim_ratio: f64,

    /// LayeredGrid sweep: comma-separated `bps` values (single spacing
    /// param). Default `4` is the prior-sweep winner on 2026-05-24 72h
    /// frozen-snapshot data; expand the list for per-strategy retuning.
    #[arg(long, default_value = "4")]
    lg_bps_list: String,

    /// LayeredGrid sweep: comma-separated `levels` values. Default `2`
    /// (prior-sweep winner — see `lg_bps_list`).
    #[arg(long, default_value = "2")]
    lg_levels_list: String,

    /// StaticGrid sweep: comma-separated `inner_bps` values. Default `6`
    /// (prior-sweep winner — expand for retuning).
    #[arg(long, default_value = "6")]
    sg_inner_bps_list: String,

    /// StaticGrid sweep: comma-separated `step_bps` values. Default `3`
    /// (prior-sweep winner — expand for retuning).
    #[arg(long, default_value = "3")]
    sg_step_bps_list: String,

    /// StaticGrid sweep: comma-separated `levels_per_side` values.
    /// Default `3` (prior-sweep winner — expand for retuning).
    #[arg(long, default_value = "3")]
    sg_levels_list: String,

    /// StaticGrid sweep: comma-separated `target_fills_per_min` values
    /// (decimals). `0` disables the adaptive scaler. Default `0` keeps
    /// the scaler off so baseline sweeps are comparable.
    #[arg(long, default_value = "0")]
    sg_target_fpm_list: String,

    /// StaticGrid sweep: comma-separated `fillrate_window_secs` values.
    #[arg(long, default_value = "60")]
    sg_fpm_window_list: String,

    /// StaticGrid sweep: comma-separated `scale_min` values (decimals).
    #[arg(long, default_value = "1.0")]
    sg_scale_min_list: String,

    /// StaticGrid sweep: comma-separated `scale_max` values (decimals).
    #[arg(long, default_value = "4.0")]
    sg_scale_max_list: String,

    /// StaticGrid: enable inventory-driven auto-skew (weak side joins
    /// best touch; strong side widens by `(1 + |ratio|)`). Default
    /// true — pass `--sg-auto-skew=false` to A/B test symmetric
    /// quoting.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    sg_auto_skew: bool,

    /// StaticGrid: regime-tracker window in seconds. `0` disables
    /// regime gating — `auto_skew` then applies unconditionally
    /// (legacy behaviour). Non-zero suppresses skew during chop
    /// regimes (|drift_bps| <= threshold over window) and engages
    /// it during trending ones.
    #[arg(long, default_value_t = 0u64)]
    sg_regime_window_secs: u64,

    /// StaticGrid: drift threshold (bps) above which the regime
    /// classifier flags "trending". Default 10 bps over the chosen
    /// window. Only meaningful when `sg_regime_window_secs > 0`.
    #[arg(long, default_value_t = 10u32)]
    sg_regime_trend_threshold_bps: u32,

    /// StaticGrid: directional-efficiency threshold for regime
    /// classification (Kaufman's efficiency ratio). Range [0, 1] —
    /// `0` disables (falls back to `sg_regime_trend_threshold_bps`).
    /// Sensible: `0.3` (30% of total path was directional). Self-
    /// scales per symbol (no per-symbol bps tuning needed).
    #[arg(long, default_value = "0")]
    sg_regime_efficiency_threshold: String,

    /// StaticGrid: hard inventory cap in USDT notional. When
    /// `|position × mid| >= cap`, the add-side quote (Bid for longs,
    /// Ask for shorts) is suppressed so existing rest-orders can drain
    /// the position. `0` (default) disables.
    #[arg(long, default_value = "0")]
    sg_max_pos_usdt: String,

    /// StaticGrid: take-profit threshold in bps of position notional.
    /// `0` (default) disables. Same bps-of-notional shape as SS.
    #[arg(long, default_value_t = 0u32)]
    sg_take_profit_bps: u32,

    /// StaticGrid: stop-loss threshold in bps of position notional.
    /// `0` (default) disables. Pairs with `sg_take_profit_bps`.
    #[arg(long, default_value_t = 0u32)]
    sg_stop_loss_bps: u32,

    /// LayeredGrid: hard inventory cap in USDT notional. `0`
    /// (default) disables. Same shape as `sg_max_pos_usdt`.
    #[arg(long, default_value = "0")]
    lg_max_pos_usdt: String,

    /// LayeredGrid: take-profit threshold in bps of position notional.
    /// `0` (default) disables.
    #[arg(long, default_value_t = 0u32)]
    lg_take_profit_bps: u32,

    /// LayeredGrid: stop-loss threshold in bps of position notional.
    /// `0` (default) disables.
    #[arg(long, default_value_t = 0u32)]
    lg_stop_loss_bps: u32,

    /// SpreadScalp: keep the close-side passive quote alive even when
    /// book spread falls below `min_spread_bps`, so a held position
    /// can drain at maker fee once the cascade event that triggered
    /// the entry cools off. Default `true`. Pass
    /// `--spread-scalp-close-side-always-quotes=false` for the legacy
    /// behaviour (both sides cancel when targets unavailable).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    spread_scalp_close_side_always_quotes: bool,

    /// SpreadScalp time-decay step 1: after this many seconds holding
    /// a position, multiply the close-target distance by
    /// `--spread-scalp-close-decay-factor-1` to ratchet TP closer.
    /// `0` (default) disables — no decay, behaviour unchanged.
    #[arg(long, default_value_t = 0u64)]
    spread_scalp_close_decay_after_secs_1: u64,

    /// SpreadScalp time-decay multiplier applied after secs_1.
    /// `1.0` (default) = no-op. Sensible: 0.5-0.8.
    #[arg(long, default_value = "1.0")]
    spread_scalp_close_decay_factor_1: String,

    /// SpreadScalp time-decay step 2: stronger decay after a longer
    /// hold. Supersedes step 1 once reached. `0` (default) disables.
    #[arg(long, default_value_t = 0u64)]
    spread_scalp_close_decay_after_secs_2: u64,

    /// SpreadScalp time-decay multiplier applied after secs_2.
    /// `1.0` (default) = no-op. Typically tighter than factor_1.
    #[arg(long, default_value = "1.0")]
    spread_scalp_close_decay_factor_2: String,

    /// SpreadScalp adverse-drift stop: after this many seconds holding,
    /// if mid drifts >= `--spread-scalp-adverse-stop-drift-bps` against
    /// position direction, IOC close at touch. Default `120s` from the
    /// 2026-05-25 sweep winner (+93% banked profit on DOGE/$700/33h).
    /// Set `0` to disable.
    #[arg(long, default_value_t = 120u64)]
    spread_scalp_adverse_stop_after_secs: u64,

    /// SpreadScalp adverse-stop drift threshold (bps). Default `30` from
    /// the 2026-05-25 sweep winner. Set `0` to disable even when the
    /// time gate is set.
    #[arg(long, default_value_t = 30u32)]
    spread_scalp_adverse_stop_drift_bps: u32,

    /// SpreadScalp quote-placement offset in ticks (signed).
    /// `-1` (default, legacy SS): 1 tick INSIDE touches, requires
    /// book >= 2 ticks wide. `0`: AT touches, joins queue. `+1`, `+2`:
    /// N ticks OUTSIDE touches (tick-floor sitter — owns its own level,
    /// captures (2N+1) ticks per RT; best on wide-tick symbols).
    #[arg(long, default_value_t = -1i32, allow_hyphen_values = true)]
    spread_scalp_quote_offset_ticks: i32,

    /// SpreadScalp tick-mode close target in ticks (used only when
    /// `quote_offset_ticks >= 0`). Close-side quote sits at
    /// `avg_entry ± N×tick` on the favorable side, taking the better
    /// of (target, touch). `0` (default) = auto = `quote_offset_ticks+1`.
    #[arg(long, default_value_t = 0u32)]
    spread_scalp_close_target_ticks: u32,

    /// LiqFade: directory holding `record_liquidations`-style parquet
    /// shards (per-day `YYYY-MM-DD/all_symbols.parquet`). Empty (default)
    /// disables LiqFade — the preset is skipped even when included in
    /// `--strategies` because the strategy needs the @forceOrder feed.
    #[arg(long, default_value = "")]
    liq_data_dir: String,

    /// LiqFade: rolling window (seconds) for runner-side liq buffer.
    /// Must be ≥ the strategy's longest internal timeout
    /// (`entry_timeout_secs` + `position_timeout_secs`). Default `120`.
    #[arg(long, default_value_t = 120u32)]
    liq_window_secs: u32,

    /// LiqFade: fiat notional per fade entry.
    /// LiqFade per-order notional. `0` (default) = use the global `--notional`.
    #[arg(long, default_value = "0")]
    liq_notional: String,

    /// LiqFade: per-side liquidation USDT threshold to arm.
    /// Default `5_000_000`. Lower for alts where 5M is too rare.
    #[arg(long, default_value = "5000000")]
    liq_arm_threshold_usdt: String,

    /// LiqFade: dominance ratio of light side / heavy side at arm.
    /// `0.5` = heavy ≥ 2× light. Range `(0, 1)`.
    #[arg(long, default_value = "0.5")]
    liq_arm_dominance: String,

    /// LiqFade: capitulation overshoot in bps past pre-liq mid before
    /// posting the fade quote. Default `15`.
    #[arg(long, default_value_t = 15u32)]
    liq_capit_bps: u32,

    /// LiqFade: fade-quote offset in bps deeper than the dislocated
    /// touch. Default `5`.
    #[arg(long, default_value_t = 5u32)]
    liq_fade_offset_bps: u32,

    /// LiqFade: TP target in bps of revert toward pre-liq mid.
    /// Must be < `liq_capit_bps`. Default `10`.
    #[arg(long, default_value_t = 10u32)]
    liq_revert_target_bps: u32,

    /// LiqFade: entry-quote rest timeout in seconds. Default `30`.
    #[arg(long, default_value_t = 30u32)]
    liq_entry_timeout_secs: u32,

    /// LiqFade: position time-stop (force IOC flatten). Default `120`.
    #[arg(long, default_value_t = 120u32)]
    liq_position_timeout_secs: u32,

    /// LiqFade: stop-loss in bps of position notional. `0` disables.
    #[arg(long, default_value_t = 0u32)]
    liq_stop_loss_bps: u32,

    /// LiqFade: hard inventory cap in USDT notional. `0` disables.
    #[arg(long, default_value = "0")]
    liq_max_pos_usdt: String,

    /// Hawk: fiat notional per quote level.
    /// Hawk per-order notional. `0` (default) = use the global `--notional`.
    #[arg(long, default_value = "0")]
    hawk_notional: String,

    /// Hawk: comma-separated `levels_per_side` sweep.
    #[arg(long, default_value = "2,3")]
    hawk_levels_list: String,

    /// Hawk: comma-separated `inner_bps` sweep.
    #[arg(long, default_value = "3,5")]
    hawk_inner_bps_list: String,

    /// Hawk: comma-separated `step_bps` sweep.
    #[arg(long, default_value = "2,3")]
    hawk_step_bps_list: String,

    /// Hawk: comma-separated `min_spread_bps` sweep — the spread gate
    /// that decides hot vs cold mode.
    #[arg(long, default_value = "3,5")]
    hawk_min_spread_bps_list: String,

    /// Hawk: hard inventory cap in USDT notional.
    #[arg(long, default_value = "200")]
    hawk_max_pos_usdt: String,

    /// Hawk: close-side target offset (bps from avg_entry) in cold
    /// mode. `0` (default) falls back to `min_spread_bps`.
    #[arg(long, default_value_t = 0u32)]
    hawk_close_target_bps: u32,

    /// Hawk: take-profit threshold in bps of position notional.
    #[arg(long, default_value_t = 0u32)]
    hawk_take_profit_bps: u32,

    /// Hawk: stop-loss threshold in bps of position notional.
    #[arg(long, default_value_t = 0u32)]
    hawk_stop_loss_bps: u32,

    /// Hydra: per-order notional as percent of `hydra_max_pos_usdt`.
    /// Default `15` is the 2026-05-25 retune sweet spot (notional=75 /
    /// cap=500). Strategies are now wallet-scaled in live mode; this
    /// flag exists for backtests so the ratio between order size and
    /// cap stays explicit instead of being a raw USDT number that
    /// doesn't generalise across wallet sizes.
    #[arg(long, default_value = "15")]
    hydra_notional_pct: String,

    /// Hydra: comma-separated `entry_offset_bps` sweep — straddle
    /// distance from mid. Wider = bigger-move filter; tighter = more
    /// chop fills.
    /// Default `50` is the 2026-05-25 uniform-eo sweep winner ($13.94
    /// basket NET on 13.6h frozen-snapshot). Bimodal — local peaks at
    /// 10 and 50; valleys at 30 and 75. Expand the list for per-symbol
    /// retuning (compare picks the best per symbol from a multi-value
    /// list).
    #[arg(long, default_value = "50")]
    hydra_entry_offset_bps_list: String,

    /// Hydra: comma-separated `pyramid_step_bps` sweep — favorable-
    /// drift band that triggers a pyramid add.
    #[arg(long, default_value = "50")]
    hydra_pyramid_step_bps_list: String,

    /// Hydra: max pyramid adds. `0` disables the pyramid arm.
    #[arg(long, default_value_t = 2u32)]
    hydra_pyramid_max_adds: u32,

    /// Hydra: comma-separated `dca_step_bps` sweep — adverse-drift
    /// band that triggers a DCA add.
    #[arg(long, default_value = "60")]
    hydra_dca_step_bps_list: String,

    /// Hydra: max DCA adds. `0` disables the DCA arm.
    #[arg(long, default_value_t = 2u32)]
    hydra_dca_max_adds: u32,

    /// Hydra: take-profit threshold in bps from rolling avg_entry.
    #[arg(long, default_value_t = 30u32)]
    hydra_tp_bps_from_avg: u32,

    /// Hydra: stop-loss threshold in bps from the ORIGINAL first-fill
    /// price. Anchored on first fill so DCA can't drag the trigger
    /// out indefinitely.
    #[arg(long, default_value_t = 100u32)]
    hydra_sl_bps_from_first: u32,

    /// Hydra: hard inventory cap in USDT notional.
    #[arg(long, default_value = "500")]
    hydra_max_pos_usdt: String,

    /// Hydra: minimum elapsed time between adds (ms).
    #[arg(long, default_value_t = 500u64)]
    hydra_add_cooldown_ms: u64,

    /// Hydra: refresh the resting straddle this many seconds after
    /// placement. `0` (default) disables — the naive refresh tends
    /// to cancel the closer-to-touch leg before it can fill, which
    /// HURT net on the 2026-05-24 sweep (basket dropped from +\$7.82
    /// to +\$1.95). Left in for experimentation but off by default.
    #[arg(long, default_value_t = 0u32)]
    hydra_straddle_refresh_secs: u32,

    /// Hydra: refresh the straddle when mid drifts this many bps from
    /// the anchor. `0` (default) disables — same observation as above.
    #[arg(long, default_value_t = 0u32)]
    hydra_straddle_drift_bps: u32,

    /// Hydra: pyramid arm notional multiplier (× notional).
    #[arg(long, default_value = "1.0")]
    hydra_pyramid_size_mult: String,

    /// Hydra: DCA arm notional multiplier (× notional).
    #[arg(long, default_value = "1.0")]
    hydra_dca_size_mult: String,

    /// Ratchet: per-order notional as percent of `ratchet_max_pos_usdt`
    /// (mirrors hydra_notional_pct — keeps the ratio explicit).
    #[arg(long, default_value = "15")]
    ratchet_notional_pct: String,

    /// Ratchet: comma-separated `tp_bps` sweep — bps offset from the
    /// last-fill price for the opposite-side ratchet order.
    #[arg(long, default_value = "30")]
    ratchet_tp_bps_list: String,

    /// Ratchet: bps offset from mid for the cold-start straddle (used
    /// until the first fill establishes a last-buy / last-sell anchor).
    #[arg(long, default_value_t = 50u32)]
    ratchet_initial_offset_bps: u32,

    /// Ratchet: comma-separated `sl_bps_from_first` sweep — stop-loss
    /// offset from the first entry of a `Holding` cycle. Only fires
    /// while inventory is non-zero.
    #[arg(long, default_value = "75")]
    ratchet_sl_bps_list: String,

    /// Ratchet: trend-filter window in seconds. `0` disables the
    /// filter (orders always placed on both sides).
    #[arg(long, default_value_t = 300u32)]
    ratchet_trend_window_secs: u32,

    /// Ratchet: trend-filter threshold in bps. Suppresses the BUY
    /// side when mid has risen this much over the window (don't catch
    /// falling knives on a rip-up); mirror for ASK on rip-down.
    #[arg(long, default_value_t = 30u32)]
    ratchet_trend_filter_bps: u32,

    /// Ratchet: min elapsed time between order placements (ms).
    #[arg(long, default_value_t = 500u64)]
    ratchet_refresh_cooldown_ms: u64,

    /// Ratchet: hard inventory cap in USDT notional (per bot).
    #[arg(long, default_value = "500")]
    ratchet_max_pos_usdt: String,

    /// Ratchet pyramid: bps step between adds beyond the first entry.
    /// Each add is placed `pyramid_step_bps` past the previous add
    /// price. `0` disables (only first entry is placed).
    #[arg(long, default_value_t = 0u32)]
    ratchet_pyramid_step_bps: u32,

    /// Ratchet pyramid: maximum adds beyond the first entry. `0`
    /// disables the pyramid path (Ratchet stays single-entry).
    #[arg(long, default_value_t = 0u32)]
    ratchet_pyramid_max_adds: u32,

    /// Ratchet pyramid: size multiplier per add. Add n uses
    /// `notional × pyramid_size_mult^n`. `1.0` flat, `<1.0` decay,
    /// `>1.0` martingale (risky).
    #[arg(long, default_value = "1.0")]
    ratchet_pyramid_size_mult: String,

    /// Ratchet: TP bps from `avg_entry` while `Phase::Holding`.
    /// `0` falls back to `tp_bps_list` value (from first entry).
    #[arg(long, default_value_t = 0u32)]
    ratchet_tp_bps_from_avg: u32,

    /// SimpleGap sweep: comma-separated fixed gaps from mid, in bps.
    #[arg(long, default_value = "4")]
    simple_gap_bps_list: String,

    /// FlatMm sweep: comma-separated ladder step spacing, in bps.
    #[arg(long, default_value = "1")]
    flat_mm_step_bps_list: String,
    /// FlatMm sweep: comma-separated inner half-spread (innermost level
    /// distance from mid), in bps. Effective spread = 2×inner.
    #[arg(long, default_value = "1")]
    flat_mm_inner_bps_list: String,
    /// FlatMm sweep: comma-separated reservation-skew γ values, in bps.
    #[arg(long, default_value = "2")]
    flat_mm_skew_bps_list: String,
    /// FlatMm sweep: comma-separated book-imbalance skew values, in bps (shift
    /// the ladder toward the heavier book side; the adverse-selection edge).
    #[arg(long, default_value = "0")]
    flat_mm_imbalance_bps_list: String,
    /// FlatMm sweep: comma-separated break-even flush distances, in bps.
    #[arg(long, default_value = "1")]
    flat_mm_flush_bps_list: String,
    /// FlatMm: ladder levels per side.
    #[arg(long, default_value_t = 5u32)]
    flat_mm_levels: u32,
    /// FlatMm sweep: comma-separated size multiplier for below-break-even
    /// reducing levels. `1` = full (bleed), `0` = suppress, between = smaller.
    #[arg(long, default_value = "1")]
    flat_mm_underwater_frac_list: String,
    /// FlatMm sweep: comma-separated chase-boost % (grow the adding side when
    /// underwater, to average toward mark). `0` = anti-martingale shrink.
    #[arg(long, default_value = "0")]
    flat_mm_chase_list: String,
    /// FlatMm sweep: comma-separated flush fraction (share of the bag the
    /// break-even flush dumps each fill). `1` = whole bag, `0.5` = cut half.
    #[arg(long, default_value = "1")]
    flat_mm_flush_frac_list: String,
    /// FlatMm: inventory notional (USDC) that maps to full skew / size bias.
    /// `0` (default) → `20 × notional`.
    #[arg(long, default_value = "0")]
    flat_mm_skew_unit: String,

    /// FlatMm: enable frozen-lattice mode. When `true`, the grid is anchored
    /// at the first mid and never repriced; only missing levels are added and
    /// far outskirts are trimmed at the open-order cap.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    flat_mm_frozen_lattice: bool,
    /// FlatMm (frozen-lattice): number of grid levels per side to keep
    /// populated around the current mid.
    #[arg(long, default_value_t = 25u32)]
    flat_mm_lattice_band: u32,
    /// FlatMm (frozen-lattice): maximum total resting orders before the
    /// farthest-from-mid outskirts are trimmed.
    #[arg(long, default_value_t = 180u32)]
    flat_mm_lattice_max_open: u32,

    /// Keel sweep: comma-separated dead-zone half-spread (inner), in bps.
    #[arg(long, default_value = "2")]
    keel_inner_bps_list: String,
    /// Keel sweep: comma-separated lattice step spacing, in bps.
    #[arg(long, default_value = "2")]
    keel_step_bps_list: String,
    /// Keel: levels per side in the band.
    #[arg(long, default_value_t = 10u32)]
    keel_levels: u32,
    /// Keel sweep: comma-separated depth size-ramp values. Size at a level
    /// `d` steps from mid = `base × (1 + ramp×d)`. `0` = uniform.
    #[arg(long, default_value = "0")]
    keel_size_ramp_list: String,
    /// Keel sweep: comma-separated trailing-reduce offset from avg, in bps.
    #[arg(long, default_value = "2")]
    keel_reduce_bps_list: String,
    /// Keel: stop adding past this position notional (USDC). `0` = uncapped.
    #[arg(long, default_value = "0")]
    keel_max_position: String,
    /// Keel: max total resting orders before trimming farthest outskirts.
    #[arg(long, default_value_t = 60u32)]
    keel_max_open: u32,
    /// Keel sweep: comma-separated SAR flip triggers (bps past avg). `0` = off.
    #[arg(long, default_value = "0")]
    keel_sar_trigger_bps_list: String,
    /// Keel: trend-gate rolling window (seconds). `0` = off.
    #[arg(long, default_value_t = 0u64)]
    keel_trend_window_secs: u64,
    /// Keel: trend-gate min |net|/path ratio to flip (monotonic ⇒ trending).
    #[arg(long, default_value = "0.6")]
    keel_trend_min_ratio: String,
    /// Keel: minimum seconds between flips (hysteresis).
    #[arg(long, default_value_t = 5u64)]
    keel_flip_cooldown_secs: u64,
    /// Keel sweep: comma-separated modes — `trailing` (avg-pegged reduce,
    /// guarantees avg_sell>avg_buy) and/or `lattice` (symmetric grid).
    #[arg(long, default_value = "trailing")]
    keel_mode_list: String,

    /// Per-order notional (USDT) shared by the flat-notional strategies
    /// (SimpleGap, LadderReentry, MicroMeanReversion, Tide, Wave). When
    /// balance-compounding is enabled (`--sim-initial-balance` +
    /// `--sim-order-balance-pct` > 0, the default) this is just the seed
    /// notional before the first balance-driven update.
    #[arg(long, default_value = "100")]
    notional: String,

    /// MicroMeanReversion sweep: comma-separated trigger distances in bps.
    #[arg(long, default_value = "8,10,12")]
    mmr_trigger_bps_list: String,

    /// MicroMeanReversion sweep: comma-separated passive entry distances in bps.
    #[arg(long, default_value = "1,2,3")]
    mmr_entry_bps_list: String,

    /// MicroMeanReversion sweep: comma-separated exit distances from fill in bps.
    #[arg(long, default_value = "4,6,8")]
    mmr_exit_bps_list: String,

    /// MicroMeanReversion sweep: comma-separated max simultaneous same-side
    /// entry quotes.
    #[arg(long, default_value = "1")]
    mmr_max_entries_list: String,

    /// MicroMeanReversion dislocation-confirmation gate. When `true`, an
    /// Ask-side entry only fires when `trade.price >= best_ask`, and a
    /// Bid-side entry only fires when `trade.price <= best_bid`. Filters
    /// in-spread trend prints that don't revert. Default `true` (active).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    mmr_confirm_touch: bool,

    /// MicroMeanReversion TP relaxation trigger in bps from avg_entry.
    /// When adverse move exceeds this, reprice the resting exit to
    /// avg_entry +/- floor_bps (maker-safe, never crossing). `0` disables.
    /// Default `20` (active).
    #[arg(long, default_value_t = 20u32)]
    mmr_tp_relax_trigger_bps: u32,

    /// MicroMeanReversion TP relaxation floor in bps above avg_entry.
    /// Used with mmr_tp_relax_trigger_bps. Default `3`.
    #[arg(long, default_value_t = 3u32)]
    mmr_tp_relax_floor_bps: u32,

    /// MicroMeanReversion adverse-side entry cooldown in bps from avg_entry.
    /// Suppresses same-side adds when adverse_bps >= this threshold.
    /// `0` disables. Default `15` (active).
    #[arg(long, default_value_t = 15u32)]
    mmr_add_block_bps: u32,

    /// MicroMeanReversion entry velocity throttle: minimum milliseconds
    /// between same-side entry posts. Stops a burst of trade prints firing
    /// many entries in a few hundred ms. `0` disables. Default `0` (sim has
    /// no rate limit; live config sets this).
    #[arg(long, default_value_t = 0u64)]
    mmr_entry_cooldown_ms: u64,

    /// MicroMeanReversion entry-price anchor. `false` (default) prices entries
    /// `entry_bps` from mid; `true` prices off the live touch (improve the near
    /// best by `entry_bps`), which fills better and avoids the stale-mid `-5022`
    /// cross on live.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    mmr_entry_from_touch: bool,

    /// Tide sweep: comma-separated lattice geometry in bps (inner gap AND
    /// level spacing). Live USDC config uses 20.
    #[arg(long, default_value = "20")]
    tide_step_bps_list: String,

    /// Tide sweep: comma-separated grid depth per side. Live config = 1.
    #[arg(long, default_value = "1")]
    tide_grid_levels_list: String,

    /// Tide recenter threshold in bps: when the mid drifts more than this from
    /// the frozen lattice center, re-anchor the grid around the current touch.
    /// `0` (default) = never recenter (pure frozen lattice). Set WIDE.
    #[arg(long, default_value_t = 0u32)]
    tide_recenter_bps: u32,

    /// Tide time-based recenter interval in seconds: every N seconds, re-anchor
    /// the grid around the current touch. `0` (default) = off.
    #[arg(long, default_value_t = 0u32)]
    tide_recenter_secs: u32,

    /// Tide idle re-lattice timeout in seconds: when the lattice has gone this
    /// long without a fill, re-freeze the grid around the current touch.
    /// `300` (default).
    #[arg(long, default_value_t = 300u32)]
    tide_relattice_timeout_secs: u32,

    /// Tide: hold the top order `inner_steps × step` from mid (skip inner
    /// rungs). `0` (default) = legacy self-spread. Set 2 for first order at
    /// 2× step from mid.
    #[arg(long, default_value_t = 0u32)]
    tide_inner_steps: u32,

    /// Tide sweep: comma-separated inner_steps values (dead-zone size; innermost
    /// order at `(inner_steps+1)` steps from center). Overrides
    /// `--tide-inner-steps` when set to more than the default.
    #[arg(long, default_value = "0")]
    tide_inner_steps_list: String,

    /// Tide: when set, the lattice chases price both ways (bids follow up, asks
    /// follow down). Default off = one-sided/frozen (the +118 baseline).
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    tide_chase: bool,

    /// Tide: chase the reducing side only to cost basis — asks chase down to
    /// avg_entry+gap when long, bids up to avg_entry−gap when short. Never sells
    /// below cost. Default off.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    tide_chase_to_avg: bool,

    /// Rebalance sweep: comma-separated rung spacing in bps (geometric).
    /// Constant-mix MM; target ratio comes from `--spot-asset-pct`.
    #[arg(long, default_value = "50")]
    rebalance_band_bps_list: String,

    /// Rebalance sweep: comma-separated rungs per side.
    #[arg(long, default_value = "10")]
    rebalance_levels_list: String,

    /// Wave sweep: comma-separated lattice geometry in bps. Live USDC
    /// config uses 2.
    #[arg(long, default_value = "2")]
    wave_step_bps_list: String,

    /// Wave sweep: comma-separated grid depth per side. Live config = 10.
    #[arg(long, default_value = "10")]
    wave_grid_levels_list: String,

    /// Wave refill batching threshold (slots empty before refill). Live
    /// config = 5.
    #[arg(long, default_value_t = 5u32)]
    wave_refill_threshold: u32,

    /// Wave slow-market valve: refill vacant slots after this many seconds
    /// regardless of round_trips. `0` = off. Default `300` (5 min).
    #[arg(long, default_value_t = 300u64)]
    wave_force_refill_secs: u64,

    /// Wave sweep: comma-separated inner dead-zone values in STEPS (mid → first
    /// order = `steps_inner × step`). `0` = origins at the touch. Ignored when
    /// `--wave-auto-inner` is true (the default).
    #[arg(long, default_value = "0")]
    wave_inner_steps_list: String,

    /// Wave: auto-size the inner dead-zone from candle volatility (~half the
    /// mean high→low gap of the last 60 1s candles ÷ steps_bps). `true`
    /// (default, matches live) ignores `--wave-inner-steps-list` and starts the
    /// inner at 0. Pass `--wave-auto-inner false` to A/B the fixed-inner sweep.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    wave_auto_inner: bool,

    /// Wave: auto-size the lattice STEP from candle volatility
    /// (`k × mean candle gap`, floored at 2× maker, capped at `steps_bps`).
    /// `false` (default) uses the fixed `--wave-step-bps-list`. When `true`, the
    /// step_bps sweep becomes the per-preset CEILING and `k` is swept instead.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    wave_auto_step: bool,

    /// Wave auto-step sweep: comma-separated `k` fractions (each step targets
    /// `k × mean candle gap`). Only used when `--wave-auto-step true`. The main
    /// tuning lever — default sweeps the four candidate fractions.
    #[arg(long, default_value = "0.25,0.5,0.75,1.0")]
    wave_auto_step_k_list: String,

    /// Wave: trailing 1s candles averaged for the auto-step / auto-inner vol
    /// signal. Fewer = faster reaction (less lag). Default 15.
    #[arg(long, default_value_t = 15u32)]
    wave_auto_candle_window: u32,

    /// Wave: relattice/reposition deadband (fraction) — re-place only when the
    /// computed step differs from the placed one by ≥ this. Default 0.02 (2%).
    #[arg(long, default_value = "0.02")]
    wave_relattice_drift_pct: String,

    /// Wave: geometric order-size multiplier per lattice step (deeper orders
    /// bigger; pulls avg entry toward price). `1.0` (default) = uniform.
    #[arg(long, default_value = "1.0")]
    wave_size_mult: String,
    /// Wave: LINEAR inner→outer size ramp — shallowest order `1×`, deepest
    /// `size_ramp×`, straight-line between. Gentle bounded alternative to
    /// `--wave-size-mult`; composes with it. `1.0` (default) = uniform.
    #[arg(long, default_value = "1.0")]
    wave_size_ramp: String,
    /// Wave: active between-refill reduce repositioning (catch-bounce). When
    /// `true`, the reduce side is re-slid to the last-fill-floored band on every
    /// event while holding (not just refills). `false` (default) repositions only
    /// on refills. The last-fill anti-bleed anchor is ALWAYS on regardless.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    wave_reduce_to_avg: bool,

    /// A-S sweep: comma-separated risk-aversion γ values.
    #[arg(long, default_value = "0.1")]
    as_gamma_list: String,
    /// A-S sweep: comma-separated half-spread values, in bps.
    #[arg(long, default_value = "5")]
    as_spread_bps_list: String,
    /// A-S sweep: comma-separated inventory-horizon T−t values, in seconds.
    /// Smaller = gentler reservation-price skew (skew ∝ γ·σ²·horizon), so a
    /// high-vol symbol keeps quoting instead of freezing after the first fill.
    #[arg(long, default_value = "3600")]
    as_horizon_sec_list: String,
    /// GLFT sweep: comma-separated risk-aversion γ values.
    #[arg(long, default_value = "0.1")]
    glft_gamma_list: String,
    /// GLFT sweep: comma-separated half-spread values, in bps.
    #[arg(long, default_value = "5")]
    glft_spread_bps_list: String,
    /// GLFT sweep: comma-separated min-requote-interval values, in ms. Lower =
    /// fresher quotes (more fills/volume, less stale-quote adverse selection)
    /// at the cost of more cancels (live API load).
    #[arg(long, default_value = "1000")]
    glft_requote_ms_list: String,
    /// GLFT sweep: comma-separated mid-drift early-requote thresholds, in bps.
    #[arg(long, default_value = "1")]
    glft_level_step_bps_list: String,
    /// GLFT sweep: comma-separated EWMA volatility half-life values, in seconds
    /// (the σ² estimate that scales the inventory skew).
    #[arg(long, default_value = "60")]
    glft_ewma_halflife_list: String,

    // ─── Bagger (inventory-risk flatten) ──────────────────────────────────
    /// Bagger preset(s), composable with `+`: `fixed` | `ratchet` | `dual` |
    /// `cap` | `equity` (e.g. `dual+cap`). Empty (default) = off. Individual
    /// `--bagger-*-pct` flags below override the preset's params.
    #[arg(long, default_value = "")]
    bagger: String,
    /// Bagger size gate: arm only when |position notional| ≥ this % of equity.
    #[arg(long, default_value = "20")]
    bagger_size_gate_pct: String,
    /// Bagger exit style: taker (cross spread) vs reduce-only maker.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    bagger_exit_taker: bool,
    /// Bagger: flatten FULL bag (true) vs HALF (false) on a take-profit trigger.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    bagger_flatten_full: bool,
    /// Override: size-cap ceiling (% of equity). `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_cap_pct: String,
    /// Override: stop-loss level (% of equity). `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_sl_pct: String,
    /// Override: deteriorating-SL window (secs); `0` = bare level stop.
    #[arg(long, default_value_t = 0u64)]
    bagger_deteriorate_secs: u64,
    /// Override: trailing-TP retrace percent (e.g. `30` = 30%). `0` = leave/off.
    #[arg(long, default_value = "0")]
    bagger_trail_pct: String,
    /// Override: fixed-TP level (% of equity). `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_fixed_tp_pct: String,
    /// Override: equity-giveback percent from session peak (e.g. `10` = 10%).
    /// `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_equity_giveback_pct: String,
    /// Override: P&L-flat threshold as % of PER-ORDER notional (maker-only,
    /// ungated, high-churn). `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_pnl_flat_pct: String,
    /// Override: inventory-cap flatten — dump the whole bag when its notional
    /// reaches this % of wallet (e.g. `100` = bag ≥ wallet). `0` = leave/off.
    #[arg(long, default_value = "0")]
    bagger_inv_flat_wallet_pct: String,
    /// Gate the inventory cap on profit: only flatten if the bag is in profit
    /// (unrealized > 0). `false` (default) = unconditional liquidation breaker.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    bagger_inv_flat_require_profit: bool,
    /// Periodic flatten: reduce the position by `bagger-periodic-flatten-frac`
    /// every this-many seconds (e.g. 300 = dump half every 5 min). `0` = off.
    #[arg(long, default_value_t = 0u64)]
    bagger_periodic_flatten_secs: u64,
    /// Fraction reduced on each periodic flatten. Default 0.5 (half).
    #[arg(long, default_value = "0.5")]
    bagger_periodic_flatten_frac: String,
    /// Wallet-bracket TP: reduce by `bagger-wallet-flat-frac` when unrealized
    /// reaches +this % of wallet (e.g. 1 = +1%). `0` off.
    #[arg(long, default_value = "0")]
    bagger_wallet_tp_pct: String,
    /// Wallet-bracket SL: reduce by `bagger-wallet-flat-frac` when unrealized
    /// falls to −this % of wallet (e.g. 2 = −2%). `0` off.
    #[arg(long, default_value = "0")]
    bagger_wallet_sl_pct: String,
    /// Fraction reduced on either wallet-bracket trigger. Default 0.5 (half).
    #[arg(long, default_value = "0.5")]
    bagger_wallet_flat_frac: String,
    /// Profit-lock ratchet: bank the whole bag once MTM equity grows +this % past
    /// the snapshot, then re-snapshot at the new equity. `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_profit_lock_pct: String,
    /// Loss-lock ratchet (downside counterpart): cut the whole bag once MTM
    /// equity falls −this % below the shared snapshot, then re-snapshot at the
    /// new equity. `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_loss_lock_pct: String,
    /// Buying-power cut: reduce the bag by `bagger-bp-flat-frac` when its
    /// notional reaches this % of buying power (wallet × leverage), e.g. 30.
    /// `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_bp_flat_pct: String,
    /// Fraction reduced on each buying-power-cut trigger. Default 0.5 (half).
    #[arg(long, default_value = "0.5")]
    bagger_bp_flat_frac: String,
    /// Avg take-profit: rest a reduce-only post-only order this many bps beyond
    /// avg entry, selling `bagger-avg-tp-frac` of the bag when the mark hits it.
    /// `0` = leave preset/off.
    #[arg(long, default_value = "0")]
    bagger_avg_tp_bps: String,
    /// Fraction of the bag sold on each avg-take-profit trigger. Default 0.5.
    #[arg(long, default_value = "0.5")]
    bagger_avg_tp_frac: String,

    // ─── Tidal (asymmetric cadence) ───────────────────────────────────────
    /// Tidal sweep: comma-separated step_bps (level spacing). Default 10.
    #[arg(long, default_value = "10")]
    tidal_step_bps_list: String,

    /// Tidal sweep: comma-separated grid_levels (accumulating-side depth).
    /// Default 10.
    #[arg(long, default_value = "10")]
    tidal_grid_levels_list: String,

    /// Tidal: reducing-side band width (reactive exit orders). Default 6.
    #[arg(long, default_value_t = 6u32)]
    tidal_reduce_levels: u32,

    /// Tidal: inner dead-zone in STEPS (mid → first order = inner_steps × step).
    /// Default 2.
    #[arg(long, default_value_t = 2u32)]
    tidal_inner_steps: u32,

    /// Tidal: accumulating-side refill batching threshold. Default 5.
    #[arg(long, default_value_t = 5u32)]
    tidal_refill_threshold: u32,

    /// Tidal take-profit trigger: favorable move past avg_entry in bps. `0` = off.
    #[arg(long, default_value_t = 0u32)]
    tidal_tp_bps: u32,

    /// Tidal: % of position to close on TP (100 = full).
    #[arg(long, default_value_t = 100u32)]
    tidal_tp_close_pct: u32,

    /// Tidal stop-loss trigger: adverse move past avg_entry in bps. `0` = off.
    #[arg(long, default_value_t = 0u32)]
    tidal_sl_bps: u32,

    /// Tidal: % of position to close on SL (100 = full).
    #[arg(long, default_value_t = 100u32)]
    tidal_sl_close_pct: u32,

    /// SpreadScalp notional per order.
    /// SpreadScalp per-order notional. `0` (default) = use the global `--notional`.
    #[arg(long, default_value = "0")]
    spread_scalp_notional: String,

    /// SpreadScalp sweep: comma-separated min spread in bps.
    #[arg(long, default_value = "7")]
    spread_scalp_min_spread_bps_list: String,

    /// SpreadScalp / SpreadScalpOld: position cap in USDT notional.
    /// `0` (default) keeps the cap disabled — matches the legacy
    /// preset behaviour. Set non-zero to reproduce the Stage 4 cap-
    /// driven divergence between NEW and OLD.
    #[arg(long, default_value = "0")]
    spread_scalp_max_pos_usdt: String,
    /// SpreadScalp: take-profit threshold in bps of position notional.
    /// `0` disables. NEW only (OLD does not honour bps-of-notional —
    /// it uses the legacy absolute USDT path via take_profit_usdt).
    #[arg(long, default_value_t = 0u32)]
    spread_scalp_take_profit_bps: u32,

    /// SpreadScalp / SpreadScalpOld: absolute-USDT take-profit
    /// threshold (mirrors OLD's `take_profit_usdt`). `0` disables.
    /// When set with `spread_scalp_take_profit_bps == 0`, NEW falls
    /// back to this same threshold via the legacy USDT path.
    #[arg(long, default_value = "0")]
    spread_scalp_take_profit_usdt: String,
    /// SpreadScalp: stop-loss threshold in bps of position notional.
    /// `0` disables. NEW only (OLD has no SL path at all).
    #[arg(long, default_value_t = 0u32)]
    spread_scalp_stop_loss_bps: u32,
    /// SpreadScalp / SpreadScalpOld: per-side reject cooldown in ms.
    #[arg(long, default_value_t = 2000u64)]
    spread_scalp_reject_cooldown_ms: u64,
    /// SpreadScalp: adverse-selection window in ms. `0` disables the
    /// dynamic min_spread widening (NEW only).
    #[arg(long, default_value_t = 0u64)]
    spread_scalp_adverse_window_ms: u64,
    /// SpreadScalp adverse tracker: EMA half-life in fills.
    #[arg(long, default_value_t = 10u32)]
    spread_scalp_adverse_half_life_fills: u32,
    /// SpreadScalp adverse tracker: drift threshold (bps).
    #[arg(long, default_value = "3")]
    spread_scalp_adverse_threshold_bps: String,
    /// SpreadScalp adverse tracker: max widen surcharge (bps).
    #[arg(long, default_value_t = 10u32)]
    spread_scalp_adverse_max_widen_bps: u32,

    /// Perp funding rate per 8h in bps (signed). Default 1 (~0.01%/8h,
    /// typical Binance mid-cap). Positive = longs pay shorts. Set to 0
    /// to disable funding accrual entirely.
    #[arg(long, default_value_t = 1i32)]
    funding_bps_per_8h: i32,

    /// FillSim: submit-ack latency in ms. Bumping this from 0 exposes
    /// post-only crosses on fast moves (book ticks through our intended
    /// price between decision and ack). Default `76` = the operator's measured
    /// mean RTT to Binance USD-M.
    #[arg(long, default_value_t = 76u64)]
    sim_submit_latency_ms: u64,

    /// FillSim: cancel-ack latency in ms. Default `76` (same measured RTT).
    #[arg(long, default_value_t = 76u64)]
    sim_cancel_latency_ms: u64,

    /// FillSim: synthetic `-2019` margin cap in USDT notional (signed
    /// position abs). `0` = unlimited.
    #[arg(long, default_value_t = 0.0_f64)]
    sim_max_position_notional: f64,

    /// Backtest balance compounding: initial wallet balance in USDT.
    /// `0` (default) disables compounding — per-order notional and
    /// per-bot cap stay static at the strategy-spec defaults. When set
    /// `> 0` together with `--sim-order-balance-pct > 0`, the runner
    /// tracks `balance = initial + realized − fees` per fill and pushes
    /// updated notional/cap to the strategy via the existing
    /// `on_notional_updated` / `on_max_position_updated` hooks.
    #[arg(long, default_value = "600")]
    sim_initial_balance: String,

    /// Backtest compounding: percent of running balance allocated per
    /// order (0-100). Mirrors the live account poller in
    /// `apps/tikr/src/main.rs`. `0` = disabled even when initial
    /// balance is set. Default 1% mirrors the live USDC bots.
    #[arg(long, default_value = "1")]
    sim_order_balance_pct: String,

    /// Backtest compounding: per-bot position cap as a percent of WALLET
    /// balance (NOT margin available). Mirrors the live poller —
    /// `max_position = balance × max_position_pct / 100`. `100` (default,
    /// matching the live USDC configs) = each bot may hold up to 100% of
    /// wallet notional. Pushed to the strategy as the soft inventory cap.
    #[arg(long, default_value = "100")]
    sim_max_position_pct: String,
    /// Inventory-aware order-size boost: extra size on the reducing side at
    /// full inventory (|pos| == cap), as a percent of base size. `0` (default)
    /// disables. Applies to every preset (runner-side, like the cap).
    #[arg(long, default_value = "0")]
    sim_inventory_boost_pct: String,
    /// Average-chase boost: INVERSE of inventory-boost — scales the inventory-
    /// ADDING side up as the bag fills (long → bigger buys), averaging entry
    /// toward mid. Takes precedence over `--sim-inventory-boost-pct`. `0` off.
    #[arg(long, default_value = "0")]
    sim_avg_chase_boost_pct: String,
    /// Curve exponent for the inventory boost (|pos|/cap ratio). `1` = linear,
    /// `>1` = slow start then steep, `<1` = fast early ramp.
    #[arg(long, default_value = "1")]
    sim_inventory_boost_curve: String,
    /// Profit-gated reducing-side boost. When `true`, `--sim-inventory-boost-pct`
    /// scales each reducing-side quote by how far its price sits PAST the
    /// position's average entry in the favorable direction (long: sell above
    /// avg; short: buy below avg) instead of by `|pos|/cap` — the bag is only
    /// shed harder when the fill banks a gain, and a quote that would lock a
    /// loss is never enlarged. Needs no cap (works with
    /// `--sim-max-position-pct 0`). Reducing side only (ignored under chase).
    #[arg(long, default_value = "false")]
    sim_inventory_boost_profit_gated: bool,
    /// Profit distance past avg-entry, in bps, at which the profit-gated boost
    /// saturates to `--sim-inventory-boost-pct`. Default 50.
    #[arg(long, default_value = "50")]
    sim_inventory_boost_profit_full_bps: String,
    /// Adding-side (averaging-down) boost in profit-gated mode: enlarge ADDING-
    /// side quotes priced past avg in the UNfavorable direction (long: bids
    /// below avg) by how far underwater they sit — a tamer cousin of size_mult.
    /// `0` (default) = off. Runs even if `--sim-inventory-boost-pct 0`.
    #[arg(long, default_value = "0")]
    sim_inventory_boost_add_pct: String,
    /// Underwater distance past avg-entry, in bps, at which the adding-side boost
    /// saturates to `--sim-inventory-boost-add-pct`. Default 50.
    #[arg(long, default_value = "50")]
    sim_inventory_boost_add_full_bps: String,

    /// Account leverage. Like the live bot, leverage does NOT affect order
    /// sizing or the position cap (those are wallet-relative) — it only sets
    /// the venue margin backstop: the synthetic `-2019` reject fires when a
    /// position would exceed `balance × leverage`. Default 5×.
    #[arg(long, default_value = "5")]
    leverage: String,

    /// Model isolated-margin forced liquidation. When set, a position is
    /// force-closed (realizing the loss + `--liq-close-fee-bps`) the moment
    /// the book mid breaches its liquidation price for `--leverage` /
    /// `--liq-maint-margin-rate`. Off (default) lets the backtest ride
    /// drawdowns a real leveraged account would never survive — turn ON to
    /// stress-test survivability at high leverage / position caps. The
    /// `liq` column then reports the forced-close count per preset (0 =
    /// modeled + survived).
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    liquidation: bool,

    /// Maintenance-margin rate (fraction) for the liquidation model. Binance
    /// USD-M tier-1 majors ~0.004; small-caps 0.01+. Only used when
    /// `--liquidation` is on.
    #[arg(long, default_value = "0.005")]
    liq_maint_margin_rate: String,

    /// Taker fee (bps) charged on a forced close, approximating the
    /// liquidation-clearance fee + slippage. Only used when `--liquidation`
    /// is on.
    #[arg(long, default_value_t = 5u32)]
    liq_close_fee_bps: u32,

    /// FillSim: silent-cancel rate per minute per live quote (simulates
    /// venue cancel/expire events the WS misses; runner reconciliation
    /// eventually purges them). `0.0` = disabled.
    #[arg(long, default_value_t = 0.0_f64)]
    sim_silent_cancel_rate_per_min: f64,

    /// FillSim: deterministic RNG seed for silent-cancel rolls.
    #[arg(long, default_value_t = 0u64)]
    sim_rng_seed: u64,

    /// FillSim: mean exponential latency jitter (ms) added per op on top of
    /// `--sim-submit-latency-ms`. `0` (default) = fixed latency, bit-reproducible
    /// sweeps. Only overridden when `--measure-latency` is explicitly turned on.
    #[arg(long, default_value_t = 0u64)]
    sim_latency_jitter_ms: u64,

    /// FillSim front-of-queue cancellation decay rate (per second). Models
    /// orders ahead cancel-replacing over time (invisible in L2 net-depth).
    /// `0` (default) = off. See backtest --queue-cancel-decay-per-sec.
    #[arg(long, default_value_t = 0.0f64)]
    sim_queue_cancel_decay_per_sec: f64,

    /// Measure real round-trip latency to Binance USD-M (10 pings) at startup
    /// and use the mean as submit/cancel latency and the stddev as jitter,
    /// OVERRIDING the --sim-*-latency flags.
    ///
    /// OFF by default: the live probe's mean/jitter wander with real network
    /// RTT run-to-run, which made the SAME preset NON-reproducible across
    /// invocations (different fills/PnL) — a silent determinism bug. The static
    /// default (`--sim-submit-latency-ms`/`--sim-cancel-latency-ms` = 76ms,
    /// jitter 0, fixed RNG seed) is bit-reproducible. Turn this ON only for a
    /// one-off "what's my link doing right now" check, never for sweeps.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    measure_latency: bool,

    /// FillSim: max simultaneously-resting orders per symbol (Binance
    /// `MAX_NUM_ORDERS` filter). Default matches the live venue; a Place
    /// past the cap is rejected like `-1015`. `0` = unlimited.
    #[arg(long, default_value_t = tikr_backtest::fill_sim::BINANCE_MAX_OPEN_ORDERS_PER_SYMBOL)]
    sim_max_open_orders: u32,

    /// Comma-separated list of strategy categories to run. Empty
    /// (default) runs the full suite. Categories: avellaneda-stoikov,
    /// glft, top-of-book, micro-price, layered-grid, simple-gap,
    /// micro-mean-reversion, spread-scalp, spread-scalp-old,
    /// static-grid. Short aliases also accepted (as, tob, mp, lg,
    /// mmr, ss, ss-old, sg).
    #[arg(long, default_value = "")]
    strategies: String,

    /// SPOT account mode. When set, the backtest models a spot account (USD
    /// cash + asset units) instead of a leveraged futures position. Disables
    /// funding accrual and liquidation. Seed allocation split by
    /// `--spot-asset-pct`. P0 is derived from the first observed mid of the
    /// dataset.
    #[arg(long, default_value_t = false, action = clap::ArgAction::SetTrue)]
    spot: bool,

    /// SPOT mode: percent of the initial balance allocated to asset units at
    /// the start (the rest is USD cash). Default `50` = 50/50 split. Only
    /// meaningful when `--spot` is set.
    #[arg(long, default_value = "50")]
    spot_asset_pct: String,
}

/// Parse `--strategies` into a normalised set. Empty input ⇒ `None`
/// (run all). Otherwise returns a set of canonical category names —
/// aliases ("as", "ss-old", etc.) are mapped to their canonical form.
fn parse_strategies(s: &str) -> Option<std::collections::HashSet<String>> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    let set = trimmed
        .split(',')
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .map(|t| match t.as_str() {
            "as" => "avellaneda-stoikov".to_string(),
            "tob" => "top-of-book".to_string(),
            "mp" => "micro-price".to_string(),
            "lg" => "layered-grid".to_string(),
            "mmr" => "micro-mean-reversion".to_string(),
            "ss" => "spread-scalp".to_string(),
            "ss-old" | "ssold" | "old" => "spread-scalp-old".to_string(),
            "sg" => "static-grid".to_string(),
            "lf" => "liq-fade".to_string(),
            "hk" => "hawk".to_string(),
            "hd" | "hy" => "hydra".to_string(),
            "rt" => "ratchet".to_string(),
            _ => t,
        })
        .collect();
    Some(set)
}

/// Read a TOML file of `kebab-case-key = value` (or `snake_case_key`)
/// pairs and convert each pair into a pair of CLI args `--key value`.
/// Lets `compare --config sweep.toml` replace 30+ CLI flags with a
/// versionable text file.
///
/// Recognised TOML value types:
/// - `bool` → emitted as `"true"` / `"false"` (clap parses these)
/// - integer / float → stringified
/// - string → emitted as-is
/// - array of integers/strings → joined with `,` (matches the existing
///   CSV-list arg style for sweep ranges, e.g. `lg-bps-list = "2,4,6"`
///   or `lg-bps-list = [2, 4, 6]` both work)
///
/// Nested tables are flattened — `[sg]` + `inner-bps-list = "3,5,8"`
/// becomes `--sg-inner-bps-list 3,5,8`. Lets the operator group
/// related knobs visually.
///
/// The args are injected before any CLI flags so clap's last-wins
/// behaviour means a CLI flag still overrides the TOML default — the
/// TOML is for sweep templates, CLI for one-off tweaks.
fn toml_to_args(path: &std::path::Path) -> Result<Vec<String>, String> {
    let raw = std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let value: toml::Value =
        toml::from_str(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
    let table = value
        .as_table()
        .ok_or_else(|| format!("{}: top-level must be a TOML table", path.display()))?;
    // A LIVE config (the same file the bot runs) has `[account]` / `[rampage]`
    // sections whose keys DON'T match compare's flags — translate those to the
    // right backtest flags so one config drives both backtest and live. Anything
    // else is treated as a sweep-template (flag-named keys, flattened verbatim).
    if table.contains_key("rampage") || table.contains_key("account") {
        return Ok(live_config_to_args(table));
    }
    let mut out: Vec<String> = Vec::new();
    flatten_table(table, "", &mut out);
    Ok(out)
}

/// Fetch a nested value by table path (`["rampage","strategy","kind"]`).
fn toml_get<'a>(t: &'a toml::Table, path: &[&str]) -> Option<&'a toml::Value> {
    let mut cur = t.get(path[0])?;
    for k in &path[1..] {
        cur = cur.as_table()?.get(*k)?;
    }
    Some(cur)
}

/// Stringify a scalar TOML value for an argv slot.
fn toml_scalar(v: &toml::Value) -> String {
    match v {
        toml::Value::String(s) => s.clone(),
        toml::Value::Integer(i) => i.to_string(),
        toml::Value::Float(f) => f.to_string(),
        toml::Value::Boolean(b) => b.to_string(),
        other => other.to_string(),
    }
}

/// Translate a LIVE bot config (`[account]` + `[rampage.strategy]`) into
/// backtest CLI args. Only the params compare can backtest are mapped (single
/// values become 1-element sweep lists); selection/rampage-rotation is not
/// simulated here (that needs the rotation harness). Emitted before CLI flags,
/// so any explicit `--flag` still overrides. Unmapped keys are skipped (so an
/// unknown live param never produces an invalid flag).
fn emit_arg(out: &mut Vec<String>, t: &toml::Table, flag: &str, path: &[&str]) {
    if let Some(v) = toml_get(t, path) {
        out.push(flag.to_string());
        out.push(toml_scalar(v));
    }
}

fn live_config_to_args(t: &toml::Table) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    // ── account ──────────────────────────────────────────────────────────
    emit_arg(&mut out, t, "--leverage", &["account", "leverage"]);
    emit_arg(
        &mut out,
        t,
        "--sim-order-balance-pct",
        &["account", "order_balance_pct"],
    );
    emit_arg(
        &mut out,
        t,
        "--sim-max-position-pct",
        &["account", "max_position_pct"],
    );

    // ── strategy ─────────────────────────────────────────────────────────
    // Two source shapes are accepted:
    //   1. `[rampage.strategy]` — kind + `params.*` sub-table (rampage configs).
    //   2. `[[bot]]` — `strategy` + a `[bot.<kind>]` params sub-table (the
    //      per-bot configs, e.g. config.flat.zecusdc.toml). The FIRST bot wins
    //      (compare backtests one strategy/symbol per call; basket/symbol come
    //      from CLI). `strategy = "flat-mm"` (dash) normalises to `flat_mm`.
    let (kind, params): (String, Option<&toml::Table>) =
        if let Some(k) = toml_get(t, &["rampage", "strategy", "kind"]).and_then(|v| v.as_str()) {
            (
                k.replace('-', "_"),
                toml_get(t, &["rampage", "strategy", "params"]).and_then(|v| v.as_table()),
            )
        } else if let Some(bot) = first_bot(t) {
            match bot.get("strategy").and_then(|v| v.as_str()) {
                // params live under `[bot.<kind>]` (sub-table named for the
                // strategy, snake_case): `flat_mm` / `wave` / `tide` / …
                Some(s) => {
                    let kind = s.replace('-', "_");
                    let params = bot.get(&kind).and_then(|v| v.as_table());
                    (kind, params)
                }
                None => return out,
            }
        } else {
            return out;
        };

    out.push("--strategies".to_string());
    out.push(if kind == "flat_mm" {
        "flat-mm".to_string()
    } else {
        kind.clone()
    });
    if let Some(p) = params {
        emit_strategy_params(&mut out, &kind, p);
    }
    out
}

/// First `[[bot]]` element as a table, or `None` if absent / not a table array.
fn first_bot(t: &toml::Table) -> Option<&toml::Table> {
    t.get("bot")?.as_array()?.first()?.as_table()
}

/// Emit the per-strategy backtest flags for `kind`, reading each param by key
/// straight from `params` (the `[rampage.strategy.params]` or `[bot.<kind>]`
/// sub-table). A `notional` param maps to the global `--notional` (set
/// `order_balance_pct = 0` alongside for a truly fixed size). Unmapped keys are
/// skipped, so an unknown param never produces an invalid flag.
fn emit_strategy_params(out: &mut Vec<String>, kind: &str, params: &toml::Table) {
    let emit = |out: &mut Vec<String>, flag: &str, key: &str| {
        if let Some(v) = params.get(key) {
            out.push(flag.to_string());
            out.push(toml_scalar(v));
        }
    };
    emit(out, "--notional", "notional");
    match kind {
        "wave" => {
            emit(out, "--wave-grid-levels-list", "levels");
            emit(out, "--wave-step-bps-list", "steps_bps");
            emit(out, "--wave-inner-steps-list", "steps_inner");
            emit(out, "--wave-refill-threshold", "round_trips");
            emit(out, "--wave-size-mult", "size_mult");
            emit(out, "--wave-size-ramp", "size_ramp");
            emit(out, "--wave-reduce-to-avg", "reduce_to_avg");
            emit(out, "--wave-auto-inner", "auto_inner");
            emit(out, "--wave-auto-step", "auto_step");
            emit(out, "--wave-force-refill-secs", "force_refill_secs");
            emit(out, "--wave-auto-step-k-list", "auto_step_k");
            emit(out, "--wave-auto-candle-window", "auto_candle_window");
        }
        "flat_mm" => {
            emit(out, "--flat-mm-inner-bps-list", "inner_bps");
            emit(out, "--flat-mm-step-bps-list", "step_bps");
            emit(out, "--flat-mm-levels", "levels");
            emit(out, "--flat-mm-skew-bps-list", "reservation_skew_bps");
            emit(out, "--flat-mm-imbalance-bps-list", "imbalance_skew_bps");
            emit(out, "--flat-mm-flush-bps-list", "flush_bps");
            emit(out, "--flat-mm-chase-list", "chase_boost_pct");
            emit(out, "--flat-mm-flush-frac-list", "flush_frac");
            emit(
                out,
                "--flat-mm-underwater-frac-list",
                "underwater_reduce_frac",
            );
            emit(out, "--flat-mm-frozen-lattice", "frozen_lattice");
            emit(out, "--flat-mm-lattice-band", "lattice_band_levels");
            emit(out, "--flat-mm-lattice-max-open", "lattice_max_open");
        }
        _ => {} // tide / template / keel: strategy selected, params left at CLI/defaults
    }
}

/// Recursive helper for `toml_to_args`. `prefix` is the section path
/// joined by `-`. Empty prefix = top-level.
fn flatten_table(table: &toml::Table, prefix: &str, out: &mut Vec<String>) {
    for (key, val) in table {
        // Both kebab + snake forms accepted in the TOML; emit as kebab
        // (matches clap's flag style).
        let key_kebab = key.replace('_', "-");
        let flag = if prefix.is_empty() {
            format!("--{key_kebab}")
        } else {
            format!("--{prefix}-{key_kebab}")
        };
        match val {
            toml::Value::Table(inner) => {
                let new_prefix = if prefix.is_empty() {
                    key_kebab
                } else {
                    format!("{prefix}-{key_kebab}")
                };
                flatten_table(inner, &new_prefix, out);
            }
            toml::Value::Array(arr) => {
                // Join scalars with `,` to match the existing CSV-list
                // arg style. Tables-in-arrays are silently skipped —
                // not used by any current sweep schema.
                let joined: Vec<String> = arr
                    .iter()
                    .filter_map(|v| match v {
                        toml::Value::Integer(i) => Some(i.to_string()),
                        toml::Value::Float(f) => Some(f.to_string()),
                        toml::Value::String(s) => Some(s.clone()),
                        toml::Value::Boolean(b) => Some(b.to_string()),
                        _ => None,
                    })
                    .collect();
                out.push(flag);
                out.push(joined.join(","));
            }
            toml::Value::Boolean(b) => {
                out.push(flag);
                out.push(b.to_string());
            }
            toml::Value::Integer(i) => {
                out.push(flag);
                out.push(i.to_string());
            }
            toml::Value::Float(f) => {
                out.push(flag);
                out.push(f.to_string());
            }
            toml::Value::String(s) => {
                out.push(flag);
                out.push(s.clone());
            }
            toml::Value::Datetime(d) => {
                out.push(flag);
                out.push(d.to_string());
            }
        }
    }
}

/// Inclusion predicate: `None` allowlist ⇒ everything runs.
fn included(category: &str, allow: &Option<std::collections::HashSet<String>>) -> bool {
    match allow {
        None => true,
        Some(set) => set.contains(category),
    }
}

fn parse_u32_list(s: &str) -> Result<Vec<u32>, String> {
    s.split(',')
        .map(|t| t.trim())
        .filter(|t| !t.is_empty())
        .map(|t| t.parse::<u32>().map_err(|e| format!("bad u32 '{t}': {e}")))
        .collect()
}

fn parse_decimal_list(s: &str) -> Result<Vec<Decimal>, String> {
    s.split(',')
        .map(|t| t.trim())
        .filter(|t| !t.is_empty())
        .map(|t| Decimal::from_str(t).map_err(|e| format!("bad decimal '{t}': {e}")))
        .collect()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tikr_paper::logs::init("error");

    // `--config <path>` extends the CLI args from a TOML file BEFORE
    // clap parses, so the TOML's pairs land in argv and clap's
    // last-wins behaviour means an explicit CLI flag still overrides
    // the TOML default. Hand-scanned because `--config` itself
    // wouldn't be visible inside `Args` until after parsing.
    let mut argv: Vec<String> = std::env::args().collect();
    if let Some(idx) = argv.iter().position(|a| a == "--config") {
        if idx + 1 >= argv.len() {
            return Err("--config requires a path argument".into());
        }
        let path = argv.remove(idx + 1);
        argv.remove(idx);
        let toml_args = toml_to_args(std::path::Path::new(&path))?;
        if !toml_args.is_empty() {
            info!(
                path,
                count = toml_args.len(),
                "loaded sweep config from TOML"
            );
        }
        // Insert TOML-derived args after argv[0] (the binary name) so
        // they're earlier in clap's sequence than any explicit CLI
        // flag — clap's last-wins gives CLI the final say.
        argv.splice(1..1, toml_args);
    }
    let mut args = Args::parse_from(argv);

    // Measure real round-trip latency to Binance USD-M once at startup and use
    // mean → submit/cancel latency, stddev → jitter (overriding the --sim-*
    // flags). Keeps the fill sim honest about in-flight/cancel staleness. One
    // probe applies to every preset. Falls back to the CLI flags on failure.
    if args.measure_latency {
        match tikr_paper::probe::measure_api_latency("https://fapi.binance.com", true, 10).await {
            Some((mean_ms, jitter_ms)) => {
                info!(
                    mean_ms,
                    jitter_ms,
                    samples = 10,
                    "measured venue latency (mean → submit/cancel, stddev → jitter)"
                );
                args.sim_submit_latency_ms = mean_ms;
                args.sim_cancel_latency_ms = mean_ms;
                args.sim_latency_jitter_ms = jitter_ms;
            }
            None => {
                eprintln!(
                    "warning: latency probe failed; using static --sim-submit-latency-ms {} \
                     / --sim-cancel-latency-ms {} / jitter {}. Pass --no-measure-latency to silence.",
                    args.sim_submit_latency_ms,
                    args.sim_cancel_latency_ms,
                    args.sim_latency_jitter_ms
                );
            }
        }
    }

    // Lock the balance-compounding config before any spawn fires.
    let initial = Decimal::from_str(&args.sim_initial_balance)?;
    let order_pct = Decimal::from_str(&args.sim_order_balance_pct)?;
    // Position cap is wallet-relative (balance × pct/100), exactly like the
    // live poller — NOT balance × leverage. Leverage only feeds the venue
    // margin backstop below.
    let max_pct = Decimal::from_str(&args.sim_max_position_pct)?;
    let _ = BALANCE_COMPOUNDING.set((initial, order_pct, max_pct));
    let inv_boost_pct = Decimal::from_str(&args.sim_inventory_boost_pct)?;
    let chase_pct = Decimal::from_str(&args.sim_avg_chase_boost_pct)?;
    // avg-chase (adding side) takes precedence over inventory-boost (reducing
    // side) — they're opposite directions sharing one runner slot.
    let inv_add_pct = Decimal::from_str(&args.sim_inventory_boost_add_pct)?;
    let inv_boost = if chase_pct > Decimal::ZERO {
        Some(InventoryBoostConfig {
            max_boost_pct: chase_pct,
            curve_exponent: Decimal::from_str(&args.sim_inventory_boost_curve)?,
            chase: true,
            profit_gated: false,
            profit_full_bps: Decimal::ZERO,
            add_boost_pct: Decimal::ZERO,
            add_full_bps: Decimal::ZERO,
        })
    } else if inv_boost_pct > Decimal::ZERO || inv_add_pct > Decimal::ZERO {
        Some(InventoryBoostConfig {
            max_boost_pct: inv_boost_pct,
            curve_exponent: Decimal::from_str(&args.sim_inventory_boost_curve)?,
            chase: false,
            profit_gated: args.sim_inventory_boost_profit_gated,
            profit_full_bps: Decimal::from_str(&args.sim_inventory_boost_profit_full_bps)?,
            add_boost_pct: inv_add_pct,
            add_full_bps: Decimal::from_str(&args.sim_inventory_boost_add_full_bps)?,
        })
    } else {
        None
    };
    let _ = INVENTORY_BOOST.set(inv_boost);

    // Bagger: start from preset(s), then apply any non-zero individual
    // overrides. Default-off when `--bagger` empty and no override set.
    let mut bagger_cfg = tikr_paper::bagger::BaggerConfig {
        size_gate_pct: Decimal::from_str(&args.bagger_size_gate_pct)?,
        exit_taker: args.bagger_exit_taker,
        flatten_full: args.bagger_flatten_full,
        ..Default::default()
    };
    if !args.bagger.trim().is_empty() {
        bagger_cfg.apply_preset(&args.bagger);
    }
    let cap = Decimal::from_str(&args.bagger_cap_pct)?;
    if cap > Decimal::ZERO {
        bagger_cfg.cap_pct = cap;
    }
    let sl = Decimal::from_str(&args.bagger_sl_pct)?;
    if sl > Decimal::ZERO {
        bagger_cfg.sl_pct = sl;
    }
    if args.bagger_deteriorate_secs > 0 {
        bagger_cfg.deteriorate_secs = args.bagger_deteriorate_secs;
    }
    let trail = Decimal::from_str(&args.bagger_trail_pct)?;
    if trail > Decimal::ZERO {
        bagger_cfg.trail_pct = trail;
    }
    let ftp = Decimal::from_str(&args.bagger_fixed_tp_pct)?;
    if ftp > Decimal::ZERO {
        bagger_cfg.fixed_tp_pct = ftp;
    }
    let egb = Decimal::from_str(&args.bagger_equity_giveback_pct)?;
    if egb > Decimal::ZERO {
        bagger_cfg.equity_giveback_pct = egb;
    }
    let pflat = Decimal::from_str(&args.bagger_pnl_flat_pct)?;
    if pflat > Decimal::ZERO {
        bagger_cfg.pnl_flat_pct = pflat;
    }
    let invflat = Decimal::from_str(&args.bagger_inv_flat_wallet_pct)?;
    if invflat > Decimal::ZERO {
        bagger_cfg.inv_flat_wallet_pct = invflat;
    }
    bagger_cfg.inv_flat_require_profit = args.bagger_inv_flat_require_profit;
    if args.bagger_periodic_flatten_secs > 0 {
        bagger_cfg.periodic_flatten_secs = args.bagger_periodic_flatten_secs;
        bagger_cfg.periodic_flatten_frac = Decimal::from_str(&args.bagger_periodic_flatten_frac)?;
    }
    let wtp = Decimal::from_str(&args.bagger_wallet_tp_pct)?;
    let wsl = Decimal::from_str(&args.bagger_wallet_sl_pct)?;
    if wtp > Decimal::ZERO || wsl > Decimal::ZERO {
        bagger_cfg.wallet_tp_pct = wtp;
        bagger_cfg.wallet_sl_pct = wsl;
        bagger_cfg.wallet_flat_frac = Decimal::from_str(&args.bagger_wallet_flat_frac)?;
    }
    let plock = Decimal::from_str(&args.bagger_profit_lock_pct)?;
    if plock > Decimal::ZERO {
        bagger_cfg.profit_lock_pct = plock;
    }
    let llock = Decimal::from_str(&args.bagger_loss_lock_pct)?;
    if llock > Decimal::ZERO {
        bagger_cfg.loss_lock_pct = llock;
    }
    let bpcut = Decimal::from_str(&args.bagger_bp_flat_pct)?;
    if bpcut > Decimal::ZERO {
        bagger_cfg.bp_flat_pct = bpcut;
        bagger_cfg.bp_flat_frac = Decimal::from_str(&args.bagger_bp_flat_frac)?;
    }
    let avgtp = Decimal::from_str(&args.bagger_avg_tp_bps)?;
    if avgtp > Decimal::ZERO {
        bagger_cfg.avg_tp_bps = avgtp;
        bagger_cfg.avg_tp_frac = Decimal::from_str(&args.bagger_avg_tp_frac)?;
    }
    let _ = BAGGER.set(bagger_cfg);

    // Isolated-margin liquidation model. Leverage drives the liq distance
    // (1/lev below entry for longs); off unless explicitly armed so the
    // default backtest keeps its no-liquidation behaviour.
    // SPOT mode: never liquidate (no margin account).
    let liq_cfg = if args.liquidation && !args.spot {
        let leverage = Decimal::from_str(&args.leverage)?;
        Some(LiquidationConfig {
            leverage,
            maint_margin_rate: Decimal::from_str(&args.liq_maint_margin_rate)?,
            close_fee_bps: args.liq_close_fee_bps,
        })
    } else {
        None
    };
    let _ = LIQUIDATION.set(liq_cfg);
    let _ = EQUITY_CSV_EVERY_N.set(args.equity_csv_every_n_events.max(1));

    if !args.data_root.is_empty() {
        return run_basket(args).await;
    }
    run_sweep(args).await
}

/// Discover symbol subdirs under `data_root`, filter via `symbols_filter`
/// when provided, and run a full sweep per symbol with the per-symbol
/// `data_dir` + `symbol` overrides. Prints each symbol's table inline
/// (delegated to `run_sweep` per call). Cross-symbol summary aggregation
/// lives here — currently a placeholder banner; deeper aggregation
/// lands when results are surfaced back to the basket layer.
async fn run_basket(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let root = std::path::Path::new(&args.data_root);
    if !root.exists() {
        return Err(format!("--data-root path not found: {}", root.display()).into());
    }
    let allow: Option<std::collections::HashSet<String>> = {
        let filter = args.symbols_filter.trim();
        if filter.is_empty() {
            None
        } else {
            Some(
                filter
                    .split(',')
                    .map(|s| s.trim().to_uppercase())
                    .filter(|s| !s.is_empty())
                    .collect(),
            )
        }
    };
    // Discover subdirs whose name ends in a known quote-asset suffix.
    let mut symbols: Vec<(String, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let upper = name.to_uppercase();
        let known_quote = ["USDT", "USDC", "BUSD", "TUSD"]
            .iter()
            .any(|q| upper.ends_with(q));
        if !known_quote {
            continue;
        }
        if let Some(ref a) = allow
            && !a.contains(&upper)
        {
            continue;
        }
        symbols.push((upper, path));
    }
    symbols.sort_by(|a, b| a.0.cmp(&b.0));
    if symbols.is_empty() {
        return Err(format!(
            "no symbol subdirs found under {} (filter={:?})",
            root.display(),
            allow
        )
        .into());
    }
    if args.score_dump {
        return run_score_dump(&args, &symbols);
    }
    info!(
        symbol_count = symbols.len(),
        root = %root.display(),
        "basket sweep starting"
    );
    let mut per_symbol: Vec<(String, Vec<(String, PaperReport)>)> = Vec::new();
    for (i, (sym, dir)) in symbols.iter().enumerate() {
        let body = format!("[{}/{}] {sym}  ({})", i + 1, symbols.len(), dir.display());
        // Banner sized to the content so the right edge always aligns.
        let bar_len = body.chars().count() + 4;
        let bar: String = "═".repeat(bar_len);
        println!("\n╔{bar}╗");
        println!("║  {body}  ║");
        println!("╚{bar}╝");
        let mut sub = args.clone();
        sub.symbol = sym.clone();
        sub.data_dir = dir.clone();
        // Per-symbol liq subdir if the user pointed `--liq-data-dir` at
        // a basket root too. Same `<liq_root>/<SYMBOL>/` convention.
        if !sub.liq_data_dir.is_empty() {
            let liq_per_sym = std::path::Path::new(&sub.liq_data_dir).join(sym);
            if liq_per_sym.exists() {
                sub.liq_data_dir = liq_per_sym.to_string_lossy().to_string();
            }
        }
        // Clear data_root so the inner call doesn't recurse.
        sub.data_root = String::new();
        sub.symbols_filter = String::new();
        // Per-symbol equity CSV subdir so basket runs don't collide.
        if !sub.equity_csv_dir.is_empty() {
            sub.equity_csv_dir = std::path::Path::new(&sub.equity_csv_dir)
                .join(sym)
                .to_string_lossy()
                .to_string();
        }
        match run_sweep_collect(sub).await {
            Ok(results) => per_symbol.push((sym.clone(), results)),
            Err(e) => {
                eprintln!("WARN: symbol {sym} sweep failed: {e} — continuing");
                per_symbol.push((sym.clone(), Vec::new()));
            }
        }
    }

    // Cross-symbol summary: best (highest-NET) preset per symbol +
    // total basket NET. Skipped when only one symbol contributed
    // results (the per-symbol table already shows the same info).
    print_basket_summary(&per_symbol, args.sim_max_position_notional);
    Ok(())
}

/// `grid_vol` selection score (bps) over one window of closes:
/// `(path − net_penalty·net) / first × 10_000`, where `path` = summed
/// |close-to-close| and `net` = |last − first|. Mirrors the live
/// `apps/tikr/src/rampage.rs::grid_vol_bps`. Pure chop → path≫net → high;
/// clean trend → path≈net → penalty drives it ≤0 (the live `>0` gate rejects).
fn grid_vol_window(closes: &[Decimal], net_penalty: Decimal) -> Option<Decimal> {
    if closes.len() < 2 {
        return None;
    }
    let base = *closes.first()?;
    if base <= Decimal::ZERO {
        return None;
    }
    let net = (*closes.last()? - base).abs();
    let mut path = Decimal::ZERO;
    for pair in closes.windows(2) {
        path += (pair[1] - pair[0]).abs();
    }
    Some(((path - net_penalty * net) / base) * Decimal::from(10_000))
}

/// `--score-dump`: reproduce the live rampage `grid_vol` selection metric
/// offline. For each symbol, build `score_bucket_secs` mid "closes", slide a
/// `score_window`-candle window across them, and report — per `net_penalty` —
/// the MEAN window score (bps) and the fraction of windows that clear the
/// live `>0` admission gate. Lets the operator pick a `net_penalty` that keeps
/// chop markets and culls trend markets before touching the live config.
fn run_score_dump(
    args: &Args,
    symbols: &[(String, PathBuf)],
) -> Result<(), Box<dyn std::error::Error>> {
    let penalties: Vec<Decimal> = args
        .score_net_penalties
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(Decimal::from_str)
        .collect::<Result<_, _>>()?;
    if penalties.is_empty() {
        return Err("--score-net-penalties parsed to empty".into());
    }
    let window = args.score_window.max(2);
    println!(
        "\ngrid_vol score dump — bucket={}s window={} candles  (cell = mean window bps | %windows >0 gate)",
        args.score_bucket_secs, window
    );
    // Header.
    print!("{:<10} {:>8} {:>9}", "symbol", "closes", "range%");
    for k in &penalties {
        print!("  {:>15}", format!("k={}", k));
    }
    println!();

    // Collected (symbol, mean_score_at_each_k) for a final ranking line.
    for (sym, dir) in symbols {
        // The metric is a ratio of price moves, so absolute tick cancels — but
        // the parquet loader ROUNDS price/tick to i64 ticks, so a coarse tick
        // collapses sub-dollar prices to 0. Use 1e-8 to preserve resolution for
        // any symbol (ZEC ~$400 → 4e10 ticks, fits i64). Single-symbol per dir.
        let tick = Decimal::new(1, 8);
        let base = sym
            .trim_end_matches("USDT")
            .trim_end_matches("USDC")
            .trim_end_matches("BUSD")
            .trim_end_matches("TUSD");
        let symbol = Symbol {
            base: Asset::new(base),
            quote: Asset::new("USDC"),
            venue: VenueId::new("binance"),
            kind: MarketKind::Perp,
        };
        let loaded = match LoadedReplayData::load(ReplayConfig {
            heartbeat_ms: 1000,
            symbols: vec![symbol],
            data_dir: dir.clone(),
            tick_size: tick,
            allow_seq_gaps: true,
        }) {
            Ok(d) => d,
            Err(e) => {
                println!("{sym:<10}  load failed: {e}");
                continue;
            }
        };
        let closes = loaded.minute_close_mids(args.score_bucket_secs);
        let series = closes.into_iter().next().unwrap_or_default();
        if series.len() < window {
            println!(
                "{:<10} {:>8} {:>9}  (fewer than {} closes — skipped)",
                sym,
                series.len(),
                "—",
                window
            );
            continue;
        }
        // range% over the whole series (max-min)/first.
        let first = series[0];
        let (mut lo, mut hi) = (series[0], series[0]);
        for &c in &series {
            if c < lo {
                lo = c;
            }
            if c > hi {
                hi = c;
            }
        }
        let range_pct = if first > Decimal::ZERO {
            (hi - lo) / first * Decimal::from(100)
        } else {
            Decimal::ZERO
        };
        print!("{:<10} {:>8} {:>8.2}", sym, series.len(), range_pct);
        for k in &penalties {
            let mut sum = Decimal::ZERO;
            let mut passed = 0usize;
            let mut scored = 0usize;
            for w in series.windows(window) {
                if let Some(s) = grid_vol_window(w, *k) {
                    sum += s;
                    scored += 1;
                    if s > Decimal::ZERO {
                        passed += 1;
                    }
                }
            }
            // Divide by windows that actually produced a score — skipped
            // windows (leading zero-mids) would deflate the mean and %>0.
            let (mean, pass_pct) = if scored > 0 {
                (
                    sum / Decimal::from(scored as u64),
                    (passed as f64 / scored as f64) * 100.0,
                )
            } else {
                (Decimal::ZERO, 0.0)
            };
            print!("  {:>9.1}|{:>3.0}%", mean, pass_pct);
        }
        println!();
    }
    println!(
        "\nLive gate admits a window only when score > 0. A symbol with low %>0 \n\
         at a given k would be REJECTED most cycles → pick the smallest k that \n\
         pushes the trend markets' %>0 toward 0 while chop stays high."
    );
    Ok(())
}

/// Per-symbol best preset + basket NET sum. Empty result vectors
/// (symbol whose sweep failed) contribute zero to the basket but show
/// `—` in the per-symbol cells so the operator sees the gap.
fn print_basket_summary(per_symbol: &[(String, Vec<(String, PaperReport)>)], per_bot_cap: f64) {
    let non_empty = per_symbol.iter().filter(|(_, r)| !r.is_empty()).count();
    if non_empty < 2 {
        return;
    }
    println!();
    let body = "BASKET SUMMARY — best preset per symbol + total NET";
    let bar_len = body.chars().count() + 4;
    let bar: String = "═".repeat(bar_len);
    println!("╔{bar}╗");
    println!("║  {body}  ║");
    println!("╚{bar}╝");
    // Build rows for render_mysql_table — first column left-aligned
    // (symbol), rest right-aligned numeric. TOTAL row goes through the
    // same renderer so column widths stay consistent.
    let mut rows: Vec<Vec<String>> = Vec::with_capacity(per_symbol.len() + 1);
    let mut total_net = 0.0;
    let mut total_volume = 0.0;
    let mut sum_peak = 0.0;
    // ROI/day extrapolates each symbol's ROI over its own backtest span to a
    // 24h basis: `roi% × 86400 / sim_duration_secs`. The basket total sums each
    // symbol's per-day NET (net × 86400/span) so symbols with different spans
    // are each annualized on their own clock before being pooled.
    let mut total_daily_net = 0.0;
    // ROI uses the operator's allocated capital per bot, NOT the peak
    // observed in the run. Allocation is what the wallet reserves; the
    // peak is just the high-water mark of how much of that allocation
    // got used. A bot that earns $5 on a $500 allocation has 1% ROI
    // regardless of whether it actually deployed all $500 or only $300
    // — the operator still tied up $500 of margin to run it. When
    // `per_bot_cap == 0` (operator passed no `--sim-max-position-notional`)
    // we fall back to peak so the cell still renders something useful.
    let cap_denom = if per_bot_cap > 0.0 { per_bot_cap } else { 0.0 };
    for (sym, results) in per_symbol {
        if let Some((name, report)) = results.iter().max_by(|(_, a), (_, b)| {
            decimal_to_f64(&a.net.0)
                .partial_cmp(&decimal_to_f64(&b.net.0))
                .unwrap_or(std::cmp::Ordering::Equal)
        }) {
            let net = decimal_to_f64(&report.net.0);
            let volume = decimal_to_f64(&report.buy_volume_usdt.0)
                + decimal_to_f64(&report.sell_volume_usdt.0);
            let peak = decimal_to_f64(&report.peak_position_usdt.0);
            let denom = if cap_denom > 0.0 { cap_denom } else { peak };
            let span_secs = report.sim_duration_secs as f64;
            let roi = if denom > 0.0 {
                format!("{:.3}", net / denom * 100.0)
            } else {
                "—".to_string()
            };
            // Per-day extrapolation: scale this symbol's ROI by 24h/span.
            let roi_day = if denom > 0.0 && span_secs > 0.0 {
                format!("{:.3}", net / denom * 100.0 * 86_400.0 / span_secs)
            } else {
                "—".to_string()
            };
            total_net += net;
            total_volume += volume;
            sum_peak += peak;
            if span_secs > 0.0 {
                total_daily_net += net * 86_400.0 / span_secs;
            }
            rows.push(vec![
                sym.clone(),
                format!("{:.4}", net),
                report.fills_emitted.to_string(),
                format!("{:.0}", volume),
                format!("{:.0}", peak),
                roi,
                roi_day,
                name.clone(),
            ]);
        } else {
            rows.push(vec![
                sym.clone(),
                "—".to_string(),
                "—".to_string(),
                "—".to_string(),
                "—".to_string(),
                "—".to_string(),
                "—".to_string(),
                "(no results)".to_string(),
            ]);
        }
    }
    // Total ROI = total_net / (per_bot_cap × num_bots). Denominator is
    // the operator's wallet allocation — what they tied up to run the
    // basket, regardless of how much each bot actually deployed at peak.
    // Falls back to sum_peak when no explicit cap was set (matches
    // per-symbol fallback above).
    let total_capital = if cap_denom > 0.0 {
        cap_denom * per_symbol.len() as f64
    } else {
        sum_peak
    };
    let total_roi = if total_capital > 0.0 {
        format!("{:.3}", total_net / total_capital * 100.0)
    } else {
        "—".to_string()
    };
    // Basket per-day ROI: sum of each symbol's span-normalized daily NET over
    // the pooled capital. Differs from `total_roi × 24/span` whenever symbols
    // have unequal spans.
    let total_roi_day = if total_capital > 0.0 {
        format!("{:.3}", total_daily_net / total_capital * 100.0)
    } else {
        "—".to_string()
    };
    rows.push(vec![
        "TOTAL".to_string(),
        format!("{:.4}", total_net),
        String::new(),
        format!("{:.0}", total_volume),
        format!("{:.0}", sum_peak),
        total_roi,
        total_roi_day,
        String::new(),
    ]);
    let headers = [
        "symbol", "NET", "fills", "volume", "peak_pos", "ROI%", "ROI/day%", "preset",
    ];
    render_mysql_table(&headers, &rows);
    let roi_note = if cap_denom > 0.0 {
        format!(
            "ROI% = NET / allocated_capital  (per_bot_cap=${:.0}, basket={}×${:.0}=${:.0})",
            cap_denom,
            per_symbol.len(),
            cap_denom,
            total_capital,
        )
    } else {
        "ROI% = NET / peak_pos (no --sim-max-position-notional set; falling back to peak)"
            .to_string()
    };
    println!("(TOTAL row: volume + peak_pos summed; {roi_note})");
    println!("(ROI/day% = ROI% extrapolated to 24h per symbol's own backtest span)");
}

async fn run_sweep(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let _ = run_sweep_collect(args).await?;
    Ok(())
}

/// Body of `run_sweep`, but returns the sorted/filtered results so
/// basket mode can aggregate across symbols. Single-symbol path stays
/// at `run_sweep` for the void return + side-effect printing.
async fn run_sweep_collect(
    args: Args,
) -> Result<Vec<(String, PaperReport)>, Box<dyn std::error::Error>> {
    let (base_str, quote_str) = split_symbol(&args.symbol);
    let symbol = Symbol {
        base: Asset::new(base_str),
        quote: Asset::new(quote_str),
        venue: VenueId::new("binance"),
        kind: MarketKind::Perp,
    };

    let size_per_quote = Size(Decimal::from_str(&args.size)?);
    // Auto-detect tick + step when either is set to "auto". Static map
    // covers the major Binance USD-M perps; falls back to parquet sniff
    // for unknown symbols.
    let (auto_tick, auto_step) = if args.tick_size == "auto" || args.step_size == "auto" {
        match tikr_backtest::grid_detect::detect_grid(&args.data_dir, &args.symbol) {
            Ok((t, s)) => {
                info!(tick = %t, step = %s, symbol = %args.symbol, "auto-detected grid");
                (Some(t), Some(s))
            }
            Err(e) => {
                return Err(format!(
                    "auto-detect failed for {}: {e}; pass --tick-size + --step-size explicitly",
                    args.symbol
                )
                .into());
            }
        }
    } else {
        (None, None)
    };
    let base_tick = if args.tick_size == "auto" {
        auto_tick.unwrap()
    } else {
        Decimal::from_str(&args.tick_size)?
    };
    let base_lot_step = if args.step_size == "auto" {
        auto_step.unwrap()
    } else if args.step_size.trim().is_empty() {
        base_tick
    } else {
        Decimal::from_str(args.step_size.trim())?
    };
    // exchangeInfo autodetect (authoritative venue filters). When on and the
    // fetch succeeds it OVERRIDES the data-derived tick/step and supplies the
    // venue min_notional (which the parquet sniff cannot provide), mirroring
    // the live bot's per-symbol filters. On failure, fall back to the
    // data-derived tick/step with a zero min_notional.
    let (tick, lot_step, min_notional) = if args.autodetect_filters {
        match autodetect_filters(args.venue_env, &args.symbol).await {
            Some((t, s, mn)) => {
                let t = Decimal::from_str(&t)?;
                let s = Decimal::from_str(&s)?;
                let mn = Decimal::from_str(&mn)?;
                info!(
                    tick = %t, step = %s, min_notional = %mn, symbol = %args.symbol,
                    env = ?args.venue_env,
                    "autodetected filters from exchangeInfo (overrides data-derived tick/step)"
                );
                (t, s, mn)
            }
            None => {
                warn!(
                    symbol = %args.symbol, env = ?args.venue_env,
                    "exchangeInfo autodetect failed; using data-derived tick/step + zero min_notional"
                );
                (base_tick, base_lot_step, Decimal::ZERO)
            }
        }
    } else {
        (base_tick, base_lot_step, Decimal::ZERO)
    };
    // Publish the resolved min_notional for the RunnerConfig builders (run_one
    // / spawn_preset_with_liqs) — they mirror the live bot's runner-level
    // below-min suppression. Set per-symbol; basket runs symbols serially.
    *RUNNER_MIN_NOTIONAL.lock().unwrap() = min_notional;
    let fees = VenueFees {
        maker_bps: args.maker_bps,
        taker_bps: args.taker_bps,
    };
    // Binance Futures USD-M with BNB-pay enabled = 10% discount on both
    // sides → 1.8 bps maker, 4.5 bps taker (rounded). See [[binance-fees]].
    let bnb_fees = VenueFees {
        maker_bps: ((args.maker_bps * 9) as f64 / 10.0).round() as i32,
        taker_bps: ((args.taker_bps as f64 * 0.9).round()) as u32,
    };
    let ewma = EwmaConfig {
        half_life_sec: 60.0,
        initial_var: Decimal::from_str("0.000001")?,
    };

    // Skim mode (per-preset, shared config). Disabled when budget==0.
    let skim_cfg: Option<SkimConfig> = if args.budget > 0.0 {
        Some(SkimConfig {
            budget: Decimal::try_from(args.budget)?,
            skim_pct: Decimal::try_from(args.skim_pct / 100.0)?,
            skim_ratio: Decimal::try_from(args.skim_ratio)?,
        })
    } else {
        None
    };
    // Perp funding model. Disabled when rate == 0. CLI takes integer bps per
    // 8h; convert to the per-interval fraction the runner expects.
    // SPOT mode: no funding (no margin account).
    let funding_cfg: Option<FundingConfig> = if args.funding_bps_per_8h != 0 && !args.spot {
        Some(FundingConfig {
            interval_secs: 28_800,
            rate_per_interval: Decimal::from(args.funding_bps_per_8h) / Decimal::from(10_000),
        })
    } else {
        None
    };

    // EXCHANGE-layer hard cap (synthetic -2019), simulating the Binance margin
    // engine: a position may not exceed `balance × leverage` (margin
    // available). This is the venue backstop. The tighter BOT-layer wallet cap
    // (`balance × max_position_pct / 100`) is enforced separately, at order
    // placement, inside the runner. Falls back to the explicit
    // `--sim-max-position-notional` when compounding is off.
    let (bc_initial, bc_order_pct, bc_max_pct) = balance_compounding();
    let leverage = Decimal::from_str(&args.leverage)?;
    // Explicit FIXED position cap (USDT). The `%`-of-wallet cap and the
    // buying-power limit are both handled DYNAMICALLY in the fill sim
    // (`max_position_frac` + `leverage` vs the running wallet), so this is only
    // the optional hard-dollar override.
    let hard_position_cap = if args.sim_max_position_notional > 0.0 {
        Some(Decimal::try_from(args.sim_max_position_notional)?)
    } else {
        None
    };
    info!(
        initial_balance = %bc_initial,
        order_balance_pct = %bc_order_pct,
        bot_position_cap_usdt = %(bc_initial * bc_max_pct / Decimal::from(100)),
        exchange_margin_cap_usdt = ?hard_position_cap,
        leverage = %leverage,
        "balance sizing (bot wallet cap enforced at order placement; exchange = balance×leverage)"
    );
    let sim_cfg_template = FillSimConfig {
        submit_latency_ms: args.sim_submit_latency_ms,
        cancel_latency_ms: args.sim_cancel_latency_ms,
        fees,
        max_position_notional_usdt: hard_position_cap,
        // Backtest the venue's real buying-power margin gate: orders whose
        // worst-case position would exceed wallet × leverage are rejected.
        leverage,
        // Strategy `%`-of-wallet position cap, DYNAMIC vs the running wallet
        // (grows with the account). `max_position_pct` (e.g. 300) → 3.0.
        max_position_frac: bc_max_pct / Decimal::from(100),
        silent_cancel_rate_per_min: args.sim_silent_cancel_rate_per_min,
        rng_seed: args.sim_rng_seed,
        latency_jitter_ms: args.sim_latency_jitter_ms,
        // Mirror the live venue's per-symbol open-order filter so sweeps stay
        // realistic and place-and-never-cancel presets can't accumulate orders
        // unboundedly (which previously hung the suite). `0` disables.
        max_open_orders: if args.sim_max_open_orders > 0 {
            Some(args.sim_max_open_orders)
        } else {
            None
        },
        queue_cancel_decay_per_sec: args.sim_queue_cancel_decay_per_sec,
        // SPOT mode flag: set later via the SPOT_SEED global when --spot is active.
        // `run_one` / `spawn_preset_with_liqs` read SPOT_SEED and set this to `true`
        // when a seed is present.
        spot: false,
    };
    // All flat-notional strategies size from the single `--notional` knob —
    // EXCEPT when balance-compounding is on (the default), where the per-order
    // notional is wallet-relative (`balance × order_balance_pct / 100`), just
    // like the live bot. Seed the strategies with that value so they honor the
    // order-size pct from the first order (the runner only republishes notional
    // on subsequent balance *changes*, so the initial value must be correct at
    // construction — otherwise strategies would trade their static `--notional`
    // until the balance drifted enough to trigger an update). Mirrors how
    // backtest seeds `notional_per_order`.
    let (nbc_initial, nbc_order_pct, nbc_max_pct) = balance_compounding();
    let notional = if nbc_initial > Decimal::ZERO && nbc_order_pct > Decimal::ZERO {
        (nbc_initial * nbc_order_pct / Decimal::from(100)).round_dp(8)
    } else {
        Decimal::from_str(&args.notional)?
    };
    // Wallet position cap seeded into strategies that use it internally (Wave's
    // inventory skew + own suppress logic need the cap value; the runner still
    // enforces it centrally regardless). `0` when compounding is off.
    let bot_position_cap = if nbc_initial > Decimal::ZERO && nbc_order_pct > Decimal::ZERO {
        (nbc_initial * nbc_max_pct / Decimal::from(100)).round_dp(8)
    } else {
        Decimal::ZERO
    };
    let simple_gap_notional = notional;
    let flat_mm_notional = notional;
    let keel_notional = notional;
    let ladder_reentry_notional = notional;
    let micro_mean_reversion_notional = notional;
    let tide_notional = notional;
    let wave_notional = notional;
    // Per-strategy notional flags fall back to the global `--notional` when left
    // at the `0` default, so `--notional` is honored across every algo unless a
    // strategy-specific override is explicitly set.
    let spread_scalp_notional = {
        let n = Decimal::from_str(&args.spread_scalp_notional)?;
        if n > Decimal::ZERO { n } else { notional }
    };
    let spread_scalp_max_pos = Decimal::from_str(&args.spread_scalp_max_pos_usdt)?;
    let spread_scalp_tp_usdt = Decimal::from_str(&args.spread_scalp_take_profit_usdt)?;
    let sg_regime_eff_threshold = Decimal::from_str(&args.sg_regime_efficiency_threshold)?;
    let sg_max_pos = Decimal::from_str(&args.sg_max_pos_usdt)?;
    let lg_max_pos = Decimal::from_str(&args.lg_max_pos_usdt)?;
    let liq_notional = {
        let n = Decimal::from_str(&args.liq_notional)?;
        if n > Decimal::ZERO { n } else { notional }
    };
    let liq_arm_threshold = Decimal::from_str(&args.liq_arm_threshold_usdt)?;
    let liq_arm_dominance = Decimal::from_str(&args.liq_arm_dominance)?;
    let liq_max_pos = Decimal::from_str(&args.liq_max_pos_usdt)?;
    let spread_scalp_adverse_threshold =
        Decimal::from_str(&args.spread_scalp_adverse_threshold_bps)?;

    // Load + sort + validate parquet once; share across all presets via Arc.
    let load_start = std::time::Instant::now();
    let shared_data = LoadedReplayData::load(ReplayConfig {
        heartbeat_ms: args.heartbeat_ms,
        symbols: vec![symbol.clone()],
        data_dir: args.data_dir.clone(),
        tick_size: tick,
        allow_seq_gaps: true,
    })?;
    let span_hours = shared_data
        .ts_span_ns()
        .map(|(f, l)| (l.saturating_sub(f)) as f64 / 1e9 / 3600.0)
        .unwrap_or(0.0);
    info!(
        events = shared_data.len(),
        elapsed_ms = load_start.elapsed().as_millis() as u64,
        data_span_hours = format!("{span_hours:.2}"),
        "parquet load done"
    );

    // Spread-gate pre-check: scan the loaded book to derive `(median, max)`
    // observed top-of-book spread in bps. Any spread-gated preset whose
    // `min_spread_bps` exceeds the max-observed spread provably never
    // satisfies its gate on this dataset, so the runner pre-skips it +
    // prints a one-line summary instead of spawning a guaranteed 0-fill
    // task. `max_observed_spread_bps` is `Decimal::ZERO` when the dataset
    // has no completed snapshots (heartbeat-only fixtures).
    let (median_spread_bps, max_observed_spread_bps) = shared_data
        .book_spread_stats_bps()
        .unwrap_or((Decimal::ZERO, Decimal::ZERO));
    if max_observed_spread_bps > Decimal::ZERO {
        info!(
            median_bps = %median_spread_bps,
            max_bps = %max_observed_spread_bps,
            "book spread profile (presets with min_spread_bps > max will be skipped)"
        );
    }
    let mut skipped_presets: Vec<String> = Vec::new();

    // Equity-curve CSV root resolution. Create the dir up front so the
    // per-preset opens don't all race the mkdir. Empty arg → disabled.
    let equity_csv_dir: Option<PathBuf> = if args.equity_csv_dir.is_empty() {
        None
    } else {
        let p = PathBuf::from(&args.equity_csv_dir);
        if let Err(e) = std::fs::create_dir_all(&p) {
            eprintln!(
                "WARN: equity_csv_dir create failed: {} ({}); curve export disabled",
                p.display(),
                e
            );
            None
        } else {
            info!(dir = %p.display(), "equity curve CSV export enabled");
            Some(p)
        }
    };

    // Append a synthetic retrace-to-origin tail to the shared data (after the
    // span/spread pre-checks, which must see the real data). Each preset's
    // runner snapshots the REAL report at the boundary, then replays the tail so
    // a held bag round-trips out → `projected_net`. Boundary ts is published for
    // the RunnerConfig builders.
    // Retrace granularity is data-derived (median observed mid-move).
    //
    // SPOT mode SKIPS the tail entirely: projNET is a futures bag-round-trip
    // device, but the synthetic walk-back to origin makes the spot grid TRADE
    // against a price move that never happened (e.g. WLD really ended +28%, but
    // the tail dragged the synthetic price back down, draining cash buying the
    // fake crash and marking val@mkt at the reverted price). Spot must evaluate
    // on the REAL data end only.
    let (shared_data, retrace_boundary_ts) = if args.spot {
        (shared_data, None)
    } else {
        shared_data.with_retrace_tail()
    };
    *RETRACE_BOUNDARY_TS.lock().unwrap() = retrace_boundary_ts;

    // SPOT account mode: derive THIS symbol's P0 from its own first mid, then
    // compute the (cash0, units0, p0) triple that splits the initial balance
    // according to --spot-asset-pct. This function runs once per symbol;
    // `shared_data` holds only `symbol`, so `closes` is that symbol's series.
    // The seed is keyed by symbol — a basket of mixed-price coins each gets its
    // own P0 (see SPOT_SEED docs).
    if args.spot {
        let closes = shared_data.minute_close_mids(1);
        let p0_opt: Option<Decimal> = closes
            .iter()
            .flat_map(|sym_closes| sym_closes.iter())
            .copied()
            .find(|&p| p > Decimal::ZERO);
        if let Some(p0) = p0_opt {
            let initial = balance_compounding().0;
            let asset_pct = Decimal::from_str(&args.spot_asset_pct).unwrap_or(Decimal::from(50));
            let cash_seed =
                (initial * (Decimal::from(100) - asset_pct) / Decimal::from(100)).round_dp(8);
            let units_seed = (initial * asset_pct / Decimal::from(100) / p0).round_dp(8);
            info!(
                symbol = %symbol.base.0,
                p0 = %p0,
                cash_seed = %cash_seed,
                units_seed = %units_seed,
                asset_pct = %asset_pct,
                "SPOT mode: seeding account"
            );
            spot_seed_map()
                .lock()
                .unwrap()
                .insert(symbol.clone(), (cash_seed, units_seed, p0));
        } else {
            eprintln!(
                "WARN: --spot active but no mid price found for {}; running it in futures mode",
                symbol.base.0
            );
        }
    }

    // Build all preset handles up front; each runs as a tokio task. The
    // multi-thread runtime fans them across cores. State dirs are unique
    // per preset (derived from the preset name) so concurrent snapshot /
    // resume writes don't collide.
    // JoinSet (vs Vec<JoinHandle>) so the await loop drains in
    // COMPLETION order — the progress line for a fast preset isn't
    // queued behind a slow earlier one. Per-preset wall-clock is
    // measured inside the spawned task + returned with the report.
    let mut handles: JoinSet<(String, PaperReport, std::time::Duration)> = JoinSet::new();
    let allow = parse_strategies(&args.strategies);
    if let Some(set) = &allow {
        info!(allowed = ?set, "strategy filter active — only listed categories will run");
    }
    // Install the global concurrency limiter on first call. Subsequent
    // sweeps (basket mode iterates per symbol) reuse the existing
    // semaphore — `set` only succeeds once. When `--parallel 0`,
    // SWEEP_LIMITER stays empty and every preset runs immediately.
    if args.parallel > 0 {
        let _ = SWEEP_LIMITER.set(Arc::new(tokio::sync::Semaphore::new(args.parallel)));
    }

    // Load liq parquet once if a dir is provided + LiqFade is requested.
    // The Vec is cloned into a fresh mpsc channel per preset so each LiqFade
    // sweep gets its own pre-loaded receiver.
    let liq_events: Vec<tikr_core::LiqEvent> =
        if !args.liq_data_dir.is_empty() && included("liq-fade", &allow) {
            let dir = std::path::Path::new(&args.liq_data_dir);
            match tikr_backtest::liq_replay::LiqEventStream::load(dir, &args.symbol) {
                Ok(s) => {
                    info!(
                        liq_events = s.len(),
                        dir = %dir.display(),
                        "loaded liq parquet for LiqFade"
                    );
                    s.into_events()
                }
                Err(e) => {
                    eprintln!(
                        "WARN: failed to load liq dir {}: {e}; LiqFade preset will see no liqs",
                        dir.display()
                    );
                    Vec::new()
                }
            }
        } else {
            Vec::new()
        };

    if included("avellaneda-stoikov", &allow) {
        for g in parse_decimal_list(&args.as_gamma_list)? {
            for sbps in parse_u32_list(&args.as_spread_bps_list)? {
                for hz in parse_u32_list(&args.as_horizon_sec_list)? {
                    spawn_preset(
                        &mut handles,
                        &shared_data,
                        &symbol,
                        &format!("A-S γ={g} {sbps}bps h={hz}"),
                        AvellanedaStoikov::new(AvellanedaStoikovConfig {
                            gamma: g,
                            base_spread_bps: sbps,
                            horizon_sec: hz as u64,
                            size_per_quote,
                            notional_per_quote: (notional > Decimal::ZERO).then_some(notional),
                            step_size: lot_step,
                            min_requote_interval_ms: 1000,
                            level_step_bps: 1,
                            volatility: ewma.clone(),
                        }),
                        fees,
                        skim_cfg,
                        funding_cfg,
                        sim_cfg_template.clone(),
                        equity_csv_dir.clone(),
                    );
                }
            }
        }
    }
    if included("glft", &allow) {
        for g in parse_decimal_list(&args.glft_gamma_list)? {
            for sbps in parse_u32_list(&args.glft_spread_bps_list)? {
                for rqms in parse_u32_list(&args.glft_requote_ms_list)? {
                    for lstep in parse_u32_list(&args.glft_level_step_bps_list)? {
                        for hl in parse_decimal_list(&args.glft_ewma_halflife_list)? {
                            let hl_f64 = hl.to_string().parse::<f64>().unwrap_or(60.0);
                            spawn_preset(
                                &mut handles,
                                &shared_data,
                                &symbol,
                                &format!("GLFT γ={g} {sbps}bps rq={rqms} ls={lstep} hl={hl}"),
                                Glft::new(GlftConfig {
                                    gamma: g,
                                    base_spread_bps: sbps,
                                    size_per_quote,
                                    notional_per_quote: (notional > Decimal::ZERO)
                                        .then_some(notional),
                                    step_size: lot_step,
                                    min_requote_interval_ms: rqms as u64,
                                    level_step_bps: lstep,
                                    volatility: EwmaConfig {
                                        half_life_sec: hl_f64,
                                        initial_var: ewma.initial_var,
                                    },
                                }),
                                fees,
                                skim_cfg,
                                funding_cfg,
                                sim_cfg_template.clone(),
                                equity_csv_dir.clone(),
                            );
                        }
                    }
                }
            }
        }
    }
    if included("top-of-book", &allow) {
        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB improve=1 noskew",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 0,
                skew_unit: Size(Decimal::from(1)),
                max_imbalance_ticks: 0,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );

        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB pure-join",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1_000_000,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 0,
                skew_unit: Size(Decimal::from(1)),
                max_imbalance_ticks: 0,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );

        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB improve=1 skew(10,0.005)",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 10,
                skew_unit: Size(Decimal::from_str("0.005")?),
                max_imbalance_ticks: 0,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );

        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB improve=1 skew(20,0.005)",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 20,
                skew_unit: Size(Decimal::from_str("0.005")?),
                max_imbalance_ticks: 0,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );

        for max_imb in [3u32, 5, 7, 10, 20] {
            let name = format!("TOB improve=1 imb({max_imb})");
            spawn_preset(
                &mut handles,
                &shared_data,
                &symbol,
                &name,
                TopOfBook::new(TopOfBookConfig {
                    size_per_quote,
                    tick_size: tick,
                    improve_when_spread_gt_ticks: 1,
                    min_requote_interval_ms: 1000,
                    max_skew_ticks: 0,
                    skew_unit: Size(Decimal::from(1)),
                    max_imbalance_ticks: max_imb,
                }),
                fees,
                skim_cfg,
                funding_cfg,
                sim_cfg_template.clone(),
                equity_csv_dir.clone(),
            );
        }

        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB improve=1 skew(10) + imb(5)",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 10,
                skew_unit: Size(Decimal::from_str("0.005")?),
                max_imbalance_ticks: 5,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );

        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB improve=1 noskew (BNB)",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 0,
                skew_unit: Size(Decimal::from(1)),
                max_imbalance_ticks: 0,
            }),
            bnb_fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );

        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "TOB improve=1 skew(10,0.005) (BNB)",
            TopOfBook::new(TopOfBookConfig {
                size_per_quote,
                tick_size: tick,
                improve_when_spread_gt_ticks: 1,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 10,
                skew_unit: Size(Decimal::from_str("0.005")?),
                max_imbalance_ticks: 0,
            }),
            bnb_fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );
    }

    // Micro-price sweep: half-spread 1/2/3/5 ticks. Direct comparable against
    // the TOB imbalance sweep — both react to top-of-book size imbalance, but
    // micro-price uses a continuous weighted mid instead of discrete tick shifts.
    if included("micro-price", &allow) {
        for half in [1u32, 2, 3, 5] {
            let name = format!("micro-price half={half}t");
            spawn_preset(
                &mut handles,
                &shared_data,
                &symbol,
                &name,
                MicroPrice::new(MicroPriceConfig {
                    size_per_quote,
                    tick_size: tick,
                    half_spread_ticks: half,
                    min_requote_interval_ms: 1000,
                    max_skew_ticks: 0,
                    skew_unit: Size(Decimal::from(1)),
                }),
                fees,
                skim_cfg,
                funding_cfg,
                sim_cfg_template.clone(),
                equity_csv_dir.clone(),
            );
        }

        // Micro-price + inventory skew combined.
        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "micro-price half=2t skew(10,0.005)",
            MicroPrice::new(MicroPriceConfig {
                size_per_quote,
                tick_size: tick,
                half_spread_ticks: 2,
                min_requote_interval_ms: 1000,
                max_skew_ticks: 10,
                skew_unit: Size(Decimal::from_str("0.005")?),
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );
    }

    // Layered grid sweep — re-entry-scalping ladder, fill-driven. Re-entry
    // bps dominates per-cycle PnL (must clear 2× maker fee or it's a loser).
    // notional_per_order is dollars per limit; coin qty = notional / price.
    // Levels-per-side sweep at the best re-entry from the prior sweep
    // (re=20 peaked on the 2h BTC sample). More levels = more capital
    // committed (each level adds $100 of resting orders on both sides),
    // but also more chances to catch the spread.
    if included("layered-grid", &allow) {
        let lg_bps_sweep = parse_u32_list(&args.lg_bps_list)?;
        let lg_levels_sweep = parse_u32_list(&args.lg_levels_list)?;
        for &bps in &lg_bps_sweep {
            for &levels in &lg_levels_sweep {
                let label = format!("LG bps={bps} lv={levels}");
                spawn_preset(
                    &mut handles,
                    &shared_data,
                    &symbol,
                    &label,
                    LayeredGrid::new(LayeredGridConfig {
                        notional_per_order: Decimal::from(100),
                        levels_per_side: levels,
                        inner_bps: bps,
                        max_position_usdt: lg_max_pos,
                        take_profit_bps: args.lg_take_profit_bps,
                        stop_loss_bps: args.lg_stop_loss_bps,
                    }),
                    fees,
                    skim_cfg,
                    funding_cfg,
                    sim_cfg_template.clone(),
                    equity_csv_dir.clone(),
                );
            }
        }
    }

    if included("ladder-reentry", &allow) {
        spawn_preset(
            &mut handles,
            &shared_data,
            &symbol,
            "LadderReentry in=5 st=1 lv=10 re=5 cont=11",
            LadderReentry::new(LadderReentryConfig {
                notional_per_order: ladder_reentry_notional,
                levels_per_side: 10,
                inner_bps: 5,
                step_bps: 1,
                reentry_bps: 5,
                continuation_bps: 11,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            equity_csv_dir.clone(),
        );
    }

    // SimpleGap — one fixed-distance bid/ask pair, then another pair after
    // every fill. No cancels, skew, requotes, or inventory logic.
    if included("simple-gap", &allow) {
        let simple_gap_sweep = parse_u32_list(&args.simple_gap_bps_list)?;
        for &gap in &simple_gap_sweep {
            let label = format!("SimpleGap gap={gap}bps");
            spawn_preset(
                &mut handles,
                &shared_data,
                &symbol,
                &label,
                SimpleGap::new(SimpleGapConfig {
                    notional_per_order: simple_gap_notional,
                    gap_bps: gap,
                }),
                fees,
                skim_cfg,
                funding_cfg,
                sim_cfg_template.clone(),
                equity_csv_dir.clone(),
            );
        }
    }

    // FlatMm — 0-fee flat-inventory churner: reservation-skew ladder + size
    // skew + break-even flush. Sweeps step / skew(γ) / flush bps.
    if included("flat-mm", &allow) {
        let step_sweep = parse_decimal_list(&args.flat_mm_step_bps_list)?;
        let inner_sweep = parse_decimal_list(&args.flat_mm_inner_bps_list)?;
        let skew_sweep = parse_decimal_list(&args.flat_mm_skew_bps_list)?;
        let imb_sweep = parse_decimal_list(&args.flat_mm_imbalance_bps_list)?;
        let flush_sweep = parse_decimal_list(&args.flat_mm_flush_bps_list)?;
        let uw_sweep = parse_decimal_list(&args.flat_mm_underwater_frac_list)?;
        let chase_sweep = parse_decimal_list(&args.flat_mm_chase_list)?;
        let flushfrac_sweep = parse_decimal_list(&args.flat_mm_flush_frac_list)?;
        let skew_unit = {
            let u = Decimal::from_str(&args.flat_mm_skew_unit)?;
            if u > Decimal::ZERO {
                u
            } else {
                flat_mm_notional * Decimal::from(20)
            }
        };
        for &step in &step_sweep {
            for &inner in &inner_sweep {
                for &skew in &skew_sweep {
                    for &flush in &flush_sweep {
                        for &uw in &uw_sweep {
                            for &chase in &chase_sweep {
                                for &ffrac in &flushfrac_sweep {
                                    for &imb in &imb_sweep {
                                        let label = format!(
                                            "FlatMm in={inner} step={step} skew={skew} imb={imb} flush={flush} ff={ffrac} uw={uw} chase={chase} lv={}",
                                            args.flat_mm_levels
                                        );
                                        spawn_preset(
                                            &mut handles,
                                            &shared_data,
                                            &symbol,
                                            &label,
                                            FlatMm::new(FlatMmConfig {
                                                notional_per_order: flat_mm_notional,
                                                tick_size: tick,
                                                step_size: lot_step,
                                                min_notional,
                                                inner_bps: inner,
                                                step_bps: step,
                                                levels: args.flat_mm_levels,
                                                reservation_skew_bps: skew,
                                                imbalance_skew_bps: imb,
                                                skew_unit_notional: skew_unit,
                                                flush_bps: flush,
                                                chase_boost_pct: chase,
                                                flush_frac: ffrac,
                                                underwater_reduce_frac: uw,
                                                frozen_lattice: args.flat_mm_frozen_lattice,
                                                lattice_band_levels: args.flat_mm_lattice_band,
                                                lattice_max_open: args.flat_mm_lattice_max_open,
                                            }),
                                            fees,
                                            skim_cfg,
                                            funding_cfg,
                                            sim_cfg_template.clone(),
                                            equity_csv_dir.clone(),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if included("keel", &allow) {
        let step_sweep = parse_decimal_list(&args.keel_step_bps_list)?;
        let inner_sweep = parse_decimal_list(&args.keel_inner_bps_list)?;
        let ramp_sweep = parse_decimal_list(&args.keel_size_ramp_list)?;
        let reduce_sweep = parse_decimal_list(&args.keel_reduce_bps_list)?;
        let sar_sweep = parse_decimal_list(&args.keel_sar_trigger_bps_list)?;
        let keel_max_pos = Decimal::from_str(&args.keel_max_position)?;
        let keel_trend_ratio = Decimal::from_str(&args.keel_trend_min_ratio)?;
        let modes: Vec<KeelMode> = args
            .keel_mode_list
            .split(',')
            .map(|s| match s.trim().to_ascii_lowercase().as_str() {
                "lattice" => Ok(KeelMode::Lattice),
                "trailing" => Ok(KeelMode::Trailing),
                other => Err(format!("unknown keel mode: {other}")),
            })
            .collect::<Result<_, String>>()?;
        for &mode in &modes {
            for &step in &step_sweep {
                for &inner in &inner_sweep {
                    for &ramp in &ramp_sweep {
                        for &reduce in &reduce_sweep {
                            for &sar in &sar_sweep {
                                let mode_s = match mode {
                                    KeelMode::Trailing => "trail",
                                    KeelMode::Lattice => "latt",
                                };
                                let flip_s = if sar > Decimal::ZERO {
                                    format!("sar={sar}")
                                } else if args.keel_trend_window_secs > 0 {
                                    format!(
                                        "trend={}s/{keel_trend_ratio}",
                                        args.keel_trend_window_secs
                                    )
                                } else {
                                    "noflip".to_string()
                                };
                                let label = format!(
                                    "Keel mode={mode_s} in={inner} step={step} ramp={ramp} red={reduce} {flip_s} lv={} cap={keel_max_pos}",
                                    args.keel_levels
                                );
                                spawn_preset(
                                    &mut handles,
                                    &shared_data,
                                    &symbol,
                                    &label,
                                    Keel::new(KeelConfig {
                                        notional_per_order: keel_notional,
                                        tick_size: tick,
                                        step_size: lot_step,
                                        min_notional,
                                        inner_bps: inner,
                                        step_bps: step,
                                        levels: args.keel_levels,
                                        size_ramp: ramp,
                                        reduce_bps: reduce,
                                        max_position_notional: keel_max_pos,
                                        max_open: args.keel_max_open,
                                        mode,
                                        sar_trigger_bps: sar,
                                        trend_window_secs: args.keel_trend_window_secs,
                                        trend_min_ratio: keel_trend_ratio,
                                        flip_cooldown_secs: args.keel_flip_cooldown_secs,
                                    }),
                                    fees,
                                    skim_cfg,
                                    funding_cfg,
                                    sim_cfg_template.clone(),
                                    equity_csv_dir.clone(),
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    if included("micro-mean-reversion", &allow) {
        let mmr_trigger_sweep = parse_u32_list(&args.mmr_trigger_bps_list)?;
        let mmr_entry_sweep = parse_u32_list(&args.mmr_entry_bps_list)?;
        let mmr_exit_sweep = parse_u32_list(&args.mmr_exit_bps_list)?;
        let mmr_max_entries_sweep = parse_u32_list(&args.mmr_max_entries_list)?;
        let mmr_confirm_touch = args.mmr_confirm_touch;
        let mmr_tp_relax_trigger_bps = args.mmr_tp_relax_trigger_bps;
        let mmr_tp_relax_floor_bps = args.mmr_tp_relax_floor_bps;
        let mmr_add_block_bps = args.mmr_add_block_bps;
        let mmr_entry_cooldown_ms = args.mmr_entry_cooldown_ms;
        let mmr_entry_from_touch = args.mmr_entry_from_touch;
        for &trigger in &mmr_trigger_sweep {
            for &entry in &mmr_entry_sweep {
                for &exit in &mmr_exit_sweep {
                    for &max_entries in &mmr_max_entries_sweep {
                        let label = format!(
                            "MMR trig={trigger} entry={entry} exit={exit} max={max_entries}"
                        );
                        spawn_preset(
                            &mut handles,
                            &shared_data,
                            &symbol,
                            &label,
                            MicroMeanReversion::new(MicroMeanReversionConfig {
                                notional_per_order: micro_mean_reversion_notional,
                                trigger_bps: trigger,
                                entry_bps: entry,
                                exit_bps: exit,
                                max_open_entries: max_entries,
                                confirm_touch: mmr_confirm_touch,
                                tp_relax_trigger_bps: mmr_tp_relax_trigger_bps,
                                tp_relax_floor_bps: mmr_tp_relax_floor_bps,
                                add_block_bps: mmr_add_block_bps,
                                entry_cooldown_ms: mmr_entry_cooldown_ms,
                                entry_from_touch: mmr_entry_from_touch,
                            }),
                            fees,
                            skim_cfg,
                            funding_cfg,
                            sim_cfg_template.clone(),
                            equity_csv_dir.clone(),
                        );
                    }
                }
            }
        }
    }

    // Tide — single-touch lattice with straggler pruning. Live USDC config:
    // grid_levels=1, step_bps=20. Uncapped position here (max_position=0) for
    // apples-to-apples ranking; re-run with a balance cap for realistic PnL.
    if included("tide", &allow) {
        let tide_steps = parse_u32_list(&args.tide_step_bps_list)?;
        let tide_levels = parse_u32_list(&args.tide_grid_levels_list)?;
        let tide_inners = parse_u32_list(&args.tide_inner_steps_list)?;
        for &levels in &tide_levels {
            for &inner in &tide_inners {
                for &step in &tide_steps {
                    let label = format!("Tide lv={levels} step={step}bps in={inner}");
                    spawn_preset(
                        &mut handles,
                        &shared_data,
                        &symbol,
                        &label,
                        Tide::new(TideConfig {
                            notional_per_order: tide_notional,
                            tick_size: tick,
                            step_size: lot_step,
                            min_notional,
                            grid_levels: levels,
                            step_bps: step,
                            max_position_usdt: Decimal::ZERO,
                            prune_stragglers: true,
                            recenter_bps: args.tide_recenter_bps,
                            recenter_secs: args.tide_recenter_secs,
                            inner_steps: inner,
                            chase: args.tide_chase,
                            chase_to_avg: args.tide_chase_to_avg,
                            relattice_timeout_secs: args.tide_relattice_timeout_secs,
                        }),
                        fees,
                        skim_cfg,
                        funding_cfg,
                        sim_cfg_template.clone(),
                        equity_csv_dir.clone(),
                    );
                }
            }
        }
    }

    // Wave — frozen fixed-step lattice + round-trip refill (pure form). Live
    // USDC config: levels=10, steps_bps=2, round_trips=5.
    if included("wave", &allow) {
        let wave_steps = parse_u32_list(&args.wave_step_bps_list)?;
        let wave_levels = parse_u32_list(&args.wave_grid_levels_list)?;
        // When auto-inner is on the fixed inner sweep is meaningless — collapse
        // it to a single preset to avoid running N identical configs.
        let wave_inner_sweep = if args.wave_auto_inner {
            vec![0]
        } else {
            parse_u32_list(&args.wave_inner_steps_list)?
        };
        // When auto-step is off, k is irrelevant — collapse to a single sentinel
        // so the loop runs the fixed-step sweep exactly once per (levels, step).
        let wave_k_sweep = if args.wave_auto_step {
            parse_decimal_list(&args.wave_auto_step_k_list)?
        } else {
            vec![Decimal::new(5, 1)]
        };
        // Backtest fee floor for auto-step = the sim's own maker rate (bps).
        let maker_fee_bps = Decimal::from(fees.maker_bps);
        let wave_relattice_drift = Decimal::from_str(&args.wave_relattice_drift_pct)
            .map_err(|e| format!("--wave-relattice-drift-pct: {e}"))?;
        let wave_size_mult = Decimal::from_str(&args.wave_size_mult)
            .map_err(|e| format!("--wave-size-mult: {e}"))?;
        let wave_size_ramp = Decimal::from_str(&args.wave_size_ramp)
            .map_err(|e| format!("--wave-size-ramp: {e}"))?;
        for &levels in &wave_levels {
            for &step in &wave_steps {
                for &inner in &wave_inner_sweep {
                    for &k in &wave_k_sweep {
                        let inner_label = if args.wave_auto_inner {
                            "auto".to_string()
                        } else {
                            inner.to_string()
                        };
                        // With auto-step, `step` is the ceiling and `k` the lever.
                        let step_label = if args.wave_auto_step {
                            format!("auto(k={k},ceil={step})")
                        } else {
                            step.to_string()
                        };
                        let label = format!(
                            "Wave lv={levels} steps_bps={step_label} inner={inner_label} rt={}",
                            args.wave_refill_threshold,
                        );
                        spawn_preset(
                            &mut handles,
                            &shared_data,
                            &symbol,
                            &label,
                            Wave::new(WaveConfig {
                                notional_per_order: wave_notional,
                                tick_size: tick,
                                step_size: lot_step,
                                min_notional,
                                levels,
                                steps_bps: step,
                                steps_inner: inner,
                                auto_inner: args.wave_auto_inner,
                                round_trips: args.wave_refill_threshold,
                                force_refill_secs: args.wave_force_refill_secs,
                                auto_step: args.wave_auto_step,
                                auto_step_k: k,
                                maker_fee_bps,
                                auto_candle_window: args.wave_auto_candle_window,
                                relattice_drift_pct: wave_relattice_drift,
                                size_mult: wave_size_mult,
                                size_ramp: wave_size_ramp,
                                reduce_to_avg: args.wave_reduce_to_avg,
                            }),
                            fees,
                            skim_cfg,
                            funding_cfg,
                            sim_cfg_template.clone(),
                            equity_csv_dir.clone(),
                        );
                    }
                }
            }
        }
    }

    // Rebalance — constant-mix MM. Holds a target asset fraction (from
    // --spot-asset-pct) and trades back toward it at each rung; inventory-
    // bounded (never drains cash). Rungs at ±band_bps, sized to rebalance.
    if included("rebalance", &allow) {
        let rb_bands = parse_u32_list(&args.rebalance_band_bps_list)?;
        let rb_levels = parse_u32_list(&args.rebalance_levels_list)?;
        let target_frac = (Decimal::from_str(&args.spot_asset_pct)
            .unwrap_or_else(|_| Decimal::from(50))
            / Decimal::from(100))
        .round_dp(6);
        // SPOT: V0 = wallet; the runner pre-seeds the asset half, cash is the
        // rest. FUTURES: the bot opens a long = 1× wallet (the "asset") on start
        // and holds the wallet as cash, so the rebalanced book is 2× wallet at
        // the 50/50 point — pass V0 = wallet / target_frac so a0 = 1× wallet.
        let wallet = balance_compounding().0;
        let initial_balance = if spot_mode_active() || target_frac <= Decimal::ZERO {
            wallet
        } else {
            (wallet / target_frac).round_dp(8)
        };
        for &levels in &rb_levels {
            for &band in &rb_bands {
                let label = format!("Rebalance band={band}bps lv={levels} tgt={target_frac}");
                spawn_preset(
                    &mut handles,
                    &shared_data,
                    &symbol,
                    &label,
                    Rebalance::new(RebalanceConfig {
                        band_bps: band,
                        levels,
                        target_asset_frac: target_frac,
                        initial_balance,
                        min_order_notional: min_notional,
                    }),
                    fees,
                    skim_cfg,
                    funding_cfg,
                    sim_cfg_template.clone(),
                    equity_csv_dir.clone(),
                );
            }
        }
    }

    // Tidal — asymmetric cadence: patient/batched accumulating side (Wave) +
    // reactive chase-to-avg reducing side (Tide) + TP/SL.
    if included("tidal", &allow) {
        let tidal_steps = parse_u32_list(&args.tidal_step_bps_list)?;
        let tidal_levels = parse_u32_list(&args.tidal_grid_levels_list)?;
        for &levels in &tidal_levels {
            for &step in &tidal_steps {
                let label = format!(
                    "Tidal lv={levels} red={} step={step}bps inner={} rt={}{}{}",
                    args.tidal_reduce_levels,
                    args.tidal_inner_steps,
                    args.tidal_refill_threshold,
                    if args.tidal_tp_bps > 0 {
                        format!(" tp{}/{}", args.tidal_tp_bps, args.tidal_tp_close_pct)
                    } else {
                        String::new()
                    },
                    if args.tidal_sl_bps > 0 {
                        format!(" sl{}/{}", args.tidal_sl_bps, args.tidal_sl_close_pct)
                    } else {
                        String::new()
                    }
                );
                spawn_preset(
                    &mut handles,
                    &shared_data,
                    &symbol,
                    &label,
                    Tidal::new(TidalConfig {
                        notional_per_order: wave_notional,
                        tick_size: tick,
                        step_size: lot_step,
                        min_notional,
                        grid_levels: levels,
                        reduce_levels: args.tidal_reduce_levels,
                        step_bps: step,
                        inner_steps: args.tidal_inner_steps,
                        refill_threshold: args.tidal_refill_threshold,
                        max_position_usdt: bot_position_cap,
                        inventory_skew_slots: 0,
                        tp_bps: args.tidal_tp_bps,
                        tp_close_pct: args.tidal_tp_close_pct,
                        sl_bps: args.tidal_sl_bps,
                        sl_close_pct: args.tidal_sl_close_pct,
                    }),
                    fees,
                    skim_cfg,
                    funding_cfg,
                    sim_cfg_template.clone(),
                    equity_csv_dir.clone(),
                );
            }
        }
    }

    if included("spread-scalp", &allow) || included("spread-scalp-old", &allow) {
        let spread_scalp_spread_sweep = parse_decimal_list(&args.spread_scalp_min_spread_bps_list)?;
        for &min_spread_bps in &spread_scalp_spread_sweep {
            // Pre-skip: gate above max observed spread → 0-fill guaranteed.
            if max_observed_spread_bps > Decimal::ZERO && min_spread_bps > max_observed_spread_bps {
                skipped_presets.push(format!("SpreadScalp(*) spread>={min_spread_bps}bps"));
                continue;
            }
            if included("spread-scalp", &allow) {
                let label = format!("SpreadScalp spread>={min_spread_bps}bps");
                spawn_preset(
                    &mut handles,
                    &shared_data,
                    &symbol,
                    &label,
                    SpreadScalp::new(SpreadScalpConfig {
                        notional_per_order: spread_scalp_notional,
                        tick_size: tick,
                        step_size: lot_step,
                        min_notional,
                        min_spread_bps,
                        requote_interval_ms: 1000,
                        max_position_usdt: spread_scalp_max_pos,
                        take_profit_usdt: spread_scalp_tp_usdt,
                        reject_cooldown_ms: args.spread_scalp_reject_cooldown_ms,
                        price_tolerance_ticks: 1,
                        take_profit_bps: args.spread_scalp_take_profit_bps,
                        stop_loss_bps: args.spread_scalp_stop_loss_bps,
                        adverse: if args.spread_scalp_adverse_window_ms > 0 {
                            tikr_strategy::spread_scalp::adverse_tracker::AdverseConfig {
                                snapshot_window_ms: args.spread_scalp_adverse_window_ms,
                                ema_half_life_fills: args.spread_scalp_adverse_half_life_fills,
                                threshold_bps: spread_scalp_adverse_threshold,
                                max_widen_bps: args.spread_scalp_adverse_max_widen_bps,
                            }
                        } else {
                            tikr_strategy::spread_scalp::adverse_tracker::AdverseConfig::disabled()
                        },
                        close_side_always_quotes: args.spread_scalp_close_side_always_quotes,
                        close_decay_after_secs_1: args.spread_scalp_close_decay_after_secs_1,
                        close_decay_factor_1: Decimal::from_str(
                            &args.spread_scalp_close_decay_factor_1,
                        )?,
                        close_decay_after_secs_2: args.spread_scalp_close_decay_after_secs_2,
                        close_decay_factor_2: Decimal::from_str(
                            &args.spread_scalp_close_decay_factor_2,
                        )?,
                        adverse_stop_after_secs: args.spread_scalp_adverse_stop_after_secs,
                        adverse_stop_drift_bps: args.spread_scalp_adverse_stop_drift_bps,
                        quote_offset_ticks: args.spread_scalp_quote_offset_ticks,
                        close_target_ticks: args.spread_scalp_close_target_ticks,
                        strict_touch_quotes: false,
                    }),
                    fees,
                    skim_cfg,
                    funding_cfg,
                    sim_cfg_template.clone(),
                    equity_csv_dir.clone(),
                );
            }
            if included("spread-scalp-old", &allow) {
                // Pre-refactor SpreadScalpOld — A/B baseline against the new impl.
                let label_old = format!("SpreadScalpOLD spread>={min_spread_bps}bps");
                spawn_preset(
                    &mut handles,
                    &shared_data,
                    &symbol,
                    &label_old,
                    tikr_strategy::SpreadScalpOld::new(tikr_strategy::SpreadScalpOldConfig {
                        notional_per_order: spread_scalp_notional,
                        tick_size: tick,
                        // NOTE: OLD only supports take_profit_usdt (abs USDT)
                        // and reject_cooldown_ms. It has no take_profit_bps,
                        // stop_loss_bps, or adverse tracker. We translate
                        // the user-supplied bps TP into a rough abs USDT
                        // value (tp_bps × cap × 1e-4) so OLD has SOMETHING
                        // closing positions on the cap-hit scenario.
                        step_size: lot_step,
                        min_notional,
                        min_spread_bps,
                        requote_interval_ms: 1000,
                        max_position_usdt: spread_scalp_max_pos,
                        take_profit_usdt: if spread_scalp_tp_usdt > Decimal::ZERO {
                            spread_scalp_tp_usdt
                        } else if args.spread_scalp_take_profit_bps > 0
                            && spread_scalp_max_pos > Decimal::ZERO
                        {
                            // bps × cap / 10_000 ≈ absolute USDT threshold
                            // that bites at the same point as NEW's bps path.
                            Decimal::from(args.spread_scalp_take_profit_bps) * spread_scalp_max_pos
                                / Decimal::from(10_000)
                        } else {
                            Decimal::ZERO
                        },
                        reject_cooldown_ms: args.spread_scalp_reject_cooldown_ms,
                    }),
                    fees,
                    skim_cfg,
                    funding_cfg,
                    sim_cfg_template.clone(),
                    equity_csv_dir.clone(),
                );
            }
        }
    }

    // StaticGrid sweep — place-once-then-sit grid. Triggers a fresh batch
    // when remaining open quotes are <= 2 OR one side is empty. Pure passive
    // accumulation vs the rolling re-anchor of LG.
    if included("static-grid", &allow) {
        let sg_inner_sweep = parse_u32_list(&args.sg_inner_bps_list)?;
        let sg_step_sweep = parse_u32_list(&args.sg_step_bps_list)?;
        let sg_levels_sweep = parse_u32_list(&args.sg_levels_list)?;
        let sg_fpm_sweep = parse_decimal_list(&args.sg_target_fpm_list)?;
        let sg_fpm_window_sweep = parse_u32_list(&args.sg_fpm_window_list)?;
        let sg_scale_min_sweep = parse_decimal_list(&args.sg_scale_min_list)?;
        let sg_scale_max_sweep = parse_decimal_list(&args.sg_scale_max_list)?;
        for &inner in &sg_inner_sweep {
            for &step in &sg_step_sweep {
                for &levels in &sg_levels_sweep {
                    for &fpm_target in &sg_fpm_sweep {
                        for &fpm_window in &sg_fpm_window_sweep {
                            for &sc_min in &sg_scale_min_sweep {
                                for &sc_max in &sg_scale_max_sweep {
                                    if sc_min > sc_max {
                                        continue;
                                    }
                                    // Hide scaler knobs from the label when
                                    // they're at their defaults (fpm=0 means
                                    // adaptive off, window/scale_min/scale_max
                                    // are inert). Keeps the column narrow on
                                    // the common case where only inner/step/
                                    // levels vary.
                                    let mut label = format!("SG in={inner} st={step} lv={levels}");
                                    if fpm_target > Decimal::ZERO {
                                        use std::fmt::Write;
                                        let _ = write!(
                                            label,
                                            " fpm={fpm_target} w={fpm_window} sm={sc_min} sM={sc_max}"
                                        );
                                    }
                                    spawn_preset(
                                        &mut handles,
                                        &shared_data,
                                        &symbol,
                                        &label,
                                        StaticGrid::new(StaticGridConfig {
                                            notional_per_order: notional,
                                            levels_per_side: levels,
                                            inner_bps: inner,
                                            step_bps: step,
                                            step_size: lot_step,
                                            min_notional,
                                            target_fills_per_min: fpm_target,
                                            fillrate_window_secs: fpm_window,
                                            scale_min: sc_min,
                                            scale_max: sc_max,
                                            auto_skew: args.sg_auto_skew,
                                            regime_window_secs: args.sg_regime_window_secs,
                                            regime_trend_threshold_bps: args
                                                .sg_regime_trend_threshold_bps,
                                            regime_efficiency_threshold: sg_regime_eff_threshold,
                                            max_position_usdt: sg_max_pos,
                                            take_profit_bps: args.sg_take_profit_bps,
                                            stop_loss_bps: args.sg_stop_loss_bps,
                                        }),
                                        fees,
                                        skim_cfg,
                                        funding_cfg,
                                        sim_cfg_template.clone(),
                                        equity_csv_dir.clone(),
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // Hawk — SS spread-gate + SG ladder + always-alive close-side.
    if included("hawk", &allow) {
        let hawk_notional = {
            let n = Decimal::from_str(&args.hawk_notional)?;
            if n > Decimal::ZERO { n } else { notional }
        };
        let hawk_max_pos = Decimal::from_str(&args.hawk_max_pos_usdt)?;
        let hawk_levels = parse_u32_list(&args.hawk_levels_list)?;
        let hawk_inner = parse_u32_list(&args.hawk_inner_bps_list)?;
        let hawk_step = parse_u32_list(&args.hawk_step_bps_list)?;
        let hawk_min_spread = parse_decimal_list(&args.hawk_min_spread_bps_list)?;
        for &levels in &hawk_levels {
            for &inner in &hawk_inner {
                for &step in &hawk_step {
                    for &min_spread in &hawk_min_spread {
                        let label =
                            format!("Hawk lv={levels} in={inner} st={step} ms={min_spread}");
                        if max_observed_spread_bps > Decimal::ZERO
                            && min_spread > max_observed_spread_bps
                        {
                            skipped_presets.push(label);
                            continue;
                        }
                        spawn_preset(
                            &mut handles,
                            &shared_data,
                            &symbol,
                            &label,
                            Hawk::new(HawkConfig {
                                notional_per_order: hawk_notional,
                                tick_size: tick,
                                step_size: lot_step,
                                min_notional,
                                levels_per_side: levels,
                                inner_bps: inner,
                                step_bps: step,
                                min_spread_bps: min_spread,
                                max_position_usdt: hawk_max_pos,
                                close_target_bps: args.hawk_close_target_bps,
                                take_profit_bps: args.hawk_take_profit_bps,
                                stop_loss_bps: args.hawk_stop_loss_bps,
                            }),
                            fees,
                            skim_cfg,
                            funding_cfg,
                            sim_cfg_template.clone(),
                            equity_csv_dir.clone(),
                        );
                    }
                }
            }
        }
    }

    // Hydra — straddle-bracket entry + pyramid/DCA adds + bracketed exit.
    if included("hydra", &allow) {
        let hydra_max_pos = Decimal::from_str(&args.hydra_max_pos_usdt)?;
        // Notional derives from cap × pct — keeps the ratio explicit
        // so retuning the sweep stays scale-invariant (matches live
        // mode where both notional and cap auto-rescale with wallet).
        let hydra_notional_pct = Decimal::from_str(&args.hydra_notional_pct)?;
        let hydra_notional = hydra_max_pos * hydra_notional_pct / Decimal::from(100);
        let hydra_entry = parse_u32_list(&args.hydra_entry_offset_bps_list)?;
        let hydra_pyr = parse_u32_list(&args.hydra_pyramid_step_bps_list)?;
        let hydra_dca = parse_u32_list(&args.hydra_dca_step_bps_list)?;
        let hydra_pyr_mult = Decimal::from_str(&args.hydra_pyramid_size_mult)?;
        let hydra_dca_mult = Decimal::from_str(&args.hydra_dca_size_mult)?;
        for &entry_off in &hydra_entry {
            for &pyr_step in &hydra_pyr {
                for &dca_step in &hydra_dca {
                    let label = format!(
                        "Hydra eo={entry_off} pyr={pyr_step}x{} dca={dca_step}x{} tp={} sl={}",
                        args.hydra_pyramid_max_adds,
                        args.hydra_dca_max_adds,
                        args.hydra_tp_bps_from_avg,
                        args.hydra_sl_bps_from_first,
                    );
                    spawn_preset(
                        &mut handles,
                        &shared_data,
                        &symbol,
                        &label,
                        Hydra::new(HydraConfig {
                            notional_per_order: hydra_notional,
                            tick_size: tick,
                            step_size: lot_step,
                            min_notional,
                            entry_offset_bps: entry_off,
                            pyramid_step_bps: pyr_step,
                            pyramid_max_adds: args.hydra_pyramid_max_adds,
                            dca_step_bps: dca_step,
                            dca_max_adds: args.hydra_dca_max_adds,
                            tp_bps_from_avg: args.hydra_tp_bps_from_avg,
                            sl_bps_from_first: args.hydra_sl_bps_from_first,
                            max_position_usdt: hydra_max_pos,
                            add_cooldown_ms: args.hydra_add_cooldown_ms,
                            straddle_refresh_secs: args.hydra_straddle_refresh_secs,
                            straddle_drift_bps: args.hydra_straddle_drift_bps,
                            pyramid_size_mult: hydra_pyr_mult,
                            dca_size_mult: hydra_dca_mult,
                        }),
                        fees,
                        skim_cfg,
                        funding_cfg,
                        sim_cfg_template.clone(),
                        equity_csv_dir.clone(),
                    );
                }
            }
        }
    }

    // Ratchet — price-ratchet mean reversion. Places opposite-side
    // limit at last_fill ± tp_bps after each fill. Sweeps tp_bps and
    // sl_bps; other knobs single-valued via flags.
    if included("ratchet", &allow) {
        let r_max_pos = Decimal::from_str(&args.ratchet_max_pos_usdt)?;
        let r_notional_pct = Decimal::from_str(&args.ratchet_notional_pct)?;
        let r_notional = r_max_pos * r_notional_pct / Decimal::from(100);
        let r_tp_list = parse_u32_list(&args.ratchet_tp_bps_list)?;
        let r_sl_list = parse_u32_list(&args.ratchet_sl_bps_list)?;
        let r_pyr_mult = Decimal::from_str(&args.ratchet_pyramid_size_mult)?;
        for &tp_bps in &r_tp_list {
            for &sl_bps in &r_sl_list {
                let label = format!(
                    "Ratchet tp={tp_bps} sl={sl_bps} init={} trend={}s/{}bps cool={}ms pyr={}/{}@{}bps tpAvg={}",
                    args.ratchet_initial_offset_bps,
                    args.ratchet_trend_window_secs,
                    args.ratchet_trend_filter_bps,
                    args.ratchet_refresh_cooldown_ms,
                    args.ratchet_pyramid_max_adds,
                    r_pyr_mult,
                    args.ratchet_pyramid_step_bps,
                    args.ratchet_tp_bps_from_avg,
                );
                spawn_preset(
                    &mut handles,
                    &shared_data,
                    &symbol,
                    &label,
                    tikr_strategy::Ratchet::new(tikr_strategy::RatchetConfig {
                        tick_size: tick,
                        step_size: lot_step,
                        min_notional,
                        notional_per_order: r_notional,
                        tp_bps,
                        initial_offset_bps: args.ratchet_initial_offset_bps,
                        max_position_usdt: r_max_pos,
                        sl_bps_from_first: sl_bps,
                        trend_window_secs: args.ratchet_trend_window_secs,
                        trend_filter_bps: args.ratchet_trend_filter_bps,
                        refresh_cooldown_ms: args.ratchet_refresh_cooldown_ms,
                        pyramid_step_bps: args.ratchet_pyramid_step_bps,
                        pyramid_max_adds: args.ratchet_pyramid_max_adds,
                        pyramid_size_mult: r_pyr_mult,
                        tp_bps_from_avg: args.ratchet_tp_bps_from_avg,
                    }),
                    fees,
                    skim_cfg,
                    funding_cfg,
                    sim_cfg_template.clone(),
                    equity_csv_dir.clone(),
                );
            }
        }
    }

    // LiqFade — gated on `@forceOrder` cluster + price overshoot.
    // Skipped silently when no liq_data_dir was provided OR loading
    // returned zero events (warn already emitted above).
    if included("liq-fade", &allow) && !liq_events.is_empty() {
        let label = format!(
            "LiqFade arm={}/dom={}/capit={}bps/fade={}bps/tp={}bps",
            liq_arm_threshold,
            liq_arm_dominance,
            args.liq_capit_bps,
            args.liq_fade_offset_bps,
            args.liq_revert_target_bps
        );
        spawn_preset_with_liqs(
            &mut handles,
            &shared_data,
            &symbol,
            &label,
            LiqFade::new(LiqFadeConfig {
                notional_per_entry: liq_notional,
                tick_size: tick,
                step_size: lot_step,
                min_notional,
                max_position_usdt: liq_max_pos,
                arm_threshold_usdt: liq_arm_threshold,
                arm_dominance: liq_arm_dominance,
                capitulation_overshoot_bps: args.liq_capit_bps,
                fade_offset_bps: args.liq_fade_offset_bps,
                revert_target_bps: args.liq_revert_target_bps,
                entry_timeout_secs: args.liq_entry_timeout_secs,
                position_timeout_secs: args.liq_position_timeout_secs,
                stop_loss_bps: args.liq_stop_loss_bps,
            }),
            fees,
            skim_cfg,
            funding_cfg,
            sim_cfg_template.clone(),
            liq_events.clone(),
            args.liq_window_secs,
            equity_csv_dir.clone(),
        );
    }

    let sweep_start = std::time::Instant::now();
    let total = handles.len();
    if !skipped_presets.is_empty() {
        eprintln!(
            "pre-skip: {} preset(s) gated above max-observed spread (median={}bps, max={}bps) — skipping:",
            skipped_presets.len(),
            median_spread_bps.round_dp(3),
            max_observed_spread_bps.round_dp(3)
        );
        for name in &skipped_presets {
            eprintln!("  - {name}");
        }
    }
    info!(presets = total, "awaiting parallel preset completion");
    let mut results: Vec<(String, PaperReport)> = Vec::with_capacity(total);
    let mut crashed: Vec<String> = Vec::new();
    let mut done = 0usize;
    // JoinSet drains in completion order — fast presets get their
    // progress line as soon as they finish, even when an earlier-
    // spawned slow one is still running.
    while let Some(joined) = handles.join_next().await {
        match joined {
            Ok((name, report, preset_elapsed)) => {
                done += 1;
                let total_elapsed = sweep_start.elapsed().as_secs_f64();
                let eta_secs = if done > 0 {
                    (total_elapsed / done as f64) * (total - done) as f64
                } else {
                    0.0
                };
                eprintln!(
                    "[{}/{}] {} — {:.0}s — fills={} NET={:.2} — eta {}",
                    done,
                    total,
                    name,
                    preset_elapsed.as_secs_f64(),
                    report.fills_emitted,
                    decimal_to_f64(&report.net.0),
                    format_eta(eta_secs)
                );
                results.push((name, report));
            }
            Err(e) if e.is_panic() => {
                // Tokio captures panic payload; extract a short message
                // so the user sees what blew up without dragging the
                // whole sweep down with it.
                let msg = match e.try_into_panic() {
                    Ok(p) => {
                        if let Some(s) = p.downcast_ref::<String>() {
                            s.clone()
                        } else if let Some(s) = p.downcast_ref::<&str>() {
                            (*s).to_string()
                        } else {
                            "<unknown panic payload>".to_string()
                        }
                    }
                    Err(_) => "<panic, payload uncapturable>".to_string(),
                };
                eprintln!("WARN: preset CRASHED: {msg}");
                crashed.push(msg);
                done += 1;
            }
            Err(e) => {
                eprintln!("WARN: preset join error: {e}");
                crashed.push(e.to_string());
                done += 1;
            }
        }
    }
    info!(
        elapsed_ms = sweep_start.elapsed().as_millis() as u64,
        completed = results.len(),
        crashed = crashed.len(),
        "all presets done"
    );

    // Drop low-fill noise and (optionally) sort best-first so the
    // operator can scan the top of the table without grep.
    if args.min_fills > 0 {
        let before = results.len();
        results.retain(|(_, r)| r.fills_emitted >= args.min_fills);
        let dropped = before - results.len();
        if dropped > 0 {
            info!(
                dropped,
                min_fills = args.min_fills,
                "filtered low-fill presets"
            );
        }
    }
    if args.sort_by_net {
        results.sort_by(|(_, a), (_, b)| {
            decimal_to_f64(&b.net.0)
                .partial_cmp(&decimal_to_f64(&a.net.0))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }

    // Resolve baseline NET (if any) once — match is a substring search
    // on the preset name. First match wins. None when --baseline empty
    // or no preset matched (warn so the user notices a typo).
    let baseline_net: Option<f64> = if args.baseline.is_empty() {
        None
    } else {
        match results.iter().find(|(n, _)| n.contains(&args.baseline)) {
            Some((n, r)) => {
                let net = decimal_to_f64(&r.net.0);
                info!(baseline = %n, baseline_net = net, "baseline preset resolved");
                Some(net)
            }
            None => {
                eprintln!(
                    "WARN: --baseline {:?} matched no preset; ΔNET column omitted",
                    args.baseline
                );
                None
            }
        }
    };

    match args.output.as_str() {
        "csv" => print_csv(&args.symbol, &results),
        "markdown" | "md" => print_markdown(&args.symbol, &results),
        _ => print_table(&results, baseline_net),
    }
    if !crashed.is_empty() {
        eprintln!("\n{} preset(s) CRASHED during sweep:", crashed.len());
        for (i, msg) in crashed.iter().enumerate() {
            eprintln!("  [{}] {msg}", i + 1);
        }
    }
    if !args.report_json.is_empty() {
        let payload: Vec<serde_json::Value> = results
            .iter()
            .map(|(name, report)| serde_json::json!({ "strategy": name, "report": report }))
            .collect();
        let json = serde_json::to_string_pretty(&payload)?;
        std::fs::write(&args.report_json, json)
            .map_err(|e| format!("write --report-json {}: {e}", args.report_json))?;
        info!(path = %args.report_json, presets = results.len(), "wrote JSON report");
    }
    Ok(results)
}

#[allow(clippy::too_many_arguments)]
async fn run_one<S: Strategy>(
    shared_data: Arc<LoadedReplayData>,
    symbol: Symbol,
    state_id: String,
    strategy: S,
    fees: VenueFees,
    skim: Option<SkimConfig>,
    funding: Option<FundingConfig>,
    sim_cfg: FillSimConfig,
    equity_csv_path: Option<PathBuf>,
) -> PaperReport {
    let replay = ParquetReplay::from_shared(shared_data);
    let venue = BacktestVenue::new(replay);
    // SPOT mode: override FillSimConfig::spot when THIS symbol has a seed.
    let symbol_spot_seed = spot_seed_for(&symbol);
    let fill_sim = FillSim::new(FillSimConfig {
        fees,
        spot: symbol_spot_seed.is_some(),
        ..sim_cfg
    });
    let runner_config = RunnerConfig {
        state_dir: PathBuf::from(format!("./state/backtest_compare/{}", state_id)),
        wallet_rx: None,
        take_profit_pct: tikr_core::Decimal::ZERO,
        // Equity-curve export needs snapshot ticks; default `0` (no
        // ticks) → no rows. Force a modest cadence when CSV requested
        // so the curve has resolution without spamming dashboards.
        snapshot_every_n_events: if equity_csv_path.is_some() {
            equity_csv_every_n()
        } else {
            0
        },
        skim,
        funding,
        snapshot_tap: None,
        live_tap: None,
        notional_rx: None,
        max_position_rx: None,
        liq_window_secs: 0,
        seed_position: None,
        equity_csv_path,
        initial_balance: balance_compounding().0,
        order_balance_pct: balance_compounding().1,
        max_position_pct: balance_compounding().2,
        min_notional: runner_min_notional(),
        min_qty: Decimal::ZERO,
        max_expected_open_orders: max_expected_open_for(strategy.name()),
        liquidation: liquidation(),
        mark_series: None,
        retrace_boundary_ts: *RETRACE_BOUNDARY_TS.lock().unwrap(),
        inventory_boost: inventory_boost(),
        bagger: bagger(),
        spot_seed: symbol_spot_seed,
        own_orders: Default::default(),
    };
    let (_tx, rx) = watch::channel(false);
    let external_fills: Option<tokio::sync::mpsc::UnboundedReceiver<Fill>> = None;
    info!(strategy = strategy.name(), preset = %state_id, "preset start");
    let report = run_with_resume(
        venue,
        strategy,
        fill_sim,
        symbol,
        rx,
        runner_config,
        None,
        None,
        None,
        external_fills,
        None,
    )
    .await;
    info!(
        preset = %state_id,
        events = report.events_processed,
        fills = report.fills_emitted,
        "preset done"
    );
    report
}

/// LiqFade preset spawn — pre-loads the liq channel with all events
/// from `liq_events` before invoking `run_with_resume`. Distinct fn so
/// the (now bigger) run wrapper doesn't touch the existing
/// `spawn_preset` callers.
#[allow(clippy::too_many_arguments)]
fn spawn_preset_with_liqs<S: Strategy + Send + 'static>(
    handles: &mut JoinSet<(String, PaperReport, std::time::Duration)>,
    shared_data: &Arc<LoadedReplayData>,
    symbol: &Symbol,
    name: &str,
    strategy: S,
    fees: VenueFees,
    skim: Option<SkimConfig>,
    funding: Option<FundingConfig>,
    sim_cfg: FillSimConfig,
    liq_events: Vec<tikr_core::LiqEvent>,
    liq_window_secs: u32,
    equity_csv_dir: Option<PathBuf>,
) {
    let sd = Arc::clone(shared_data);
    // Per-preset deep copy — see note in `spawn_preset`.
    let sym = deep_clone_symbol(symbol);
    // SPOT seed is keyed by symbol; capture before the async move.
    let symbol_spot_seed = spot_seed_for(symbol);
    let display = name.to_string();
    let state_id = name
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .collect::<String>();
    let equity_csv_path = equity_csv_dir.map(|d| d.join(format!("{state_id}.csv")));
    handles.spawn(async move {
        let _permit = acquire_sweep_permit().await;
        let preset_start = std::time::Instant::now();
        // Pre-load the liq channel — events are sorted; the runner
        // timestamp-gates them on observe so the strategy only sees
        // those whose ts <= current event ts.
        let (liq_tx, liq_rx) = tokio::sync::mpsc::unbounded_channel::<tikr_core::LiqEvent>();
        for ev in liq_events {
            // Unbounded send; recv side reads when the runner ticks.
            let _ = liq_tx.send(ev);
        }
        drop(liq_tx);
        let replay = ParquetReplay::from_shared(sd);
        let venue = BacktestVenue::new(replay);
        // SPOT mode: override FillSimConfig::spot when THIS symbol has a seed.
        let fill_sim = FillSim::new(FillSimConfig {
            fees,
            spot: symbol_spot_seed.is_some(),
            ..sim_cfg
        });
        let runner_config = RunnerConfig {
            state_dir: PathBuf::from(format!("./state/backtest_compare/{}", state_id)),
            wallet_rx: None,
            take_profit_pct: tikr_core::Decimal::ZERO,
            snapshot_every_n_events: if equity_csv_path.is_some() {
                equity_csv_every_n()
            } else {
                0
            },
            skim,
            funding,
            snapshot_tap: None,
            live_tap: None,
            notional_rx: None,
            max_position_rx: None,
            liq_window_secs,
            seed_position: None,
            equity_csv_path,
            initial_balance: balance_compounding().0,
            order_balance_pct: balance_compounding().1,
            max_position_pct: balance_compounding().2,
            min_notional: runner_min_notional(),
            min_qty: Decimal::ZERO,
            max_expected_open_orders: max_expected_open_for(strategy.name()),
            liquidation: liquidation(),
            mark_series: None,
            retrace_boundary_ts: *RETRACE_BOUNDARY_TS.lock().unwrap(),
            inventory_boost: inventory_boost(),
            bagger: bagger(),
            spot_seed: symbol_spot_seed,
            own_orders: Default::default(),
        };
        let (_tx, rx) = watch::channel(false);
        info!(strategy = strategy.name(), preset = %state_id, "preset start (liq-gated)");
        let report = run_with_resume(
            venue,
            strategy,
            fill_sim,
            sym,
            rx,
            runner_config,
            None,
            None,
            None,
            None,
            Some(liq_rx),
        )
        .await;
        info!(
            preset = %state_id,
            events = report.events_processed,
            fills = report.fills_emitted,
            "preset done (liq-gated)"
        );
        (display, report, preset_start.elapsed())
    });
}

/// Global semaphore set once by `run_sweep_collect` when `--parallel N`
/// is non-zero. Each spawned preset awaits an owned permit before
/// starting the heavy work, then drops it on completion — caps active
/// presets at N regardless of how many were spawned.
///
/// `None` when `--parallel 0` (default): no limit, every spawn runs
/// immediately on the tokio worker pool.
static SWEEP_LIMITER: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();

/// Acquire a permit from `SWEEP_LIMITER` if the limiter is set; returns
/// `None` when unlimited. Held permit is dropped when the returned
/// `Option<OwnedSemaphorePermit>` falls out of scope.
async fn acquire_sweep_permit() -> Option<tokio::sync::OwnedSemaphorePermit> {
    match SWEEP_LIMITER.get() {
        Some(sem) => Some(
            sem.clone()
                .acquire_owned()
                .await
                .expect("sweep limiter closed"),
        ),
        None => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_preset<S: Strategy + Send + 'static>(
    handles: &mut JoinSet<(String, PaperReport, std::time::Duration)>,
    shared_data: &Arc<LoadedReplayData>,
    symbol: &Symbol,
    name: &str,
    strategy: S,
    fees: VenueFees,
    skim: Option<SkimConfig>,
    funding: Option<FundingConfig>,
    sim_cfg: FillSimConfig,
    equity_csv_dir: Option<PathBuf>,
) {
    let sd = Arc::clone(shared_data);
    // Per-preset deep copy: distinct `Arc<str>` so the runner's per-event
    // symbol clones (into every QuoteIntent) stay thread-local instead of
    // ping-ponging one shared refcount across concurrent presets.
    let sym = deep_clone_symbol(symbol);
    let display = name.to_string();
    let state_id = name
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .collect::<String>();
    let equity_csv_path = equity_csv_dir.map(|d| d.join(format!("{state_id}.csv")));
    handles.spawn(async move {
        let _permit = acquire_sweep_permit().await;
        let preset_start = std::time::Instant::now();
        let r = run_one(
            sd,
            sym,
            state_id,
            strategy,
            fees,
            skim,
            funding,
            sim_cfg,
            equity_csv_path,
        )
        .await;
        (display, r, preset_start.elapsed())
    });
}

/// Compact ETA string for the per-preset progress line:
/// `<5s` / `42s` / `5m12s` / `1h22m`. Anything < 1s rounds to `<1s`.
fn format_eta(secs: f64) -> String {
    if !secs.is_finite() || secs <= 0.0 {
        return "<1s".to_string();
    }
    let s = secs as u64;
    if s < 5 {
        "<5s".to_string()
    } else if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    }
}

/// Comma-separated row per preset, with a header line. Numeric columns
/// emit decimals (no formatting) so downstream tooling can parse without
/// stripping currency symbols. `symbol` is repeated on every row so
/// basket-mode CSV streams stay row-addressable when concatenated.
fn print_csv(symbol: &str, results: &[(String, PaperReport)]) {
    let spot_suffix = if spot_mode_active() {
        ",spot_usd,spot_asset_units,spot_value_at_market,spot_harvest_at_start"
    } else {
        ""
    };
    println!(
        "symbol,preset,fills,fills_per_min,peak_fills_per_min,rejected_orders,liquidations,volume_usdt,peak_pos_usdt,mean_pos_usdt,realized,unrealized,fees,net,projected_net,dollars_per_fill,roi_pct{spot_suffix}"
    );
    for (name, r) in results {
        let sim_min = (r.sim_duration_secs as f64) / 60.0;
        let fpm = if sim_min > 0.0 {
            r.fills_emitted as f64 / sim_min
        } else {
            0.0
        };
        let realized = decimal_to_f64(&r.realized.0);
        let unrealized = decimal_to_f64(&r.unrealized.0);
        let fees = decimal_to_f64(&r.fees.0);
        let net = decimal_to_f64(&r.net.0);
        let per_fill = if r.fills_emitted > 0 {
            net / r.fills_emitted as f64
        } else {
            0.0
        };
        let volume = decimal_to_f64(&r.buy_volume_usdt.0) + decimal_to_f64(&r.sell_volume_usdt.0);
        let peak = decimal_to_f64(&r.peak_position_usdt.0);
        let mean_pos = decimal_to_f64(&r.mean_position_usdt.0);
        let roi = if peak > 0.0 { net / peak * 100.0 } else { 0.0 };
        // CSV escape: wrap preset name in quotes if it contains a comma.
        let safe_name = if name.contains(',') {
            format!("\"{}\"", name.replace('"', "\"\""))
        } else {
            name.clone()
        };
        let spot_cols = if spot_mode_active() {
            format!(
                ",{:.4},{:.6},{:.4},{:.4}",
                decimal_to_f64(&r.spot_usd.0),
                decimal_to_f64(&r.spot_asset_units.0),
                decimal_to_f64(&r.spot_value_at_market.0),
                decimal_to_f64(&r.spot_harvest_at_start.0),
            )
        } else {
            String::new()
        };
        println!(
            "{symbol},{safe_name},{},{:.4},{},{},{},{:.4},{:.4},{:.4},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.4}{spot_cols}",
            r.fills_emitted,
            fpm,
            r.peak_fills_per_min,
            r.rejected_orders,
            r.liquidations,
            volume,
            peak,
            mean_pos,
            realized,
            unrealized,
            fees,
            net,
            decimal_to_f64(&r.projected_net.0),
            per_fill,
            roi,
        );
    }
}

/// Github-flavoured Markdown table — paste-friendly for commit messages
/// or PR descriptions. Numeric formatting matches the table printer's
/// columns but with `|` separators + a header underline row.
fn print_markdown(symbol: &str, results: &[(String, PaperReport)]) {
    println!("### {symbol}");
    println!();
    let spot_header_cols = if spot_mode_active() {
        " usd | asset | val@mkt | harvest@P0 |"
    } else {
        ""
    };
    let spot_align_cols = if spot_mode_active() {
        "----:|------:|--------:|-----------:|"
    } else {
        ""
    };
    println!(
        "| preset | fills | fills/min | peak/min | rej | liq | volume | peak_pos | realized | unrealized | fees | NET | projNET | $/fill | ROI% |{spot_header_cols}"
    );
    println!(
        "|--------|------:|----------:|---------:|----:|----:|-------:|---------:|---------:|-----------:|-----:|----:|--------:|-------:|-----:|{spot_align_cols}"
    );
    for (name, r) in results {
        let sim_min = (r.sim_duration_secs as f64) / 60.0;
        let fpm = if sim_min > 0.0 {
            r.fills_emitted as f64 / sim_min
        } else {
            0.0
        };
        let realized = decimal_to_f64(&r.realized.0);
        let unrealized = decimal_to_f64(&r.unrealized.0);
        let fees = decimal_to_f64(&r.fees.0);
        let net = decimal_to_f64(&r.net.0);
        let per_fill = if r.fills_emitted > 0 {
            net / r.fills_emitted as f64
        } else {
            0.0
        };
        let volume = decimal_to_f64(&r.buy_volume_usdt.0) + decimal_to_f64(&r.sell_volume_usdt.0);
        let peak = decimal_to_f64(&r.peak_position_usdt.0);
        let roi = if peak > 0.0 {
            format!("{:.3}", net / peak * 100.0)
        } else {
            "—".to_string()
        };
        // Markdown escape: pipes inside cell text break the row.
        let safe_name = name.replace('|', "\\|");
        let spot_data_cols = if spot_mode_active() {
            format!(
                " {:.4} | {:.6} | {:.4} | {:.4} |",
                decimal_to_f64(&r.spot_usd.0),
                decimal_to_f64(&r.spot_asset_units.0),
                decimal_to_f64(&r.spot_value_at_market.0),
                decimal_to_f64(&r.spot_harvest_at_start.0),
            )
        } else {
            String::new()
        };
        println!(
            "| {safe_name} | {} | {:.2} | {} | {} | {} | {volume:.0} | {peak:.0} | {:.4} | {:.4} | {:.4} | {:.4} | {:.4} | {:.5} | {roi} |{spot_data_cols}",
            r.fills_emitted,
            fpm,
            r.peak_fills_per_min,
            r.rejected_orders,
            r.liquidations,
            realized,
            unrealized,
            fees,
            net,
            decimal_to_f64(&r.projected_net.0),
            per_fill,
        );
    }
    println!();
}

/// MySQL-CLI-style table renderer:
///
/// ```text
/// +-----------+-------+
/// | preset    | fills |
/// +-----------+-------+
/// | LG b=6 v=2|    29 |
/// +-----------+-------+
/// ```
///
/// First column is left-aligned (the preset name); remaining columns
/// are right-aligned (numerics). Column widths grow to fit the widest
/// cell in each. Headers + body must have the same column count.
fn render_mysql_table(headers: &[&str], rows: &[Vec<String>]) {
    let cols = headers.len();
    if cols == 0 {
        return;
    }
    let widths: Vec<usize> = (0..cols)
        .map(|i| {
            let h = headers[i].len();
            rows.iter()
                .map(|r| r.get(i).map(String::len).unwrap_or(0))
                .max()
                .unwrap_or(0)
                .max(h)
        })
        .collect();
    // Border: `+-(w+2)-+...+`
    let mut border = String::from("+");
    for &w in &widths {
        border.push_str(&"-".repeat(w + 2));
        border.push('+');
    }
    // Format one row given alignment per col (true = right, false = left).
    let row_line = |cells: &[String], rights: &[bool]| -> String {
        let mut s = String::from("|");
        for ((cell, w), right) in cells.iter().zip(widths.iter()).zip(rights.iter()) {
            if *right {
                s.push_str(&format!(" {:>w$} |", cell, w = w));
            } else {
                s.push_str(&format!(" {:<w$} |", cell, w = w));
            }
        }
        s
    };
    // Header: all left-aligned (matches MySQL).
    let header_align = vec![false; cols];
    // Body: column 0 left, rest right.
    let mut body_align = vec![true; cols];
    body_align[0] = false;
    let header_cells: Vec<String> = headers.iter().map(|s| s.to_string()).collect();
    println!("{border}");
    println!("{}", row_line(&header_cells, &header_align));
    println!("{border}");
    for row in rows {
        println!("{}", row_line(row, &body_align));
    }
    println!("{border}");
}

fn print_table(results: &[(String, PaperReport)], baseline_net: Option<f64>) {
    let skim_active = results
        .iter()
        .any(|(_, r)| r.skim_count > 0 || decimal_to_f64(&r.final_perp_balance.0) != 0.0);

    // Detect base asset label from any preset with skim active. Empty
    // (no skim) → header reads generic "base stack".
    let base_label = results
        .iter()
        .find_map(|(_, r)| {
            if r.base_asset.is_empty() {
                None
            } else {
                Some(format!("{} stack", r.base_asset))
            }
        })
        .unwrap_or_else(|| "base stack".to_string());

    // Build header + rows as Vec<Vec<String>> so a generic MySQL-style
    // renderer can compute column widths and draw the table once.
    let mut headers: Vec<&str> = Vec::new();
    let mut rows: Vec<Vec<String>> = Vec::with_capacity(results.len());
    if skim_active {
        headers.extend([
            "preset",
            "fills",
            "fills/min",
            "realized",
            "fees",
            "skims",
            base_label.as_str(),
            "perp+unreal",
            "TOTAL ACCT",
        ]);
        for (name, r) in results {
            let sim_min = (r.sim_duration_secs as f64) / 60.0;
            let fpm = if sim_min > 0.0 {
                r.fills_emitted as f64 / sim_min
            } else {
                0.0
            };
            let perp = decimal_to_f64(&r.final_perp_balance.0);
            let btc_v = decimal_to_f64(&r.final_base_value.0);
            rows.push(vec![
                name.clone(),
                r.fills_emitted.to_string(),
                format!("{fpm:.2}"),
                format!("{:.4}", decimal_to_f64(&r.realized.0)),
                format!("{:.4}", decimal_to_f64(&r.fees.0)),
                r.skim_count.to_string(),
                format!("{:.6}", decimal_to_f64(&r.base_stacked.0)),
                format!("{perp:.4}"),
                format!("{:.4}", perp + btc_v),
            ]);
        }
    } else {
        headers.extend(["preset", "fills", "fills/min", "peak/min", "rej"]);
        if liquidation_modeled() {
            headers.push("liq");
        }
        headers.extend([
            "volume",
            "peak_pos",
            "realized",
            "unrealized",
            "fees",
            "NET",
            "projNET",
            "$/fill",
            "ROI%",
        ]);
        if spot_mode_active() {
            headers.extend(["usd", "asset", "val@mkt", "harvest@P0"]);
        }
        if baseline_net.is_some() {
            headers.push("ΔNET");
        }
        for (name, r) in results {
            let sim_min = (r.sim_duration_secs as f64) / 60.0;
            let fpm = if sim_min > 0.0 {
                r.fills_emitted as f64 / sim_min
            } else {
                0.0
            };
            let net = decimal_to_f64(&r.net.0);
            let dpf = if r.fills_emitted > 0 {
                net / r.fills_emitted as f64
            } else {
                0.0
            };
            let volume =
                decimal_to_f64(&r.buy_volume_usdt.0) + decimal_to_f64(&r.sell_volume_usdt.0);
            let peak = decimal_to_f64(&r.peak_position_usdt.0);
            // ROI% = NET / peak_position × 100 — return on the largest
            // capital deployed at any moment. `—` when peak is zero
            // (preset never opened a position).
            let roi = if peak > 0.0 {
                format!("{:.3}", net / peak * 100.0)
            } else {
                "—".to_string()
            };
            let mut row = vec![
                name.clone(),
                r.fills_emitted.to_string(),
                format!("{fpm:.2}"),
                r.peak_fills_per_min.to_string(),
                r.rejected_orders.to_string(),
                format!("{volume:.0}"),
                format!("{peak:.0}"),
                format!("{:.4}", decimal_to_f64(&r.realized.0)),
                format!("{:.4}", decimal_to_f64(&r.unrealized.0)),
                format!("{:.4}", decimal_to_f64(&r.fees.0)),
                format!("{net:.4}"),
                format!("{:.4}", decimal_to_f64(&r.projected_net.0)),
                format!("{dpf:.5}"),
                roi,
            ];
            // `liq` slots right after `rej` (index 5) to match the header.
            if liquidation_modeled() {
                row.insert(5, r.liquidations.to_string());
            }
            if spot_mode_active() {
                row.push(format!("{:.4}", decimal_to_f64(&r.spot_usd.0)));
                row.push(format!("{:.6}", decimal_to_f64(&r.spot_asset_units.0)));
                row.push(format!("{:.4}", decimal_to_f64(&r.spot_value_at_market.0)));
                row.push(format!("{:.4}", decimal_to_f64(&r.spot_harvest_at_start.0)));
            }
            if let Some(bn) = baseline_net {
                let delta = net - bn;
                // Prefix `+` on positive deltas so the sign is immediately
                // visible at a glance.
                let s = if delta >= 0.0 {
                    format!("+{delta:.4}")
                } else {
                    format!("{delta:.4}")
                };
                row.push(s);
            }
            rows.push(row);
        }
    }
    println!();
    render_mysql_table(&headers, &rows);
    // Stash name_width for the best/worst footer alignment below.
    let name_width = headers[0]
        .len()
        .max(rows.iter().map(|r| r[0].len()).max().unwrap_or(0));
    // Footer: best/worst NET.
    if let (Some(best), Some(worst)) = (
        results.iter().max_by(|a, b| {
            decimal_to_f64(&a.1.net.0)
                .partial_cmp(&decimal_to_f64(&b.1.net.0))
                .unwrap()
        }),
        results.iter().min_by(|a, b| {
            decimal_to_f64(&a.1.net.0)
                .partial_cmp(&decimal_to_f64(&b.1.net.0))
                .unwrap()
        }),
    ) {
        println!(
            "best:  {:<nw$} NET = {:>11.4}",
            best.0,
            decimal_to_f64(&best.1.net.0),
            nw = name_width,
        );
        println!(
            "worst: {:<nw$} NET = {:>11.4}",
            worst.0,
            decimal_to_f64(&worst.1.net.0),
            nw = name_width,
        );
    }
    println!();
}

fn decimal_to_f64(d: &Decimal) -> f64 {
    d.to_string().parse::<f64>().unwrap_or(0.0)
}

fn split_symbol(sym: &str) -> (&str, &str) {
    for suffix in &["USDT", "BUSD", "USDC", "TUSD"] {
        if let Some(base) = sym.strip_suffix(suffix)
            && !base.is_empty()
        {
            return (base, suffix);
        }
    }
    let n = sym.len();
    if n > 4 {
        (&sym[..n - 4], &sym[n - 4..])
    } else {
        (sym, "USDT")
    }
}

// ---------------------------------------------------------------------------
// BacktestVenue (mirrors backtest.rs)
// ---------------------------------------------------------------------------

struct BacktestVenue {
    replay: Mutex<Option<ParquetReplay>>,
}

impl BacktestVenue {
    fn new(replay: ParquetReplay) -> Self {
        Self {
            replay: Mutex::new(Some(replay)),
        }
    }
}

#[async_trait]
impl Venue for BacktestVenue {
    fn id(&self) -> &str {
        "backtest"
    }

    async fn snapshot(&self, _symbol: &Symbol) -> Result<Snapshot, VenueError> {
        Err(VenueError::Internal(Box::new(std::io::Error::other(
            "BacktestVenue::snapshot not supported",
        ))))
    }

    async fn subscribe(&self, _symbol: &Symbol) -> Result<BoxStream<'_, MarketEvent>, VenueError> {
        let replay = self.replay.lock().unwrap().take().ok_or_else(|| {
            VenueError::Internal(Box::new(std::io::Error::other(
                "BacktestVenue::subscribe called twice",
            )))
        })?;
        let s = stream::unfold(replay, |mut r| async move {
            use tikr_backtest::replay::Replay;
            r.next().await.map(|ev| (ev, r))
        });
        Ok(Box::pin(s))
    }

    async fn quote(&self, _intent: QuoteIntent) -> Result<QuoteId, VenueError> {
        Ok(QuoteId::new())
    }
    async fn requote(
        &self,
        _id: QuoteId,
        _intent: QuoteIntent,
        _filled: Option<Size>,
    ) -> Result<(), VenueError> {
        Ok(())
    }
    async fn cancel(&self, _id: QuoteId) -> Result<(), VenueError> {
        Ok(())
    }
    async fn cancel_all(&self, _symbol: &Symbol) -> Result<(), VenueError> {
        Ok(())
    }
    async fn position(&self, symbol: &Symbol) -> Result<Position, VenueError> {
        Ok(Position {
            symbol: symbol.clone(),
            size: SignedSize(Decimal::ZERO),
            avg_entry: tikr_core::Price(Decimal::ZERO),
            realized_pnl: tikr_core::Notional(Decimal::ZERO),
        })
    }
}
