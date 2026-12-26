# Refactor: file sizes, seams, names and Rust rules

Status: **in progress**: the order fixes that had to come first are done, the
slices below are not started. The rules are in [AGENTS.md](../../AGENTS.md):
"File size", "Finding a seam", "Splitting is a move", "Rust" and "Naming".

This code places live orders, so what the fixes established binds every slice:
[order-rules](../order-rules.md). The order of work is fixed:

1. Reject unknown config keys (slice 1). Without this, a renamed key is silently
   ignored and the bot trades on a default.
2. Move, then cut, then rename, then the remaining idiom changes.

## Survey

Production and test lines are counted apart; inline `#[cfg(test)]` modules and
test files are tests.

**What was read.** The survey was read at `0dc8a03`: the production code of
every `.rs` file then over 500 production lines in full, the other production
files skimmed (items, lint attributes, error types and `unwrap` sites), and not
the test modules or the test and example files. The line counts and function
lengths below were measured at `be087f8`, after the order fixes. What the fixes
added or grew (`held_exit.rs`, `dispatch.rs`, `bagger_order.rs`, `supervisor.rs`
and others) has not been read for a second responsibility. No non-Rust file is
near a limit. `run` and `ci.yml` were read; the four `scripts/*.sh` were only
checked for the binaries they call.

### Past the limits

| File                                   | Prod / tests  | Verdict                                                                                                                                                                  |
| -------------------------------------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `crates/tikr-paper/src/bin/compare.rs` | 4,841 / 0     | `bin/compare/main.rs` plus `args`, `settings`, `filters`, `config_file`, `basket`, `score_dump`, `run_preset`, `report`, `backtest_venue`                                |
| `crates/tikr-paper/src/runner.rs`      | 3,523 / 2,801 | `runner/{config, liq_window, inventory, fills, publish}`; `dispatch_post_fill_actions` to `dispatch.rs`; after the cuts `reconcile`, `bagger_step`, `skim`, `equity_csv` |
| `apps/tikr/src/tui.rs`                 | 2,507 / 31    | `tui/{input, tabs, picker, account, chart, log_panel, bot_detail, widgets}`; `run` stays                                                                                 |
| `crates/tikr-binance/src/futs.rs`      | 2,228 / 266   | `futs/{orders, market, discovery, account, convert, user_trades}`                                                                                                        |
| `crates/tikr-binance/src/lib.rs`       | 2,043 / 125   | `env`, `credentials`, `streams`, `client`, `venue`; `lib.rs` keeps modules and re-exports                                                                                |
| `apps/tikr/src/config.rs`              | 1,955 / 277   | `config/{account, bagboy, strategy, rampage}`; `DashboardConfig` and `load` stay                                                                                         |
| `crates/tikr-backtest/src/fill_sim.rs` | 1,896 / 856   | `fill_sim/{config, book, place, matching, rng}`; `FillSim` stays in the parent, `mirror` is done                                                                         |

### Over 1,000 production lines

| File                                           | Prod / tests  | Verdict                                                                     |
| ---------------------------------------------- | ------------- | --------------------------------------------------------------------------- |
| `apps/tikr/src/main.rs`                        | 1,236 / 208   | `account_poller`, `price_history`, `session_dir`; the flatten to `clear.rs` |
| `crates/tikr-strategy/src/wave.rs`             | 1,171 / 1,203 | `wave/volatility` (candles, auto step)                                      |
| `crates/tikr-binance/src/user_stream.rs`       | 1,171 / 470   | `user_stream/{listen_key, spot, futures, parse}`                            |
| `crates/tikr-backtest/src/replay.rs`           | 1,138 / 271   | `replay/{parquet, retrace, stats}`                                          |
| `apps/tikr/src/rampage.rs`                     | 1,136 / 33    | `rampage/{score, rotation, spawn}`; the manager stays                       |
| `crates/tikr-strategy/src/spread_scalp/mod.rs` | 1,114 / 428   | leave: one strategy, helpers already in child modules; cut `on_event`       |
| `crates/tikr-hyperliquid/src/exchange.rs`      | 1,070 / 250   | `exchange/{wire, sign, response}`                                           |
| `apps/tikr/src/state.rs`                       | 1,064 / 53    | `state/{history, session, aggregate}`                                       |
| `crates/tikr-strategy/src/static_grid.rs`      | 1,043 / 455   | `static_grid/regime` (`RegimeTracker`)                                      |

### Smaller files with a second responsibility

| File                             | Prod / tests | Verdict                                                  |
| -------------------------------- | ------------ | -------------------------------------------------------- |
| `crates/tikr-record/src/main.rs` | 569 / 24     | `recorder` (`Recorder` and the parquet writers)          |
| `apps/tikr/src/bagboy.rs`        | 864 / 385    | `bagboy/persist` (`BagboyPersistedState`, load and save) |

## Long functions

Lengths are counted by brace matching, signature included. Every function here
is cut at the steps named, in a commit of its own, after its file has moved.
`Tidal::on_event` and `Ratchet` run only in backtests, so their cuts are
deferred.

| Function (file)                                       | Lines         | Cut at                                                                                                                                                                                         |
| ----------------------------------------------------- | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_inner` (runner)                                  | 2,323         | resume rebuild; funding; liquidation; bagger step; risk filter; live dispatch; paper fill; rejection recovery; skim; publish; external fills; status and take-profit; reconcile tick; shutdown |
| `run_sweep_collect` (compare)                         | 1,712         | one function per strategy preset                                                                                                                                                               |
| `spawn_rampage_manager` (rampage)                     | 577           | resume; discover; filter; score per `ScoreMode`; adopt orphans; retire; spawn; clean up                                                                                                        |
| `spawn_bagboy` (bagboy)                               | 440           | set up; poll fills; persist; place the ladder                                                                                                                                                  |
| `draw_account`, `draw_chart`, `draw_bot_detail` (tui) | 432, 390, 377 | one function per panel                                                                                                                                                                         |
| `run` (tikr `main.rs`)                                | 389           | config; clear; check exit; client set-up; task spawns; run; shutdown                                                                                                                           |
| `spawn_bot` (paper `spawn`)                           | 379           | one generic helper for the identical `run_with_resume` arms                                                                                                                                    |
| `BaggerState::evaluate`                               | 372           | one method per mechanism, same priority order                                                                                                                                                  |
| `Tidal::on_event`                                     | 308           | initialise; exits; grid                                                                                                                                                                        |
| `FillSim::place_or_reject`                            | 295           | order cap; post-only; spot gate; margin gate; immediate fill; rest                                                                                                                             |
| `Hydra::on_event`                                     | 289           | phase change; idle; holding                                                                                                                                                                    |
| `spawn_one_bot` (rampage)                             | 256           | build the `BotConfig` per strategy                                                                                                                                                             |
| `SpreadScalp::on_event`                               | 240           | adverse stop; risk close; cap cancels; fill path; book path                                                                                                                                    |
| `batch_requote` (binance)                             | 234           | sizes; reads; send; answers                                                                                                                                                                    |
| `spawn_account_balance_poller` (main)                 | 210           | fetch; value; publish                                                                                                                                                                          |
| `Wave::on_event`                                      | 210           | initialise; relattice; refill; emit                                                                                                                                                            |
| `LiveDispatch::place`                                 | 205           | exits; adding orders; send; answers                                                                                                                                                            |

Also over 150 lines, cut at their existing blocks: `frozen_reconcile` (flat_mm),
`main`, `print_table` (compare), `Ratchet::on_event`, `match_trade` (fill_sim),
`supervise` (supervisor), `RsiMr::on_event`, `to_spec` (build),
`build_pyramid_orders`, `with_retrace_tail`, `LoadedReplayData::load`,
`StaticGrid::on_event`. The `Args` struct of `compare` is split with
`#[command(flatten)]`. Shorter functions are cut only when a change touches
them.

## Names

Every name here is before 1.0, so no alias is kept. Each rename is its own
commit with a `Breaking` changelog entry. Names fixed from outside (Binance and
Hyperliquid wire fields, `RUST_LOG`, `XDG_*`, `HOME`, `SSH_*`) stay.

**What happens to an old name left behind.** Today an old config key is ignored
without a word, and `compare` skips a live key it does not map. After slices 1
and 2 both are errors. An old CLI flag is already an error (clap). An old
environment variable must be made an error by the slice that renames it.

### Seen by users

| Old                                                                                                       | New                                              | Kind                         | Tracked configs | User must                                            |
| --------------------------------------------------------------------------------------------------------- | ------------------------------------------------ | ---------------------------- | --------------- | ---------------------------------------------------- |
| `horizon_sec`                                                                                             | `horizon_secs`                                   | config key                   | 1               | rename the key                                       |
| `ewma_half_life_sec`                                                                                      | `ewma_half_life_secs`                            | config key                   | 2               | rename the key                                       |
| `bps` (`[bot.lg]`)                                                                                        | `inner_bps`                                      | config key                   | 0               | rename the key                                       |
| `skew_unit`                                                                                               | `skew_unit_notional`                             | config key                   | 0               | rename the key                                       |
| `[bot.sg]`                                                                                                | `[bot.static_grid]`                              | config table                 | 5               | rename the table header                              |
| `[bot.lg]`                                                                                                | `[bot.layered_grid]`                             | config table                 | 0               | rename the table header                              |
| `steps_bps`                                                                                               | `step_bps`                                       | config key (wave)            | 7               | rename the key                                       |
| `steps_inner`                                                                                             | `inner_steps`                                    | config key (wave)            | 7               | rename the key                                       |
| `grid_levels`                                                                                             | `levels`                                         | config key (tide)            | 9               | rename the key                                       |
| `max_notional` (`[rampage]`)                                                                              | `max_min_order_usdt`, by the suffix chosen       | config key                   | 1               | rename the key                                       |
| `cap_pct` (`[account.bagger]`)                                                                            | `max_bag_pct`                                    | config key                   | 0               | rename the key and the `--bagger-*` flag             |
| `tick_offset`, `order_tick_offset`, `quote_offset_ticks`                                                  | `offset_ticks`                                   | config keys                  | 1, 2, 4         | rename the key                                       |
| `order_tick_tolerance`, `price_tolerance_ticks`                                                           | `tolerance_ticks`                                | config keys                  | 2, 8            | rename the key                                       |
| `min_volume_usdc` (alias)                                                                                 | removed; `min_volume_usdt`, by the suffix chosen | config key                   | 3               | rename the key                                       |
| `*_usdt`, `min_bot_capital_usdc`                                                                          | `*_quote`, by the suffix chosen                  | config keys                  | many            | rename the keys                                      |
| `kind = "flat_mm"`, `"avellaneda_stoikov"`                                                                | `flat-mm`, `avellaneda-stoikov`                  | config value (`[rampage]`)   | 2               | use the spelling `[[bot]] strategy` already uses     |
| short ids `sg`, `lg`, `ss`, `fm`, `wv` and the rest                                                       | removed, if dropped                              | config value                 | 0               | write the full strategy name                         |
| `MEXC_API_KEY`, `MEXC_API_SECRET`                                                                         | `TIKR_MEXC_API_KEY`, `TIKR_MEXC_API_SECRET`      | environment variable         | —               | rename in `.env`; the old name alone must stop start |
| `TIKR_FILLSIM_DIAG`                                                                                       | removed with `FillDiag`                          | environment variable         | —               | nothing                                              |
| `--wave-grid-levels-list`, `--tide-grid-levels-list`                                                      | `--wave-levels-list`, `--tide-levels-list`       | `compare` flag, template key | —               | rename in commands and sweep templates               |
| `--wave-refill-threshold`                                                                                 | `--wave-round-trips`                             | `compare` flag               | —               | same                                                 |
| `--flat-mm-skew-bps-list`, `-imbalance-bps-list`, `-chase-list`, `-lattice-band`, `-underwater-frac-list` | the key's name in kebab-case, `-list` kept       | `compare` flags              | —               | same                                                 |

The config counts are tracked dashboard configs that set the key.

### Code only

| Old                                                                    | New                                                             | Kind      |
| ---------------------------------------------------------------------- | --------------------------------------------------------------- | --------- |
| `BookState` in `fill_sim` and in `replay`                              | `SimBook`, `ReplayBook`                                         | types     |
| `minute_close_mids`                                                    | `bucketed_close_mids`                                           | function  |
| 21 `get_*` functions (`git grep -nE '\bfn get_'`)                      | the noun or `fetch_*`                                           | functions |
| `<x>_default_<key>`, `tide_auto_default_*`, `wave_auto_default_*`      | `DEFAULT_<KEY>` constants; `build.rs` uses them, not its copies | defaults  |
| `RISK_CLOSE_RETRY_NS`, `SL_CLOSE_RETRY_NS`, `CLOSE_RETRY_NS` (7 files) | one `CLOSE_RETRY_DELAY: Duration`                               | constant  |
| `spread_scalp/mod.rs`                                                  | `spread_scalp.rs` (the one `mod.rs`; new folders use `x.rs`)    | file      |

No test is named `test_…` (the `fn test_` hits are helpers). Serialised field
names in `PaperReport`, `SessionState`, `RiskState` and `BagboyPersistedState`
are **not** renamed: old files on disk would load with data missing.

## Rust idiom

- **Lints not adopted.** No manifest has `[workspace.lints]` or `[lints]`.
- **`allow`s without a reason.** 42, beside a few `expect`s that give one
  (`git grep -hoE '#!?\[allow\([^)]*\)' -- '*.rs' | sort | uniq -c`): 28
  `too_many_arguments`, 10 `dead_code`, and one each of `wrong_self_convention`,
  `type_complexity`, `derivable_impls` and a file-wide `collapsible_match` in
  `tui.rs`. The argument lists (`finalize`, `apply_fill`) become structs.
- **Dead code.** `futs::get_position_amount`, `futs::list_perp_wave_info` and
  `ExecutionReport` have no caller (`git grep -nw`). `FillDiag` is marked
  temporary.
- **Strategy ids as strings.** `to_spec`, `strategy_notional`,
  `strategy_max_position` and `max_open_orders_for` in `build.rs` each repeat
  the list, and `compare` has another. Becomes `enum StrategyKind` with
  `FromStr`.
- **Errors matched by text.** `dispatch.rs` classifies a failed placement by
  `format!("{e:?}")` (`-5022`, `Post Only`, `RateLimited`, `-4400`,
  `Quantitative Rules`), and `is_post_only_race` in `held_exit.rs` matches the
  reason. The adapter returns a `VenueError` variant instead.
- **String errors in binaries.** `compare` and `record_binance` return
  `Result<_, String>`. Left.
- **Panics on input.** `split_symbol_assets` in `bagboy` slices config text by
  byte. `StaticGrid::new` asserts on config values. Both become errors at load.
  The fixed keymap `unwrap`s in `tui.rs` become `expect` with the reason. There
  are 50 `unwrap` or `expect` calls outside test code in all.
- **Float sorts.** `compare` sorts with `partial_cmp(..).unwrap()`; use
  `total_cmp`.
- **Global settings.** `compare` passes run settings through statics
  (`BALANCE_COMPOUNDING`, `LIQUIDATION`, `BAGGER`, `RUNNER_MIN_NOTIONAL` and
  others). Becomes one settings struct.
- **`bool` tuples.** `StaticGrid::build_batch` returns
  `(Vec<Action>, bool, bool)`; `trend_suppress` and `cap_suppress` in `ratchet`
  return `(bool, bool)`. `rebuild_decision` takes an unused `cur_pos_ratio`.
- **Repeats.** `compare` builds `RunnerConfig` twice. `main.rs` and `venue.rs`
  clone `BinanceKeyMaterial` by hand, though it is `Clone`. The strategy crate
  has 16 `quote_size` functions and several step-rounding helpers. Merge only
  copies that behave the same: some guard the rounded-up minimum notional and
  some do not. `wave` and `tidal` share their lattice maths almost word for
  word; see "Left alone".
- **Decimal to number through a string.** 9 one-line `to_string().parse` sites;
  use `ToPrimitive`.
- **HTTP clients without timeouts.** `reqwest::Client::new()` in `main.rs`,
  `rampage.rs`, `bnb_refill.rs` and `compare.rs`, the one `subscribe_fills`
  builds in `venue.rs`, Hyperliquid's info client (`client.rs`) and Bybit's
  (public data only). MEXC's and Binance's REST clients have timeouts. Use one
  client with timeouts. This changes behaviour: a request can then time out.

## How equal behaviour is shown

A fix or a rename is not equal behaviour; it gets a test seen to fail without
it. For everything else:

- **M (move):** the line comparison in AGENTS.md "Splitting is a move", by a
  script first shown to catch a planted change; the same test names before and
  after. Code leaving a `tokio::select!` arm is reformatted by rustfmt, so
  compare it with whitespace ignored.
- **R (requests):** a local listener records each request (method, path,
  parameters without `timestamp` and `signature`) and plays back scripted
  replies.
- **C (calls):** the mock venue of the runner tests writes one log of every call
  with its arguments, in order across call types, each batch as one entry. A
  scripted run gives the same log before and after. The cases are a normal run,
  rate limit, timeout, reject, unknown order, partial fill and duplicate fill.
- **A (actions):** a fixed event sequence gives the same `Vec<Action>`.
- **T (table):** `compare` on data from the `gen_synth` example, with
  `--autodetect-filters false`, prints the same table.
- **P (pieces):** the reviewer puts the cut pieces back and compares them with
  the old function, as AGENTS.md asks of every cut. On its own it is used only
  where no test can reach.

A C, R, A or T test is written before the change it guards, and is seen to fail
on a planted change before it counts.

## Slices, in build order

Each slice is one coder and one review. A move slice takes one source file. Each
keeps the [order rules](../order-rules.md).

### Configuration and backtest fixes

1. **Reject unknown keys.** `deny_unknown_fields` on every struct in
   `config.rs`, and on `ScoreMode` and `RampageStrategy` (check that it holds
   inside and beside `params`). Also reject a `[bot.<name>]` table that does not
   match the bot's `strategy`; `[bot.sg]` counts as `static-grid` and `[bot.lg]`
   as `layered-grid` until slice 55. Needs
   [the tide configs](../backlog/tide-auto-configs.md) answered first: of the
   tracked dashboard configs, only those with a `[tide_auto]` table fail. A
   comment in `config/hydra.majors.toml` lists a `notional` under `[bot.hydra]`
   that no struct reads. Fix README.md's examples in the same commit: `[[bots]]`
   (the code reads `[[bot]]`), and the rampage `wave` params, none of whose keys
   the `Wave` variant of `RampageStrategy` has, so that bot runs on defaults.
   Proof: a misspelt key in each table is rejected; every tracked config loads,
   and the test checks it found some. Must not break: the other configs,
   `--check`. Breaking for untracked configs: say so in the changelog.
2. **`compare` maps a live config in full, or refuses it.** Today only `wave`
   and `flat_mm` params are mapped, the rest are dropped without a word,
   `[bot.sg]` and `[bot.lg]` are not read, and multi-word names select nothing.
   Every strategy's keys are mapped, or the config is an error. Proof: every
   tracked config goes through the translator, and each flag it should set is
   asserted. Must not break: flag-named sweep templates.
3. **`compare` spot filters.** Read `minNotional` from the spot `NOTIONAL`
   filter. Test: a canned spot `exchangeInfo` gives a minimum above zero.
4. **Stale backtest docs.** BACKTEST.md documents a `backtest` binary, which
   does not exist, and `record_binance` under `tikr-backtest`, where it is not
   (`tikr-record` has it). Doc comments in `compare.rs` name
   `--no-autodetect-filters`; the flag is `--autodetect-filters false`.
5. **Delete dead code**, as [decided](../backlog/dead-code-and-legacy-paths.md).

### Moves

Tools that place no live order first.

6. **`compare.rs`** to `bin/compare/main.rs` and siblings; update `[[bin]]` in
   `tikr-paper`. `run_sweep_collect` moves whole to `sweep.rs`, and `Args` to
   `args.rs`. M, T.
7. **`replay.rs`.** M and the golden tests.
8. **`tikr-record/src/main.rs`.** M.
9. **`fill_sim.rs`.** M, T. It is also the live order mirror.
10. **`tui.rs`.** M.
11. **`state.rs`.** M. Serialised names untouched.
12. **`config.rs`.** M.
13. **`rampage.rs`.** Helpers only; the manager moves whole. M.
14. **`main.rs`.** M.
15. **Panics on input.** `split_symbol_assets` in `bagboy` and the asserts in
    `StaticGrid::new` become errors at load. A test each.
16. **`bagboy.rs`.** M. The `#[cfg(unix)]` block is checked by CI on Windows.
17. **`user_stream.rs`.** M.
18. **`futs.rs`.** Re-export from `futs`. M, and the R tests unchanged.
19. **`tikr-binance/src/lib.rs`.** `impl Venue` moves whole. Public paths are
    re-exported; `#![deny(missing_docs)]` stays. M, R.
20. **Hyperliquid `exchange.rs`.** Add R first: the msgpack bytes and body of
    each signed action. Struct field order is part of the signature. M, R.
21. **`runner.rs`.** M, C. Homes:
    - `config`: the config structs and their `Default`.
    - `liq_window`: `LiqWindow`.
    - `inventory`: `apply_bot_inventory_cap`, `apply_inventory_size_boost`.
    - `fills`: `TradeDedup`, `FillRateTracker`, `apply_fill`.
    - `publish`: `finalize`, `publish_live`, `live_metrics`.
    - `dispatch_post_fill_actions` joins the existing `dispatch.rs`.
    - The parent keeps `run`, `run_with_resume`, `run_inner` and the small
      helpers (`wall_clock_ns`, `snapshot_mid`, `empty_snapshot`, `event_ts`,
      `make_run_id`).
22. **`wave.rs`** (`volatility`). M, A.
23. **`static_grid.rs`** (`regime`). M.
24. **`spread_scalp/mod.rs`** becomes `spread_scalp.rs`. A file rename. M.

### Needed before the cuts

25. **`StrategyKind`.** First, so `to_spec` and the lists are cut once. Proof: a
    table test, written first, of every id accepted today and the `BotSpec` it
    builds.
26. **`RunCounters` and context structs in `runner`.** `run_inner` cannot be cut
    while its state is some thirty locals. Proof: C, T.

### Cuts

Order code gets its test first, in a commit before the cut.

27. `Hydra::on_event`. A.
28. `SpreadScalp::on_event` and `try_keep_close_side`. A.
29. `Wave::on_event`. A, T.
30. `frozen_reconcile`, `StaticGrid::on_event`, `RsiMr::on_event`. A.
31. `BaggerState::evaluate`. A table of inputs to decisions, then P.
32. `place_or_reject` and `match_trade`. Fill sequence tests, T.
33. `replay` (`load`, `with_retrace_tail`). Golden tests.
34. `spawn_bot`. C per variant; `liq-fade` still gets its liquidation channel.
35. `build.rs` builders. Slice 25's table.
36. `batch_requote` and `with_credentials`. R, REST and WebSocket.
37. `LiveDispatch::place`. C.
38. `run_inner`, resume rebuild and shutdown. C.
39. `run_inner`, funding and liquidation. C, T.
40. `run_inner`, bagger step. C, T.
41. `run_inner`, skim and equity CSV. T, and the same CSV file.
42. `run_inner`, take-profit. C.
43. `run_inner`, status. The same log line for a scripted run.
44. `run_inner`, reconcile tick. C.
45. `run_inner`, live dispatch call and paper fill. C, T.
46. `run_sweep_collect` to `presets/<strategy>`, and `Args` with `flatten`. Also
    `compare`'s `main` and `print_table`. T, and the same `--help` text apart
    from order.
47. Rampage manager and `spawn_one_bot`. They are barely tested. Pull out
    scoring and `should_defer_rotation` as pure functions with tests; R for a
    full cycle.
48. `tikr`'s `run` and account poller. R.
49. `spawn_bagboy`. R.
50. `supervise`. R.
51. `tui` panels. Add `TestBackend` buffer snapshots first; unchanged after.

### Renames

One commit per row of the names tables, with configs, README.md, the `compare`
translator and the changelog in the same commit. Proof: every tracked config
builds the same `BotSpec` before and after (slice 25's table), and the old name
is rejected.

52. Time, unit and tick keys.
53. Lattice keys (`step_bps`, `inner_steps`, `levels`, `inner_bps`).
54. Money keys, with [the suffix chosen](../backlog/money-key-suffix.md), and
    `max_bag_pct`.
55. Strategy values ([short ids](../backlog/short-strategy-ids.md) as decided),
    `[bot.static_grid]` and `[bot.layered_grid]`.
56. MEXC environment variables. Test: the old name alone stops the start.
57. `compare` flags.
58. Code-only names.

### Remaining idiom

59. `VenueError` variants replace text matching. A table test, written first,
    maps each adapter error to the class the string match gives today.
60. HTTP client timeouts.
61. Shared lints, then `allow` to `expect` with a reason.
62. `bool` tuples.
63. `compare` settings struct.
64. `Decimal` conversions, float sorts and keymap `unwrap`s.

## What breaks silently here

- **Config.** Unknown keys (slice 1), a `[bot.<name>]` table for another
  strategy (slice 1), and `compare`'s translator (slice 2).
- **Files on disk.** Session state, reports, risk state and bagboy totals are
  read back by field name. The session directory is a hash of the config path.
- **Logs.** `run` filters for `status`, `fill`, `WARN` and `ERROR`: keep the
  words. The TUI routes logs by the `bot` span's `symbol`. `tikr_paper::status`
  is an explicit target; other targets follow the module path.
- **Wire order.** Hyperliquid signs struct field order. Binance signs the query
  string as built.
- **Manifests.** `[[bin]] path` for `compare`.
- **Comments and docs that name files.** `compare.rs` and `runner.rs` name
  `apps/tikr/src/main.rs`; `compare.rs` names `rampage.rs::grid_vol_bps`;
  `supervisor.rs` names `rampage.rs`; `golden.rs` names `replay.rs`;
  `risk_capstone.rs` names `runner.rs`; `sign_roundtrip.rs` names `exchange.rs`;
  AGENTS.md names `bagboy.rs`.
- **CI text.** It greps the warning phrases in README.md and LICENSE: README
  edits keep them.
- **rustfmt.** `rustfmt.toml` says edition 2021; standalone runs need
  `--edition 2024 --config imports_layout=Vertical`. It does not format inside
  `tokio::select!`.

## Checks

Each slice runs the list in AGENTS.md "Before a push". CI alone proves the
Windows and macOS builds. Nothing in CI reaches a venue: the `#[ignore]` tests
and a [testnet drill](../testnet-drill.md) are done by hand, and are wanted
after slices 13, 14, 16 to 19, 21, 36 to 45 and 47 to 50.

## Order against other plans and branches

The backlog's [`ed25519-dalek` 3 move](../backlog/ed25519-dalek-3.md) touches
`sign.rs`, which no slice moves. A polars update touches `replay.rs` and can go
before or after slice 7.

## Left alone

- `lib.rs` of `tikr-core` (a type list), `flat_mm.rs` and `keel.rs` (two modes
  of one strategy each), `bagger.rs`, `ws_order.rs`, `supervisor.rs`,
  `build.rs`, `spawn.rs`: one job each, under 1,000 lines.
- The `on_notional_updated` bodies in each strategy: short, and a shared one
  needs a new trait method only to remove them.
- `scale_min` and `scale_max`: a family prefix wins over `max_*`.
- `Tidal::on_event`, `Ratchet`, and a shared lattice module for `wave` and
  `tidal`: `tidal` and `ratchet` have no arm in `build.rs`, so only backtests
  run them. Deferred.
- The strategy names `tide` and `tidal`.
