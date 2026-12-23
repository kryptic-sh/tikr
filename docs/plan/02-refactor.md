# 02 — Refactor: file sizes, seams, names and Rust rules

Status: **in progress**. The owner asked for the plan and approved fixing F1 to
F13 now (2026-12-23). F0 and F1 are in progress on `fix/live-orders`; nothing
else is done. The rules are in [AGENTS.md](../../AGENTS.md): "File size",
"Finding a seam", "Splitting is a move", "Rust" and "Naming". All figures were
measured at `0dc8a03`.

This code places live orders, so the order of work is fixed:

1. [Fixes first](#fixes-first): the bugs that live trading can reach. No code
   that places, replaces or cancels orders moves before its fix.
2. Reject unknown config keys (slice 1). Without this, a renamed key is silently
   ignored and the bot trades on a default.
3. Move, then cut, then rename, then the remaining idiom changes.

## Survey

Production and test lines are counted apart; inline `#[cfg(test)]` modules and
test files are tests.

**What was read.** The production code of every `.rs` file over 500 production
lines (33 files) was read in full. The other 68 production files were skimmed:
items, lint attributes, error types and `unwrap` sites. Test modules and the 13
test and example files were not read. `run` and `ci.yml` were read. The four
`scripts/*.sh` were only checked for the binaries they call. No non-Rust file is
near a limit: the longest tracked one that is not a document or lockfile is a
config of 228 lines.

### Past the limits

| File                                   | Prod / tests  | Verdict                                                                                                                                               |
| -------------------------------------- | ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/tikr-paper/src/bin/compare.rs` | 4,830 / 0     | `bin/compare/main.rs` plus `args`, `settings`, `filters`, `config_file`, `basket`, `score_dump`, `run_preset`, `report`, `backtest_venue`             |
| `crates/tikr-paper/src/runner.rs`      | 3,925 / 1,454 | `runner/{config, liq_window, inventory, fills,    dispatch, publish}`; after the cuts `reconcile`, `take_profit`, `bagger_step`, `skim`, `equity_csv` |
| `apps/tikr/src/tui.rs`                 | 2,502 / 31    | `tui/{input, tabs, picker, account, chart, log_panel, bot_detail, widgets}`; `run` stays                                                              |
| `crates/tikr-binance/src/futs.rs`      | 2,107 / 206   | `futs/{orders, market, discovery, account, convert, user_trades}`                                                                                     |
| `apps/tikr/src/config.rs`              | 1,955 / 277   | `config/{account, bagboy, strategy, rampage}`; `DashboardConfig` and `load` stay                                                                      |
| `crates/tikr-backtest/src/fill_sim.rs` | 1,834 / 829   | `fill_sim/{config, book, place, matching, mirror, rng}`; `FillSim` stays in the parent                                                                |
| `crates/tikr-binance/src/lib.rs`       | 1,738 / 140   | `env`, `credentials`, `streams`, `client`, `venue`; `lib.rs` keeps modules and re-exports                                                             |

### Over 1,000 production lines

| File                                           | Prod / tests  | Verdict                                                               |
| ---------------------------------------------- | ------------- | --------------------------------------------------------------------- |
| `crates/tikr-strategy/src/wave.rs`             | 1,166 / 1,202 | `wave/volatility` (candles, auto step)                                |
| `crates/tikr-binance/src/user_stream.rs`       | 1,146 / 294   | `user_stream/{listen_key, spot, futures, parse}`                      |
| `apps/tikr/src/main.rs`                        | 1,143 / 100   | `account_poller`, `clear`, `price_history`, `session_dir`             |
| `crates/tikr-backtest/src/replay.rs`           | 1,138 / 271   | `replay/{parquet, retrace, stats}`                                    |
| `apps/tikr/src/rampage.rs`                     | 1,123 / 0     | `rampage/{score, rotation, spawn}`; the manager stays                 |
| `crates/tikr-strategy/src/spread_scalp/mod.rs` | 1,075 / 320   | leave: one strategy, helpers already in child modules; cut `on_event` |
| `crates/tikr-strategy/src/static_grid.rs`      | 1,038 / 454   | `static_grid/regime` (`RegimeTracker`)                                |
| `apps/tikr/src/state.rs`                       | 1,011 / 53    | `state/{history, session, aggregate}`                                 |
| `crates/tikr-hyperliquid/src/exchange.rs`      | 1,008 / 242   | `exchange/{wire, sign, response}`                                     |

### Smaller files with a second responsibility

| File                             | Prod / tests | Verdict                                                  |
| -------------------------------- | ------------ | -------------------------------------------------------- |
| `crates/tikr-record/src/main.rs` | 569 / 24     | `recorder` (`Recorder` and the parquet writers)          |
| `apps/tikr/src/bagboy.rs`        | 582 / 121    | `bagboy/persist` (`BagboyPersistedState`, load and save) |

The other files have one job each and need no split.

## Long functions

Lengths are counted by brace matching, signature included. Every function here
is cut at the steps named, in a commit of its own, after its file has moved.
`Tidal::on_event` and `Ratchet` run only in backtests, so their cuts are
deferred.

| Function (file)                                       | Lines         | Cut at                                                                                                                                                                                         |
| ----------------------------------------------------- | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_inner` (runner)                                  | 2,420         | resume rebuild; funding; liquidation; bagger step; risk filter; live dispatch; paper fill; rejection recovery; skim; publish; external fills; status and take-profit; reconcile tick; shutdown |
| `run_sweep_collect` (compare)                         | 1,712         | one function per strategy preset                                                                                                                                                               |
| `spawn_rampage_manager` (rampage)                     | 583           | resume; discover; filter; score per `ScoreMode`; adopt orphans; retire; spawn; clean up                                                                                                        |
| `draw_account`, `draw_chart`, `draw_bot_detail` (tui) | 432, 390, 376 | one function per panel                                                                                                                                                                         |
| `spawn_bagboy` (bagboy)                               | 413           | set up; poll fills; persist; place the ladder                                                                                                                                                  |
| `spawn_bot` (paper `spawn`)                           | 379           | one generic helper for the identical `run_with_resume` arms                                                                                                                                    |
| `main` (tikr)                                         | 374           | config; clear; check exit; client set-up; task spawns; run; shutdown                                                                                                                           |
| `dispatch_post_fill_actions` (runner)                 | 373           | cancel; quote; requote; record failures                                                                                                                                                        |
| `BaggerState::evaluate`                               | 350           | one method per mechanism, same priority order                                                                                                                                                  |
| `Tidal::on_event`                                     | 308           | initialise; exits; grid                                                                                                                                                                        |
| `FillSim::place_or_reject`                            | 296           | order cap; post-only; spot gate; margin gate; immediate fill; rest                                                                                                                             |
| `Hydra::on_event`                                     | 289           | phase change; idle; holding                                                                                                                                                                    |
| `spawn_account_balance_poller` (main)                 | 280           | fetch; value; publish                                                                                                                                                                          |
| `spawn_one_bot` (rampage)                             | 258           | build the `BotConfig` per strategy                                                                                                                                                             |
| `SpreadScalp::on_event`                               | 239           | adverse stop; risk close; cap cancels; fill path; book path                                                                                                                                    |
| `Wave::on_event`                                      | 210           | initialise; relattice; refill; emit                                                                                                                                                            |

Also over 150 lines, cut at their existing blocks: `frozen_reconcile` (flat_mm),
`main`, `print_table` (compare), `build_pyramid_orders`, `Ratchet::on_event`,
`match_trade` (fill_sim), `spawn_supervisor`, `run_once` (supervisor),
`batch_requote` (binance), `to_spec` (build), `with_retrace_tail`,
`LoadedReplayData::load`, `StaticGrid::on_event`, `RsiMr::on_event`. The `Args`
struct of `compare` is split with `#[command(flatten)]`. Shorter functions are
cut only when a change touches them.

## Names

Every name here is before 1.0, so no alias is kept. Each rename is its own
commit with a `Breaking` changelog entry. Names fixed from outside (Binance and
Hyperliquid wire fields, `RUST_LOG`, `XDG_*`, `HOME`, `SSH_*`) stay.

**What happens to an old name left behind.** Today an old config key is ignored
without a word, and `compare` skips a live key it does not map. After slices 1
and 2 both are errors. An old CLI flag is already an error (clap). An old
environment variable must be made an error by the slice that renames it.

### Seen by users

| Old                                                                                                       | New                                         | Kind                         | Tracked configs | User must                                            |
| --------------------------------------------------------------------------------------------------------- | ------------------------------------------- | ---------------------------- | --------------- | ---------------------------------------------------- |
| `horizon_sec`                                                                                             | `horizon_secs`                              | config key                   | 1               | rename the key                                       |
| `ewma_half_life_sec`                                                                                      | `ewma_half_life_secs`                       | config key                   | 2               | rename the key                                       |
| `bps` (`[bot.lg]`)                                                                                        | `inner_bps`                                 | config key                   | 0               | rename the key                                       |
| `skew_unit`                                                                                               | `skew_unit_notional`                        | config key                   | 0               | rename the key                                       |
| `[bot.sg]`                                                                                                | `[bot.static_grid]`                         | config table                 | 5               | rename the table header                              |
| `[bot.lg]`                                                                                                | `[bot.layered_grid]`                        | config table                 | 0               | rename the table header                              |
| `steps_bps`                                                                                               | `step_bps`                                  | config key (wave)            | 7               | rename the key                                       |
| `steps_inner`                                                                                             | `inner_steps`                               | config key (wave)            | 7               | rename the key                                       |
| `grid_levels`                                                                                             | `levels`                                    | config key (tide)            | 9               | rename the key                                       |
| `max_notional` (`[rampage]`)                                                                              | `max_min_order_usdt` (see D4)               | config key                   | 1               | rename the key                                       |
| `cap_pct` (`[account.bagger]`)                                                                            | `max_bag_pct`                               | config key                   | 0               | rename the key and the `--bagger-*` flag             |
| `tick_offset`, `order_tick_offset`, `quote_offset_ticks`                                                  | `offset_ticks`                              | config keys                  | 1, 2, 4         | rename the key                                       |
| `order_tick_tolerance`, `price_tolerance_ticks`                                                           | `tolerance_ticks`                           | config keys                  | 2, 8            | rename the key                                       |
| `min_volume_usdc` (alias)                                                                                 | removed; `min_volume_usdt` (see D4)         | config key                   | 3               | rename the key                                       |
| `*_usdt`, `min_bot_capital_usdc`                                                                          | `*_quote` (D4)                              | config keys                  | many            | rename the keys                                      |
| `kind = "flat_mm"`, `"avellaneda_stoikov"`                                                                | `flat-mm`, `avellaneda-stoikov`             | config value (`[rampage]`)   | 2               | use the spelling `[[bot]] strategy` already uses     |
| short ids `sg`, `lg`, `ss`, `fm`, `wv` and the rest                                                       | removed (D6)                                | config value                 | 0               | write the full strategy name                         |
| `MEXC_API_KEY`, `MEXC_API_SECRET`                                                                         | `TIKR_MEXC_API_KEY`, `TIKR_MEXC_API_SECRET` | environment variable         | —               | rename in `.env`; the old name alone must stop start |
| `TIKR_FILLSIM_DIAG`                                                                                       | removed with `FillDiag`                     | environment variable         | —               | nothing                                              |
| `--wave-grid-levels-list`, `--tide-grid-levels-list`                                                      | `--wave-levels-list`, `--tide-levels-list`  | `compare` flag, template key | —               | rename in commands and sweep templates               |
| `--wave-refill-threshold`                                                                                 | `--wave-round-trips`                        | `compare` flag               | —               | same                                                 |
| `--flat-mm-skew-bps-list`, `-imbalance-bps-list`, `-chase-list`, `-lattice-band`, `-underwater-frac-list` | the key's name in kebab-case, `-list` kept  | `compare` flags              | —               | same                                                 |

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
- **`allow`s without a reason.** 42, and no `expect`
  (`git grep -hoE '#!?\[allow\([^)]*\)' -- '*.rs' | sort | uniq -c`): 28
  `too_many_arguments`, 10 `dead_code`, and one each of `wrong_self_convention`,
  `type_complexity`, `derivable_impls` and a file-wide `collapsible_match` in
  `tui.rs`. The argument lists (`finalize`, `apply_fill`) become structs.
- **Dead code.** `futs::get_position_amount`, `futs::list_perp_wave_info` and
  `ExecutionReport` have no caller (`git grep -nw`). `FillDiag` is marked
  temporary. The live recovery loop in `dispatch_post_fill_actions` can never
  run; F4 deletes it.
- **Strategy ids as strings.** `to_spec`, `strategy_notional`,
  `strategy_max_position` and `max_open_orders_for` in `build.rs` each repeat
  the list, and `compare` has another. Becomes `enum StrategyKind` with
  `FromStr`.
- **Errors matched by text.** `runner` classifies `format!("{e:?}")` by `-5022`,
  `Post Only`, `RateLimited`, `-4400` and `Quantitative Rules`, in three places.
  The adapter returns a `VenueError` variant instead.
- **Errors lose their source.** `network_err` in `futs`, Binance `spot` and
  Hyperliquid `exchange` turns `reqwest::Error` into a string. On signed Binance
  requests the string holds the URL with its signature. F12.
- **String errors in a library.** The credential loaders in `tikr-binance`
  return `Result<_, String>`. They get a typed error (F12). The same type in the
  `compare` and `record_binance` binaries is left.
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
  clone `BinanceKeyMaterial` by hand. The strategy crate has 15 `quote_size`
  functions and several step-rounding helpers. Merge only copies that behave the
  same: some guard the rounded-up minimum notional and some do not. `wave` and
  `tidal` share their lattice maths almost word for word; see "Left alone".
- **Decimal to number through a string.** 9 one-line `to_string().parse` sites;
  use `ToPrimitive`.
- **HTTP clients without timeouts.** `reqwest::Client::new()` in `main.rs`,
  `rampage.rs`, `bnb_refill.rs` and `compare.rs`. Use one client with timeouts.
  This changes behaviour: a request can then time out.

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
- **C (calls):** the mock venue writes one log of every call with its arguments,
  in order across call types, each batch as one entry. A scripted run gives the
  same log before and after. The cases are a normal run, rate limit, timeout,
  reject, unknown order, partial fill and duplicate fill.
- **A (actions):** a fixed event sequence gives the same `Vec<Action>`.
- **T (table):** `compare` on data from the `gen_synth` example, with
  `--autodetect-filters false`, prints the same table.
- **P (pieces):** the reviewer puts the cut pieces back and compares them with
  the old function, as AGENTS.md asks of every cut. On its own it is used only
  where no test can reach.

A C, R, A or T test is written before the change it guards, and is seen to fail
on a planted change before it counts.

## Fixes first

This is the gate before slice 1. The numbers rank the risk, worst first;
[the backlog](../backlog.md) describes each bug. Build order: F0, F1, F3, F4,
F2, F5, F6, then F7 to F12; F13 at any time. The `UnknownQuote` part of F5 lands
with F6.

**F0. Test seams.** No behaviour change; the existing tests pass unchanged.

- Extend the `MockVenue` in `runner` for C: one ordered log, batch calls,
  scripted errors, `position`, `open_orders`, `reduce_only_limit`,
  `market_close`, and scripted partial and duplicate fills.
- Give `runner` a clock a test can move. Paused tokio time does not move
  `std::time::Instant`, which the cooldowns use; `tokio::time::Instant` is the
  smallest change.
- Make the REST base URL of `BinanceClient` and the URL of `WsOrderClient`
  fields, so local listeners can answer (tokio and tokio-tungstenite, no new
  dependency). Accounts with Ed25519 keys send orders over the WebSocket.

**F1. New orders follow a failed cancel.**

- Trigger: an error from `cancel_all`, or from a single `cancel` (`spread-scalp`
  sends `[Cancel, Quote]`).
- Cost: two sets of orders rest, and two exits can flip the position.
- Fix: one function dispatches for both live paths. `QuoteIntent` gets a
  reduce-only flag, honoured by the REST and WebSocket place calls, and every
  close and exit of these sets it: `risk::build_close`, `rsi-mr`, `hydra`,
  `spread-scalp`, `micro-mean-reversion`, `liq-fade`'s `make_tp_quote` and the
  flatten's limit close (`reduce_only_limit` does not serve, as it is
  post-only). After a failed cancel, reduce-only closes go out anyway, maker
  exits are held, and only orders that add exposure are withheld.
- A close is never dropped: `rsi-mr` and `liq-fade` clear their state when they
  emit it. A reduce-only order also skips the side lockout
  (`MAX_FAILS_PER_SIDE`), the runner's minimum-notional filter,
  `bump_size_for_min_notional` and the minimum-notional check of `validate_qty`.
- The held-exit rule starts here: while a position has no resting exit, keep
  trying at a bounded rate; while it has one, add none; recheck position, size
  and price before each try. An exit is an order on the side that reduces the
  position, flagged or not, and any resting order on that side counts as one.
  The runner only retries an exit a strategy emitted; it never makes one.
- "Add none while it has one" is for maker exits only. A taker close (stop,
  timeout, flatten) is always sent, and retried at the bounded rate until the
  position is flat.
- -2022 is Binance's `REDUCE_ONLY_REJECT`, and gets its own result in
  `parse_binance_error_code`, which calls it a duplicate client order id today.
  On it, read the position first. Flat or on the other side: drop the close.
  Otherwise cancel every order resting on the reducing side, flagged or not,
  then resend at the current size and price. A maker exit refused with -2022
  reads the position again too.
- If that cancel fails, keep retrying both and log an error each time. "Unknown
  order" on the cancel may mean the exit filled: read the position again first.
- The same rule covers `market_close` (the bagger in F8, `--clear`, the rampage
  flattens).
- Check on testnet that a stop is accepted while a reduce-only exit rests: that
  -2022 also means a conflict with resting orders comes from a search summary,
  not from a run.
- Test: C with `cancel_all`, then `cancel`, scripted to fail: a close still goes
  out, a maker exit waits until the cancel succeeds, and no order that adds
  exposure follows. A dust close goes out with its side locked. With a resting
  exit, a failed cancel and a -2022 reply, the log shows the cancel and then the
  stop, in that order. A flat position sends nothing more.

**F2. The 30 s sweep and restarts leave a position with no exit.**

- Trigger: `ladder-reentry` at its first sweep; `simple-gap` after one fill;
  every restart, as `run_once` and the runner's start cancel all orders.
- Cost: a position with no exit. Neither the ladder nor the gap seeds again.
  `micro-mean-reversion`, `rsi-mr` and `liq-fade` build none for an inherited
  position, and `rsi-mr` can enter again on top of it.
- Fix: `simple-gap` gains an order with each fill, so its limit is 0 (sweep
  off). The ladder's limit follows its `levels`. After a sweep's cancel the
  mirror is emptied, not reconciled against the old list. After a forced sweep
  or a restart the strategy, not the runner, prices the exit: each of these
  emits one when it holds a position and nothing rests on the reducing side.
- Test: C: a seeded ladder survives a sweep; after a forced sweep, and after a
  start with a position, an exit rests.

**F3. An unknown outcome is read as "not placed".**

- Trigger: a slow or lost reply, an HTTP 5xx, or Binance -1006 or -1007.
- Cost: duplicate or unknown orders; after a flatten, a new position.
- Fix: these mean "outcome unknown", not `Rejected`. The adapter returns that at
  once, as waiting inside it would block the runner's loop. The runner resolves
  it outside the dispatch call: it queries by client id until `recvWindow` has
  passed (5 s, as is the WebSocket timeout) and adopts an order that rests or
  has already filled. Inside that window "unknown order", on a query or a
  cancel, may mean it has not landed yet. While an outcome is open the runner
  reconciles at once and places nothing that adds exposure; reduce-only closes
  still go out.
- Test: R with a listener that answers late, never, with a 503 and with -1007. C
  for the runner: events are still handled while an outcome is open, and a
  filled order is adopted.

**F4. A rejected or skipped exit is lost.**

- Trigger: a rejected exit (often a post-only cross), or a fill during a
  rate-limit cooldown. `simple-gap`, `ladder-reentry` and `micro-mean-reversion`
  post an exit on a fill; `rsi-mr`, `liq-fade` and `hydra` record it as sent
  when they emit it.
- Cost: a position with no exit.
- Fix (D3): apply F1's held-exit rule to rejected exits and to batches skipped
  for a cooldown. `simple-gap` and `ladder-reentry` set no flag: their exit is
  known by its side, the one that reduces the position.
- Test: C with a scripted reject and rate limit, and the movable clock: the exit
  is tried again at the bounded rate, and not once one rests.

**F5. The replace path ignores rate limits and adds exposure.**

- Trigger: a rate limit, or a replace of an order that has just filled.
- Cost: a longer ban, a larger position, or a resting order the bot forgot.
- Fix: `RateLimited` ends the work in `batch_requote`, `place_side_batches`,
  `batch_cancel` and the dispatch function, and is returned for every leg not
  yet accepted; accepted legs keep their `Ok` and id. Retry one by one only on
  `Rejected`. Bagger and take-profit orders obey the cooldown. An order found
  gone returns `UnknownQuote`, nothing is placed, and the mirror entry is
  dropped (D7).
- Test: R with scripted rate-limit and unknown-order replies, over REST and
  WebSocket; C for the runner.

**F6. The order mirror disagrees with the venue.**

- Trigger: an accepted order that a paper gate refuses, a refused or successful
  replace, a partial fill.
- Cost: duplicate orders, and a wrong exposure figure for the inventory cap.
- Fix: live mode skips every gate. Mirror only on `Ok`. Reconcile price and
  size, not ids only. A partial fill shrinks the entry by the order's cumulative
  filled size.
- Test: `FillSim` tests, and C with partial and duplicate fills. T unchanged for
  paper mode.

**F7. A cancel-all also cancels the take-profit.**

- Trigger: a sweep or a strategy `CancelAll` with `take_profit_pct` above zero.
- Cost: the mirror reads the missing order as a fill, and the bag gets no new
  take-profit.
- The bagger does the same: when Binance refuses its market close,
  `close_at_market` cancels every order on the closing side, the take-profit
  among them, and the mirror drops the ids it cancelled.
- The other way round too: `FillSim::drop_quotes_for` keeps a manager order, so
  after a cancel-all the mirror still shows the cancelled take-profit until the
  30 s sweep drops it.
- Fix: a cancel-all forgets the manager order without setting `tp_taken`. A fill
  is known from the fill stream, not from absence. `parse_user_trades` sets
  `is_full` on every fill, so judge a full fill by the cumulative filled size.
- Test: C: cancel-all, then reconcile, places the take-profit again.

**F8. Bagger and take-profit orders pile up, and a flatten keeps the grid.**

- Trigger: a second bagger trigger while its order rests; a failed or late
  take-profit cancel; a live full flatten.
- Cost: more of the bag is offered than meant, and the resting grid refills a
  bag just closed.
- Fix: one manager order of each kind, cancelled before it is replaced. Keep the
  id until the cancel is confirmed, and check for a fill. Commit state on fill,
  not on placement. A live full flatten cancels the grid, as paper mode does.
- Test: C.

**F9. Orders stay on the book after shutdown.**

- Trigger: every stop.
- Cost: orders that add exposure fill while no bot runs. `bagboy` leaves its
  buys resting and does not count fills made while it was off, so it can pass
  its hard cap.
- Fix (D8): cancel the orders that add exposure and keep reduce-only exits.
  Plain grid quotes carry no flag, so a stopped grid or `wave` position keeps no
  orders at all. The supervisor cancels after the bot has stopped, since it
  aborts a bot after 5 s; rampage the same. `bagboy` cancels its resting buys,
  and counts at start the fills made while it was off. Its existing state files
  hold no last balance, so the first start must not count the whole balance as
  fills. README.md says what stays.
- Test: C: a shutdown cancels only the adding orders, also for an aborted bot. A
  `bagboy` restart counts a fill made in between; a start from an old state file
  counts none.

**F10. Writes skip the mainnet gate, and two gate tests cannot fail.**

- Trigger: `--clear` or the BNB refill on `futures-mainnet` without
  `TIKR_BINANCE_ENABLE_MAINNET=1`.
- Cost: live orders are cancelled, or funds converted, without consent.
- Fix: every write function in `futs`, Binance `spot`, `WsOrderClient` and MEXC
  `spot` becomes `pub(crate)`; `BinanceClient` gets a gated convert; `--clear`
  cancels through the venue and refuses before it touches anything (D2). Update
  the gate sentence in AGENTS.md. Testnet `--clear`, the BNB refill and the
  rampage retire convert must still work.
- Test: gate tests call the real gate, through a test constructor like
  `MexcClient::new_with_mainnet_gate`, and fail with the check removed. R for
  cancel-all and convert with the gate open.

**F11. Bots start with no position cap.**

- Trigger: `order_balance_pct = "0"` (the root `config.toml`) on any asset, or
  automatic sizing on a USDC account; until the first account poll.
- Cost: orders go out with the cap off.
- Fix: a bot waits for the first account poll to arrive, not for a non-zero
  value. The cold-start read, `default_order_notional`, is then deleted.
- Test: no order is logged before a poll.

**F12. Errors carry secrets into the logs.**

- Trigger: a transport error on a signed request or a listen key keepalive.
  `bagboy` trades on MEXC live and logs such errors.
- Cost: a signature or a listen key in a log file.
- Fix: one `network_err` in Binance `http` keeps the source and calls
  `without_url`, used by `futs`, `spot` and `user_stream`; the same change in
  MEXC and Hyperliquid. The credential loaders get a typed error.
- Test: the error for an unreachable URL holds no `signature=` or `listenKey=`.

**F13. `--clear --check` deletes the session data.**

- Trigger: the two flags together.
- Cost: history is lost, and `bagboy`'s spent totals with it, so its hard cap
  starts again.
- Fix: exit for `--check` before the wipe.
- Test: the session directory survives.

## Slices, in build order

Each slice is one coder and one review. A move slice takes one source file. All
of them follow the gate.

### Configuration and backtest fixes

1. **Reject unknown keys.** `deny_unknown_fields` on every struct in
   `config.rs`, and on `ScoreMode` and `RampageStrategy` (check that it holds
   inside and beside `params`). Also reject a `[bot.<name>]` table that does not
   match the bot's `strategy`; `[bot.sg]` counts as `static-grid` and `[bot.lg]`
   as `layered-grid` until slice 55. Needs D1 first: of the tracked dashboard
   configs, only the three with a `[tide_auto]` table fail. Fix the `[[bots]]`
   and `[rampage.strategy.params]` examples in README.md in the same commit.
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
4. **Stale backtest docs.** BACKTEST.md and the `--no-autodetect-filters` doc
   comments.
5. **Delete dead code** (D5).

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
    - `dispatch`: the dispatch function, `record_side_failure` and its
      constants.
    - `publish`: `finalize`, `publish_live`, `live_metrics`.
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
37. The runner's dispatch function. C.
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
47. Rampage manager and `spawn_one_bot`. It has no tests. Pull out scoring and
    `should_defer_rotation` as pure functions with tests; R for a full cycle.
48. `tikr`'s `main` and account poller. R.
49. `spawn_bagboy`. R.
50. `spawn_supervisor` and `run_once`. R.
51. `tui` panels. Add `TestBackend` buffer snapshots first; unchanged after.

### Renames

One commit per row of the names tables, with configs, README.md, the `compare`
translator and the changelog in the same commit. Proof: every tracked config
builds the same `BotSpec` before and after (slice 25's table), and the old name
is rejected.

52. Time, unit and tick keys.
53. Lattice keys (`step_bps`, `inner_steps`, `levels`, `inner_bps`).
54. Money keys and `max_bag_pct` (D4).
55. Strategy values (D6), `[bot.static_grid]` and `[bot.layered_grid]`.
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
  `risk_capstone.rs` names `runner.rs`; AGENTS.md names `bagboy.rs`.
- **CI text.** It greps the warning phrases in README.md and LICENSE: README
  edits keep them.
- **rustfmt.** `rustfmt.toml` says edition 2021; standalone runs need
  `--edition 2024`. It does not format inside `tokio::select!`.

## Checks

Each slice runs the list in AGENTS.md "Before a push". CI alone proves the
Windows and macOS builds. Nothing in CI reaches a venue: the `#[ignore]` tests
and a testnet run are done by hand, and are wanted after F1 to F11 and after
slices 13, 14, 16 to 19, 21, 36 to 45 and 47 to 50.

## Order against other plans and branches

Plan [01](01-shared-ci-actions.md) changes repository settings only. There were
no open pull requests on 2026-12-23. The backlog's `ed25519-dalek` 3 move
touches `sign.rs`, which no slice moves; a polars update touches `replay.rs` and
can go before or after slice 7. F0 and F1 are in progress on `fix/live-orders`.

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

## Decisions for the owner

- **D1. The three `config/tide.*.mainnet.toml`.** They start no bot today.
  `--clear` still acts with them; the BNB refill does not, as it is off by
  default. Delete them (recommended), or rewrite them as `[rampage]` configs,
  which makes three idle mainnet configs trade.
- **D2. `--clear` on mainnet without the flag.** Settled for the fix, the owner
  may change it: refuse the whole run. Or let cancels through and refuse closes,
  as today.
- **D3. Lost exits in live mode.** Settled for the fix, the owner may change it:
  delete the dead recovery loop and keep exits with the held-exit rule (F1, F4).
  Or call `on_quote_rejected` live, which makes strategies place orders they do
  not place today; or only delete, and `simple-gap`, `ladder-reentry`,
  `micro-mean-reversion`, `rsi-mr`, `liq-fade` and `hydra` can still lose an
  exit.
- **D4. Money suffix.** Many `_usdt` keys are used on USDC accounts. Rename to
  `_quote` (recommended), or keep `_usdt` as "quote units" and rename only
  `min_bot_capital_usdc`.
- **D5. Things to delete.** `spread_scalp_old` (only a `compare` A/B uses it);
  the four `scripts/*.sh` (they call binaries that do not exist);
  `take_profit_usdt` with its legacy path. `config/spread-scalp.toml` sets it to
  `1.0`, so it loses its $1 take-profit unless converted to `take_profit_bps`.
  Recommended: delete all, and convert that config.
- **D6. Short strategy ids.** Drop them, one name per strategy (recommended), or
  keep them.
- **D7. A replace that finds the order gone.** Settled for the fix, the owner
  may change it: return `UnknownQuote`, place nothing and let the strategy
  decide. Or place a fresh order and return its `QuoteId` from `Venue::requote`;
  or place it and keep mapping the old id in the adapter.
- **D8. Resting orders on shutdown.** Settled for the fix, the owner may change
  it: cancel the orders that add exposure and keep reduce-only exits. Plain grid
  quotes carry no flag, so a stopped grid or `wave` position then keeps no
  orders at all. Or cancel all, as README.md promises today; or leave all, as
  rampage says it does on purpose, and correct README.md.
