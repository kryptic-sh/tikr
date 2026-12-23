# Backlog

## Write a refactor plan: file sizes, seams and names (asked by the owner, 2026-12-23)

`AGENTS.md` now carries the org-wide rules on file size, seams, splitting and
naming. Write the plan that brings this repo in line with them, as
`docs/plan/NN-file-splits.md`, listed in `docs/plan/00-index.md`. No split
starts before the plan is reviewed.

Past the limits (over 1,500 production or 3,000 test lines), measured at
`7354213` with inline `#[cfg(test)]` modules counted as tests:

| File                                   | Production | Tests |
| -------------------------------------- | ---------- | ----- |
| `crates/tikr-paper/src/bin/compare.rs` | 4,830      | 0     |
| `crates/tikr-paper/src/runner.rs`      | 3,925      | 1,454 |
| `apps/tikr/src/tui.rs`                 | 2,502      | 31    |
| `crates/tikr-binance/src/futs.rs`      | 2,107      | 206   |
| `apps/tikr/src/config.rs`              | 1,955      | 277   |
| `crates/tikr-backtest/src/fill_sim.rs` | 1,834      | 829   |
| `crates/tikr-binance/src/lib.rs`       | 1,738      | 140   |

Between 1,000 and 1,500 production lines, to check for a second responsibility:
`crates/tikr-strategy/src/wave.rs` (1,166),
`crates/tikr-binance/src/user_stream.rs` (1,146), `apps/tikr/src/main.rs`
(1,143), `crates/tikr-backtest/src/replay.rs` (1,138),
`apps/tikr/src/rampage.rs` (1,123),
`crates/tikr-strategy/src/spread_scalp/mod.rs` (1,075),
`crates/tikr-strategy/src/static_grid.rs` (1,038), `apps/tikr/src/state.rs`
(1,011) and `crates/tikr-hyperliquid/src/exchange.rs` (1,008).

The plan needs:

- **Seams.** Read each file whole and list its responsibilities; name each new
  module for what it owns. The line counts say where to look, not where to cut.
- **Long functions** that need cutting at their steps, whatever their file's
  size (not measured yet).
- **Names** that break the naming rules, listed from a read of the config keys,
  environment variables, CLI flags, constants, tests and modules (not checked
  yet). Existing names that break the rules are renamed too, each in a commit of
  its own.
- **Order:** one slice per file, set against the other open plans and branches
  that touch the same files.

## Scope PR CI runs to the jobs a change needs (asked by the owner, 2026-11-28)

A pull request runs every CI job, whatever files it touches. Run only the jobs
whose inputs changed, judged from the PR's changed files. Not started.

- **What exists:** pull requests run `ci.yml` in full; no workflow filters by
  path.
- **How, without a new dependency:** a first job lists the PR's changed files
  against its base (`git diff --name-only`) and maps them to the jobs that need
  them, and the other jobs read its outputs in their `if:`. Changes to
  `.github/`, the lockfile or the toolchain pin select everything; in a Cargo
  workspace a changed crate selects its reverse dependencies too. A path-filter
  action such as `dorny/paths-filter` would be a new dependency, which is the
  owner's call.
- **Keep:** pushes to the default branch, tags and scheduled runs still run
  everything. A skipped job says why in the run summary rather than passing
  silently, and since a job skipped by `if:` reports as skipped, required checks
  and any release job's `needs` must tolerate it; one summary job to require is
  the usual answer.

## Live-order safety

- **Some Binance writes skip the mainnet gate.** (2026-12-23.)
  `check_mainnet_gate` is a method of `BinanceClient`, and the free functions in
  `tikr_binance::futs` do not call it. With `env = "futures-mainnet"`, keys and
  no `TIKR_BINANCE_ENABLE_MAINNET=1`, two callers in `apps/tikr` still write.
  Found by reading the code, not run.
  - `--clear` needs nothing more. The cancel pass of
    `flatten_all_open_positions` cancels all open futures orders, while the
    closes that follow are refused, so positions stay open without their resting
    orders.
  - The BNB auto-refill (`bnb_refill::spawn_bnb_monitor`) also needs
    `bnb_refill_enabled = true` (off by default, on in the root `config.toml`),
    BNB-pays-fees on, and a BNB value below `bnb_min_balance_usdt`. Each convert
    is capped at `bnb_target_balance_usdt`.
  - Rampage's retire profit-to-BNB convert is ungated too, but cannot run with
    the gate closed: the gated flatten before it fails and the loop hits
    `continue`.
- **Two gate tests cannot fail when the gate breaks.** (2026-12-23.)
  `mainnet_gate_refuses_without_flag` in `tikr-binance` and
  `mainnet_writes_refused_without_env_flag` in
  `crates/tikr-hyperliquid/src/exchange.rs` rebuild the condition locally.
  `mainnet_gate_refuses_when_disabled` in `tikr-mexc` calls the real gate.

## Small defects

- **`--clear --check` deletes the session data.** (2026-12-23.) `main` in
  `apps/tikr` removes the session directory before it reaches the `--check`
  exit.
- **README.md shows `[[bots]]`.** (2026-12-23.) The code reads `[[bot]]`
  (`DashboardConfig`).
- **`.env.example` is out of step with the code.** (2026-12-23.) It lacks
  `TIKR_MEXC_ENABLE_MAINNET`, `MEXC_API_KEY`, `MEXC_API_SECRET` and the HMAC
  `API_SECRET` form of the Binance variables, and lists `TIKR_DODO_*`,
  `TIKR_BSC_*` and `TIKR_CHAINLINK_FEED`, which no code reads.
- **`config.toml` comments name stale keys.** (2026-12-23.) They say
  `bnb_min_balance_usdc` and `bnb_target_balance_usdc`; the keys in
  `AccountConfig` end in `_usdt`.

## CI

- **Let CI deny cargo's own warnings again.** (2026-12-14.)
  `.github/workflows/ci.yml` sets `CARGO_BUILD_WARNINGS: warn` because
  `rust-checks` sets `deny`, and the same default in `rust-setup` made two
  cargo-level warnings fatal on a branch CI run:
  - `tikr-hyperliquid` is reported unused in `crates/tikr-paper/Cargo.toml`. It
    is used by `crates/tikr-paper/tests/smoke.rs`, not by `src/`, so the fix is
    to move it to `[dev-dependencies]`, not to remove it.
  - A future-incompatibility notice for `proc-macro-error2` 2.0.1. The update
    removed that crate: `Cargo.lock` has no `proc-macro-error2` now, and
    `alloy-sol-macro` uses `proc-macro-error3` 3.0.1. Whether
    `proc-macro-error3` or anything else raises a notice is unknown; only a CI
    run with the opt-out removed can tell.

  Drop the variable once the first is done and a run without it is clean. Not
  verified: whether anything else would trip `deny`, since no run has had it on
  past those two.

- **Make `CI result` the required check on `main`.** (2026-12-14.) The `main`
  ruleset only blocks deletion and non-fast-forward pushes (read with `gh api`,
  2026-12-22), and there is no classic branch protection. Then close phase 01:
  delete `docs/plan/01-shared-ci-actions.md` and mark its line in
  `docs/plan/00-index.md` done.
- **Release jobs are deliberately not migrated.** tikr has never released and
  publishes nothing, so `ci.yml` has no preflight, release, publish or rehearsal
  job. Add them only when a first release is planned.

- **Add cargo-audit to CI.** (2026-11-28.) The owner wants every kryptic-sh repo
  we own to run both cargo-deny and cargo-audit in CI. This one runs cargo-deny
  (the `linux` job of `.github/workflows/ci.yml`, and `cron.yml`) but not
  cargo-audit. Turning it on is `audit: 'true'` on that job's `rust-checks`
  step, which runs plain `cargo audit` and fails only on vulnerabilities
  (unmaintained and yanked crates are warnings). cargo-audit does not read
  `deny.toml`, so RUSTSEC-2025-0003, RUSTSEC-2026-0387 and RUSTSEC-2026-0620
  need the same ignores, with their reasons, in a `.cargo/audit.toml` first, or
  the job goes red. Not run yet, so whether it reports others is unknown.

## Dependencies

- **Decide whether Dependabot opens cargo bump PRs.** (2026-12-14.) **Needs the
  owner's call; `.github/dependabot.yml` leaves the cargo ecosystem out until
  then.** It has only the `github-actions` ecosystem, so workflow action pins
  get bump PRs and the lockfile does not: dependency updates happen only by
  hand. lyr's `dependabot.yml` has a weekly `cargo` entry with patch and minor
  groups. The trade-off is a steady stream of PRs against a trading bot's
  dependencies, each needing review, versus advisories and new releases waiting
  until someone runs an update.

- **A newer polars might drop the remaining chrono dependency.** (2026-12-22.)
  RUSTSEC-2026-0543 marks chrono unmaintained and `deny.toml` ignores it. tikr's
  own crates no longer use it; `cargo tree --offline -i chrono` shows the only
  path is `polars-arrow` 0.43.1 under `polars` 0.43.1 (`tikr-backtest` and
  `tikr-record`). Not checked: whether a newer polars still depends on chrono.
  - **Done when:** no chrono in the built graph and the ignore is removed.

- **Move tikr-binance to ed25519-dalek 3.** (2026-12-14.) `deny.toml` ignores
  RUSTSEC-2026-0620: `curve25519-dalek` 4.1.3 has a wrong scalar multiplication
  in its AVX-512 backend, patched only in 5.1.0 or later. The only path is
  `curve25519-dalek` 4.1.3 ← `ed25519-dalek` 2.2.0 ← `tikr-binance` (checked
  with `cargo tree --locked -i curve25519-dalek`). 4.1.3 compiles that backend
  only on a nightly rustc (its `build.rs` sets `--cfg nightly`); tikr's own and
  CI builds use stable (`rust-toolchain.toml`), so they never include it; only a
  nightly rustc, or stable with both `RUSTC_BOOTSTRAP=1` and `--cfg nightly`,
  compiles it in (`--cfg nightly` alone fails to build on stable). The owner
  decided to ignore it now and upgrade later.
  - **Why:** the fix is in tikr's own hands, unlike the other ignores, which
    wait on upstream: move to `ed25519-dalek` 3 with `curve25519-dalek` resolved
    to 5.1.0 or later. `ed25519-dalek` 3.0.0 requires `^5.0.0`, and 5.0.0 is
    still affected (patched in 5.1.0), so the lockfile must resolve 5.1.0+.
  - **Unblocks:** dropping the RUSTSEC-2026-0620 ignore from `deny.toml`.
  - **Not checked:** the `ed25519-dalek` 3 API changes against `tikr-binance`'s
    signing code.
  - **Done when:** no `curve25519-dalek` below 5.1.0 in `Cargo.lock`, and the
    ignore is removed from `deny.toml`.

- **`deny.toml` ignores RUSTSEC-2026-0387 for now.** `crypto-bigint` 0.5 could
  branch on secret values in subtraction, division and Montgomery
  multiplication, and only 0.7.6+ is fixed. tikr reaches it through
  `alloy-signer-local` (the Hyperliquid signer in `tikr-hyperliquid`) →
  `alloy-signer` → `k256` 0.13 → `elliptic-curve` 0.13, and the latest
  `alloy-signer`, 2.8.0 (checked 2026-12-14), still requires `k256` ^0.13. Not
  analysed: which of the affected operations k256 0.13 signing actually reaches.
  Once an alloy release moves to `k256` 0.14, bump alloy and drop the ignore.

- **The lockfile update made two changes worth knowing.** (2026-12-14.)
  - `generic-array` went from 0.14.9 to 0.14.7: a downgrade, because
    `crypto-common` 0.1.7 pins `=0.14.7`.
  - `zstd-sys` 2.2.0 bundles libzstd 1.6.0 (it was 1.5.7) under
    `polars-parquet`. It is expected to be compatible, since the zstd frame
    format is stable, but that was not verified; replay a recording or a
    backtest to sanity-check it.
- **`run_spot` and `run_live` panic at their first `wss://` connect.**
  (2026-12-15.) rustls is built with both the `aws_lc_rs` and `ring` providers
  (the first from tikr's own manifests, the second from reqwest's `rustls-tls`),
  and with both on, `ClientConfig::builder()` panics unless a process default is
  installed. The `tikr` and `tikr-record` binaries install aws-lc-rs first thing
  in `main`. The examples `tikr-binance/examples/run_spot.rs` and
  `tikr-hyperliquid/examples/run_live.rs` install nothing, and tokio-tungstenite
  builds its TLS config that way on each connect. `run_spot` always panics;
  `run_live` only in a workspace or `--all-targets` build. This predates the
  aws-lc-rs switch: the old dev-dependency already turned `aws_lc_rs` on. Fix:
  call `rustls::crypto::aws_lc_rs::default_provider().install_default()` at the
  top of each example's `main`. Found by review, not run.
- **Unused `rustls` dev-dependencies in tikr-binance and tikr-bybit.**
  (2026-12-15.) Neither crate's code names `rustls`; the dev-dependency only
  sets provider features. Removing it changes which providers those crates' test
  builds compile in, so check the examples above first.
