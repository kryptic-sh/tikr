# Backlog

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

## CI

- **Turn `build-warnings: deny` back on in the check jobs.** (2026-12-14.) The
  `rust-setup` steps in `.github/workflows/ci.yml` pass `build-warnings: ''`
  because its default `deny` made two cargo-level warnings fatal on the branch
  CI run:
  - `tikr-hyperliquid` is reported unused in `crates/tikr-paper/Cargo.toml`. It
    is used by `crates/tikr-paper/tests/smoke.rs`, not by `src/`, so the fix is
    to move it to `[dev-dependencies]`, not to remove it.
  - A future-incompatibility notice for `proc-macro-error2` 2.0.1. The update
    removed that crate: `Cargo.lock` has no `proc-macro-error2` now, and
    `alloy-sol-macro` uses `proc-macro-error3` 3.0.1. Whether
    `proc-macro-error3` or anything else raises a notice is unknown; only a CI
    run with the opt-out removed can tell.

  Drop the opt-out once the first is done and a run with `deny` on is clean. Not
  verified: whether anything else would trip `deny`, since no run has had it on
  past those two.

- **The migrated checks are unverified, and `cargo-deny` should now pass.**
  (2026-12-14.) The workflows moved onto `kryptic-sh/actions` without a local
  run. `cargo-deny` failed on the default branch, in `ci.yml` and `cron.yml`
  alike, on RUSTSEC-2026-0543 (chrono unmaintained), now ignored in `deny.toml`
  (see the chrono entry under Dependencies). The same branch run (49243179688)
  also reported vulnerabilities that no ignore covers. The `url`
  (RUSTSEC-2026-0592) and `serde_json` (RUSTSEC-2026-0649, -0650, -0659) ones
  were fixed by a lockfile update (`url` 2.5.9, `serde_json` 1.0.157), and
  RUSTSEC-2026-0620 is now ignored in `deny.toml` (see the `ed25519-dalek` entry
  under Dependencies). Once `cargo-deny` is green, read the first run of both
  workflows: the `CI result` job, the pinned `cargo-machete` and `cargo-deny`
  binaries (the old steps used `bnjbvr/cargo-machete@main` and the cargo-deny
  action), and `rust-setup` reading `rust-toolchain.toml`. Then make `CI result`
  the required check on `main`.
- **Release jobs are deliberately not migrated.** tikr has never released and
  publishes nothing, so `ci.yml` has no preflight, release, publish or rehearsal
  job. Add them only when a first release is planned.

- **Add a cargo-audit job to CI.** (2026-11-28.) The owner wants every
  kryptic-sh repo we own to run both cargo-deny and cargo-audit in CI. This one
  runs cargo-deny (`.github/workflows/ci.yml` and `cron.yml`) but has no
  cargo-audit job. lyr's `.github/workflows/ci.yml` is the model: an `audit` job
  on `ubuntu-latest` using `kryptic-sh/actions/cargo-audit` (v0.6.2), which runs
  plain `cargo audit` and fails only on vulnerabilities (unmaintained and yanked
  crates are warnings). **Do not add it as is:** a bare `cargo audit` would fail
  here on RUSTSEC-2025-0003, RUSTSEC-2026-0387 and RUSTSEC-2026-0620, which only
  `deny.toml` ignores. Whoever adds the job mirrors that ignore list first (an
  `audit.toml`, with the same reasons).

## Dependencies

- **Decide whether Dependabot opens cargo bump PRs.** (2026-12-14.) **Needs the
  owner's call; `.github/dependabot.yml` leaves the cargo ecosystem out until
  then.** It has only the `github-actions` ecosystem, so workflow action pins
  get bump PRs and the lockfile does not: dependency updates happen only by
  hand. lyr's `dependabot.yml` has a weekly `cargo` entry with patch and minor
  groups. The trade-off is a steady stream of PRs against a trading bot's
  dependencies, each needing review, versus advisories and new releases waiting
  until someone runs an update.

- **Migrate from chrono to jiff.** (2026-12-14.) RUSTSEC-2026-0543 marks every
  chrono version unmaintained, with no patched release; its maintainer
  soft-deprecated chrono in chronotope/chrono#1768 and recommends jiff. The
  owner decided to migrate, and `deny.toml` ignores the advisory with a reason
  until then (kryptic-sh/lyr is moving the same way).
  - **Where chrono is used:** one file, `crates/tikr-record/src/main.rs` (the
    only `chrono::` use under any crate's `src`), which stamps the output file
    name with `Utc::now().format("%Y%m%d_%H%M%S")`. The dependency is declared
    in `crates/tikr-record/Cargo.toml` (`default-features = false`, feature
    `clock`). `jiff::Timestamp::now().strftime(..)` is the likely replacement;
    check that the format output matches.
  - **Not enough alone:** `cargo tree -i chrono --locked -e normal` shows chrono
    0.4.44 also reached through `polars-arrow` 0.43.1, so the built graph keeps
    it, and the `deny.toml` ignore stays, until polars drops chrono.
    `Cargo.lock` also lists chrono under `polars-core`, `polars-ops`,
    `polars-plan`, `polars-time` and `serde_with`, but those are optional edges
    nothing enables. In the built graph (all targets, all features) only
    `polars-arrow` 0.43.1, where chrono is required, and `tikr-record` depend on
    it: `polars-time` is not built at all, and `serde_with` is built through
    `alloy-eips` with its chrono feature off. cargo-deny checks the built graph,
    so for the ignore only `polars-arrow` matters.
  - **Done when:** `tikr-record` uses jiff, no `chrono::` remains in `src`, and
    the chrono dependency is removed from `crates/tikr-record/Cargo.toml`; the
    ignore is dropped only once polars no longer depends on chrono.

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
