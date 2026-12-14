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
  - A future-incompatibility notice for `proc-macro-error2` 2.0.1, the crate
    behind RUSTSEC-2026-0173. It comes in through alloy (`alloy-sol-macro` and
    `alloy-sol-macro-expander`, via `alloy-sol-types`), not polars. Gone once an
    alloy release drops it.

  Drop the opt-out once both are done. Not verified: whether anything else would
  trip `deny`, since no run has had it on past those two.

- **`deny.toml` blames the wrong dependency for RUSTSEC-2026-0173.**
  (2026-12-14.) Its comment and reason say the crate comes in through "polars
  (-> polars-error)"; it is alloy (see the entry above). A follow-up:
  `deny.toml` is outside the CI migration.

- **The migrated checks are unverified, and `cargo-deny` is red.** (2026-12-14.)
  The workflows moved onto `kryptic-sh/actions` without a local run.
  `cargo-deny` failed on the default branch, in `ci.yml` and `cron.yml` alike,
  on RUSTSEC-2026-0543 (chrono unmaintained), now ignored in `deny.toml` (see
  the chrono entry under Dependencies). The same branch run (49243179688) also
  reported vulnerabilities that no ignore covers: RUSTSEC-2026-0592 (`url`,
  fixed in 2.5.9), RUSTSEC-2026-0620, and RUSTSEC-2026-0649, -0650 and -0659
  (`serde_json`, fixed in 1.0.157 and 1.0.156). The `url` and `serde_json` ones
  are lockfile bumps. RUSTSEC-2026-0620 is `curve25519-dalek` 4.1.3 (an AVX-512
  scalar multiplication bug), reached through `ed25519-dalek` 2.2.0, which
  `tikr-binance` uses directly; it is patched only in 5.1.0 or later, so fixing
  it is a major-version change of `tikr-binance`'s `ed25519-dalek`, which needs
  the owner's decision. It only affects the AVX-512 backend, which is built only
  on nightly; `rust-toolchain.toml` pins `channel = "stable"`, so tikr never
  builds the affected backend, which is why the decision is not urgent.
  `CI result` stays red until all of these are resolved. Once `cargo-deny` is
  green, read the first run of both workflows: the `CI result` job, the pinned
  `cargo-machete` and `cargo-deny` binaries (the old steps used
  `bnjbvr/cargo-machete@main` and the cargo-deny action), and `rust-setup`
  reading `rust-toolchain.toml`. Then make `CI result` the required check on
  `main`.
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
  here on RUSTSEC-2025-0003, RUSTSEC-2026-0387, RUSTSEC-2026-0391,
  RUSTSEC-2026-0398 and RUSTSEC-2026-0403, which only `deny.toml` ignores.
  Whoever adds the job mirrors that ignore list first (an `audit.toml`, with the
  same reasons).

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

- **`deny.toml` ignores RUSTSEC-2026-0387 for now.** `crypto-bigint` 0.5 could
  branch on secret values in subtraction, division and Montgomery
  multiplication, and only 0.7.6+ is fixed. tikr reaches it through
  `alloy-signer-local` (the Hyperliquid signer in `tikr-hyperliquid`) →
  `alloy-signer` → `k256` 0.13 → `elliptic-curve` 0.13, and the latest
  `alloy-signer`, 2.5.0 (checked 2026-10-28), still requires `k256` ^0.13. Not
  analysed: which of the affected operations k256 0.13 signing actually reaches.
  Once an alloy release moves to `k256` 0.14, bump alloy and drop the ignore.

- **`deny.toml` ignores RUSTSEC-2026-0391, -0398 and -0403 (zstd) for now.**
  They are fixed only in `zstd` 0.14.3 and `zstd-safe` 8.2.0, and
  `polars-parquet` requires `zstd` ^0.13 in both the resolved 0.43.1 and the
  latest 0.55.2 (checked 2026-10-28). Read from `polars-parquet` 0.43.1's
  source, none is reachable: it depends on `zstd` with default features off, so
  the `legacy` (0403) and `seekable` (0398) features are not compiled, and it
  calls only `zstd::bulk::compress_to_buffer` and `zstd::Decoder::new`, never a
  `with_context` constructor (0391). Re-check that reading on any polars bump,
  and drop the ignores once polars moves to `zstd` 0.14.3+.
