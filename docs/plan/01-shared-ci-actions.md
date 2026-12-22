# 01 — CI on the shared actions

tikr's checks move onto the shared actions of kryptic-sh/actions, pinned by
commit SHA with a `# vX.Y.Z` comment, which Dependabot's `github-actions`
ecosystem bumps along with the comment.

## Scope

- `ci.yml` runs one check job per OS on `rust-checks`, with no `toolchain` input
  so `rust-toolchain.toml` is honoured. The `linux` job also runs rustfmt,
  `cargo deny`, `cargo machete` and the `run` launcher's syntax check.
- The `cargo-deny` run of `cron.yml` uses `rust-setup` and `cargo-deny`.
- `ci-verdict` gives a `CI result` job over every check job.
- The `warning` job stays a job of its own, gating the check jobs.

## Not in scope

tikr has never released and publishes nothing, so there is no preflight,
release, publish, rehearsal or tag-status job and no `release` environment.

## Done when

`CI result` is the required check on `main`. Then close this phase: delete this
file and mark its index line done.
