# 01 — CI on the shared actions

tikr's checks move onto the shared actions of kryptic-sh/actions, pinned by
commit SHA with a `# vX.Y.Z` comment, which Dependabot's `github-actions`
ecosystem bumps along with the comment.

## Scope

- `rust-setup` replaces the hand-rolled toolchain and cache steps, with no
  `toolchain` input so `rust-toolchain.toml` is honoured.
- `cargo-deny` and `machete` replace their third-party steps, in `ci.yml` and
  the `cargo-deny` run of `cron.yml`.
- `ci-verdict` gives a `CI result` job over every check job.
- The `warning` and `launcher-shellcheck` jobs and every other check stay as
  they were.

## Not in scope

tikr has never released and publishes nothing, so there is no preflight,
release, publish, rehearsal or tag-status job and no `release` environment.

## Done when

The first `ci.yml` and `cron.yml` runs on the default branch are green and
`CI result` is the required check. `cargo-deny` is red on the default branch
before this phase, on RUSTSEC-2026-0543 (chrono unmaintained); that needs the
chrono decision in `docs/backlog.md` first, or an ignore with a reason. Then
close this phase: delete this file and mark its index line done.
