# Add cargo-audit to CI

2026-11-28

The owner wants every kryptic-sh repository to run cargo-deny and cargo-audit.
This one runs cargo-deny only (the `linux` job of `ci.yml`, and `cron.yml`).
Turning it on is `audit: 'true'` on that job's `rust-checks` step, which fails
only on vulnerabilities. cargo-audit does not read `deny.toml`, so
RUSTSEC-2025-0003, RUSTSEC-2026-0387 and RUSTSEC-2026-0620 need the same
ignores, with their reasons, in `.cargo/audit.toml` first. Not run, so whether
it reports others is unknown.
