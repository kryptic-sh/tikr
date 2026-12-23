# Let CI deny cargo's own warnings again

2026-12-14

`ci.yml` sets `CARGO_BUILD_WARNINGS: warn` because `rust-checks` sets `deny`,
which made two cargo-level warnings fatal:

- `tikr-hyperliquid` is reported unused in `crates/tikr-paper/Cargo.toml`. Only
  `crates/tikr-paper/tests/smoke.rs` uses it, so it belongs in
  `[dev-dependencies]`.
- A future-incompatibility notice for `proc-macro-error2`, which `Cargo.lock` no
  longer has. Whether `proc-macro-error3` or anything else raises one is
  unknown.

Move the dependency, drop the variable, and see a CI run stay clean. No run has
had `deny` on past those two warnings.
