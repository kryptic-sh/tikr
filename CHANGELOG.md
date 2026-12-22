# Changelog

All notable changes to this project will be documented in this file. Follows
[Keep a Changelog](https://keepachangelog.com/) and
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- Hyperliquid reconciliation now filters account fills by symbol, keeps
  individual fills partial until open-order reconciliation confirms completion,
  aborts requotes on ambiguous cancellation failures, and closes positions with
  reduce-only IOC orders.
- `Venue::market_close` now reports unsupported adapters instead of submitting a
  zero-priced quote.
- Bagboy persists cumulative base and quote acquisition totals under its session
  state directory, restores them across restarts, and disables placements when
  state cannot be read or written.
- The root `run` launcher now starts the supported `tikr` application from
  configuration files and stores logs in an atomically created owner-only
  directory.
- The `tikr` and `tikr-record` binaries now install the `aws-lc-rs` rustls
  crypto provider at startup instead of the deprecated `ring` provider. Hybrid
  post-quantum key exchange (X25519MLKEM768) is offered first; whether it is
  used depends on the exchange's servers. `tikr-paper`'s compare binary still
  uses `ring`, through reqwest's fallback.
- `tikr-record` now takes its output file name stamp (`YYYYMMDD_HHMMSS`, UTC)
  from `jiff` instead of `chrono`, which RUSTSEC-2026-0543 marks unmaintained.
  File names are unchanged. chrono remains in the build through `polars-arrow`,
  so the `deny.toml` ignore stays.

### Fixed

- Dependencies bumped for security advisories: `tokio` 1.54.1
  (RUSTSEC-2026-0386), `rustls` 0.23.46 (RUSTSEC-2026-0285, -0346, -0348,
  -0349), `rustls-webpki` 0.103.16 and `webpki-roots` 1.0.11 (RUSTSEC-2026-0381,
  -0382), `anyhow` 1.0.104 (RUSTSEC-2026-0190), `crossbeam-epoch` 0.9.21
  (RUSTSEC-2026-0204), `ruint` 1.21.1 (RUSTSEC-2026-0220), `zstd` 0.13.6
  (RUSTSEC-2026-0391), `zstd-safe` 7.4.2 (RUSTSEC-2026-0398, -0403), `url` 2.5.9
  (RUSTSEC-2026-0592) and `serde_json` 1.0.157 (RUSTSEC-2026-0649, -0650,
  -0659). RUSTSEC-2026-0387 (crypto-bigint 0.5, via alloy-signer) has no fixed
  release reachable through alloy yet and is ignored in `deny.toml` with the
  reason. RUSTSEC-2026-0620 (curve25519-dalek 4.1.3, via ed25519-dalek in
  tikr-binance) is ignored the same way: its AVX-512 backend is built only on
  nightly, and the fix needs ed25519-dalek 3 with curve25519-dalek 5.1.0 or
  later.
- MEXC order mutations now require `TIKR_MEXC_ENABLE_MAINNET=1`, and every REST
  endpoint preserves venue rate-limit cooldowns from HTTP 418/429 responses.
- Bybit order-book throttling now returns `VenueError::RateLimited` with
  `Retry-After` cooldowns and bounded non-success response context.
- Post-fill quote failures now record their failure timestamp so side lockouts
  expire after `SIDE_FAILS_RESET_AFTER`.
