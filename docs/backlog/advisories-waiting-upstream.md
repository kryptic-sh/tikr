# Drop the advisory ignores that wait on upstream

2026-12-14

`deny.toml` gives the reason for each.

- **RUSTSEC-2026-0387** comes in through `alloy-signer` (the Hyperliquid
  signer): its latest release, 2.8.0 as checked on 2026-12-14, still requires
  `k256` 0.13. Once an alloy release moves to `k256` 0.14, bump alloy and drop
  the ignore.
- **RUSTSEC-2026-0543** (chrono unmaintained): the only path is `polars-arrow`
  under `polars` 0.43 (`tikr-backtest`, `tikr-record`). Not checked: whether a
  newer polars still depends on chrono. Done when the built graph has no chrono
  and the ignore is gone.
