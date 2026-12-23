# Sanity-check replays on the newer libzstd

2026-12-14

A lockfile update moved `zstd-sys` to 2.2.0, which bundles libzstd 1.6.0 under
`polars-parquet` (it was 1.5.7). The zstd frame format is stable, so no change
is expected, but that was not verified: replay an older recording or run a
backtest on one and compare.
