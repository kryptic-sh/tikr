# `run_spot` and `run_live` panic at their first `wss://` connect

2026-12-15

rustls is built with both the `aws_lc_rs` and `ring` providers (the first from
tikr's own manifests, the second from reqwest's `rustls-tls`), and with both on,
`ClientConfig::builder()` panics unless a process default is installed. `tikr`
and `tikr-record` install aws-lc-rs first in `main`;
`tikr-binance/examples/run_spot.rs` and `tikr-hyperliquid/examples/run_live.rs`
install nothing. `run_spot` always panics; `run_live` only in a workspace or
`--all-targets` build. Found by review, not run.

Fix: call `rustls::crypto::aws_lc_rs::default_provider().install_default()` at
the top of each example's `main`. Then the unused `rustls` dev-dependencies of
`tikr-binance` and `tikr-bybit` can go: no code names the crate there, and they
only set provider features, so removing them changes which providers those test
builds compile in.
