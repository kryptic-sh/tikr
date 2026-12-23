# Samples and docs out of step with the code

2026-12-23

- `.env.example` lacks `TIKR_MEXC_ENABLE_MAINNET`, `MEXC_API_KEY`,
  `MEXC_API_SECRET` and the HMAC `API_SECRET` form of the Binance variables, and
  lists `TIKR_DODO_*`, `TIKR_BSC_*` and `TIKR_CHAINLINK_FEED`, which no code
  reads.
- `config.toml`'s comments say `bnb_min_balance_usdc` and
  `bnb_target_balance_usdc`; the keys in `AccountConfig` end in `_usdt`.
- README.md ("Stopping the bots") and comments in `main.rs` say `q` stops the
  dashboard; the key is `:q` and Enter (`handle_key` in `tui.rs`).
