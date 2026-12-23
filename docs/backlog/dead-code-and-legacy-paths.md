# Delete what nothing runs

2026-12-23

- `spread_scalp_old`: used only by a `compare` A/B.
- The four `scripts/*.sh`: they call `backtest` and `backtest_rsi_mr`, which do
  not exist.
- `take_profit_usdt` and its legacy path. `config/spread-scalp.toml` sets it to
  `1.0`, so it loses that take-profit unless converted to `take_profit_bps`.
- `futs::get_position_amount`, `futs::list_perp_wave_info` and
  `ExecutionReport`: no caller (`git grep -nw`).
- The `rustls` dev-dependency of `tikr-bybit`: no code names the crate there. It
  only sets provider features, so removing it changes which providers the test
  builds compile in.

Options: delete all of them, or name the ones to keep. This is the dead-code
slice of the [refactor](../plan/02-refactor.md).

Recommendation: delete all, and convert that config. Each is read and compiled
or linted for nothing, and `git log` keeps it.
