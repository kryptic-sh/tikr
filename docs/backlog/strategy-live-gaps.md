# Two strategy defects that show only live

2026-12-23

Found by reading.

- **Dust stops some strategies.** With a position under `minQty`, `mantis` and
  `hydra` stand still by their own logic, and so do `static-grid` and
  `spread-scalp` while TP/SL is breached. The runner drops the close and lets
  entries through, but these emit none.
- **`reject_cooldown_ms` of `spread-scalp` does nothing live.** The cooldown is
  set in `on_quote_rejected`, which only paper and backtest runs call, and
  tracked mainnet configs set the key.
