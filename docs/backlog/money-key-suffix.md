# Rename the `_usdt` config keys

2026-12-23

Many `_usdt` keys are used on USDC accounts, and one key is
`min_bot_capital_usdc`. The [refactor](../plan/02-refactor.md)'s money-key slice
needs the answer, as do the names `max_min_order_usdt` and `min_volume_usdt` in
its table.

- (a) Rename them to `_quote`.
- (b) Keep `_usdt` as meaning "quote units" and rename only
  `min_bot_capital_usdc`.

Recommendation: (a). The name then holds on either account; the project is
before 1.0, so no alias is needed.
