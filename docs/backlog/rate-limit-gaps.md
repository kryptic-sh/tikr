# What a rate limit cooldown does not cover

2026-12-23

Read, not run on a venue.

- The cooldown holds orders and cancels, not reads: the start's and the
  reconciliation's `fills_since`, `position` and `open_orders` still go out, and
  a limit they meet starts none.
- It is one runner's: the account's other bots do not hear of it
  (`SharedBotState` is fed by `apps/tikr` only).
- Over the WebSocket the legs of a batch leave at once, so a limit stops none of
  them, and the `retryAfter` in a WebSocket error is not read.
- An amend that Binance answers by taking the order off the book counts as gone
  only when its answer says so in `status`; which status or error it gives is
  not documented.
- Hyperliquid's `replaced` map lives in memory and keeps the entry of a replaced
  order that ends by filling or in a `cancel_all`.
