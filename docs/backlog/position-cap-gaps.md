# Where the position cap does not hold

2026-12-24

Found by reading.

- Rampage's first discovery can run before the first account poll, and
  `active_bots_tx` starts at `top_n`, so with `auto_scale` it can start more
  bots than the wallet allows.
- `apply_bot_inventory_cap` passes every `Requote`, and no resting order is
  cancelled when the cap shrinks. An unread or empty account holds requotes
  back, but an adding order that already rests stays.
- A bot with a position that starts before the account is read adds nothing
  until then. An order it sends only once, as a ladder seed, is not sent later,
  and its wallet-relative orders are the venue's minimum until the first
  notional update.
- The same while running: an order withheld by a zero cap is not sent later.
  `layered-grid` counts a refill as placed when it emits it, so it loses that
  one.
- A poll that fails leaves the last cap in force, however old.
