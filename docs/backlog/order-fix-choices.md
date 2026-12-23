# Confirm the choices the order fixes made

2026-12-23

The fixes of the order code each had to pick one behaviour before the owner was
asked. All are built; each stays unless the owner changes it.

- **`--clear` on mainnet without the flag** refuses the whole run. Other choice:
  let cancels through and refuse closes.
- **A lost exit** is held and sent again by the runner, which never calls
  `on_quote_rejected` live (`held_exit.rs`). Other choice: call it, which makes
  strategies place orders they do not place today.
- **A replace that finds its order gone** places nothing, returns `UnknownQuote`
  and lets the strategy decide. Other choices: place a fresh order and return
  its `QuoteId` from `Venue::requote`, or place it and keep mapping the old id
  in the adapter.
- **A stop** cancels the orders that add exposure and keeps reduce-only exits.
  Grid quotes carry no flag, so a stopped grid or `wave` position keeps no
  order. Other choices: cancel all, or leave all.

Recommendation: keep all four. Each does less on the account when in doubt: no
half-applied `--clear`, no order the strategy did not ask for, and no resting
order that can grow a position with no bot running.
