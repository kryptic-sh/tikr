# Only one of several lost exits is sent again

2026-12-23

The runner holds one resting exit (`held_exit.rs`, `dispatch.rs`). Read, not run
on a venue.

- Of a ladder of exits lost together only the one nearest the market is sent
  again, and the rest of the position has no exit. The exits of a batch behind a
  rate-limited order are lost the same way.
- Giving up on a lookup cancels all and sends one exit of the mirror again, with
  the same result. Where no order on that side is flagged reduce-only there (a
  strategy that does not set it, or an order a listing imported, as `OpenOrder`
  carries no flag), the first one is taken, which can be an entry.
- A `Cancel` by id does not withdraw a held exit, and a new order without the
  flag is still sent while one is held.
- One without the flag under the minimum notional is dropped when it could
  otherwise go out; in a cooldown or a withheld state `place` holds it first.

Closing it needs more than one slot, or one that is sized to what nothing covers
(see [the exit choices](resting-exit-choices.md)).
