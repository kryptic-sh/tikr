# The bagger's order: what is not covered

2026-12-24

`bagger_order.rs`. Read and unit tested; not run on a venue. What a restart
forgets is in [the persistence question](persist-runner-orders.md).

- A trim counts as made once its size has filled or the position lost it, so a
  grid sale meanwhile counts too. A lagging position read lets the next order
  offer that fill's size again; reduce-only bounds it.
- A taker order does not wait for the cancel of the maker order it replaces, or
  for one without an answer: both may fill for a moment.
- While the venue refuses a full flatten, the grid is cancelled and placed again
  with each try, at most one per `BAGGER_FLATTEN_COOLDOWN_NS`. A maker order
  moves to the touch, and its trigger is seen gone, as seldom.
- A strategy that places its orders once has none after a full flatten.
- A trim gives way to a waiting resting exit, a full flatten to none. Once the
  exit rests, a trim may go beside it: two reduce-only orders above the
  position.
- An average take-profit the market has passed rests at its touch, so it can
  fill far from `avg ± avg_tp_bps`, on the profit side. No later trigger is
  looked at while it is due. The runner does not know the tick, so it can be
  replaced at the same wire price once per cooldown.
- A refused order makes only its own trigger wait, up to `RETRY_MAX`, and the
  wait is forgotten when another trigger's order fails.
- A taker flatten that comes due while the venue is already limiting waits.
