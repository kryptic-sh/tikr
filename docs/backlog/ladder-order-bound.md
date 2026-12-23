# Bound the orders of `simple-gap` and `ladder-reentry`

2026-12-23

Both run without an order sweep, so only the position cap and the venue bound
their resting orders. A stray order is removed only by a restart, an owed cancel
or a lookup, or once a ladder finds it the farthest on its side; `simple-gap`
never cancels one. Read and unit tested; not run on a venue.

- (a) Keep that.
- (b) Add a sweep that cancels only the excess.
- (c) Limit their count.

A ladder also goes on after its exit fills, with a new pair of orders of
`notional` size, under the cap. The other choice is to stop a ladder once flat.

Recommendation: (c), and keep the ladder going. A limit bounds the book without
a second thing that cancels exits; going on after flat is what the strategy is
for.
