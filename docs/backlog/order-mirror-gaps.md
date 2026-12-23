# The order mirror can count an order too big or too small

2026-12-23

Until the next reconciliation the mirror (`fill_sim/mirror.rs`) is wrong in
these cases. Read and unit tested; not run on a venue.

- Too big: a reduce-only order the runner cut to the position; an order only a
  listing told of that then fills in part; one a partial fill reached after a
  listing disagreed with the fills; one gone within `LISTING_LAG` of its
  acceptance before any listing had it, for which no exit is offered meanwhile.
- A used-up order is judged with the size sent cut to the decimals the venue
  writes a fill with: trailing zeros past the lot step keep a rounded order in,
  and stripped ones, like a size the venue enlarged, can drop a partly filled
  order the listing also lacks, counted too small.
- `simple-gap`, `ladder-reentry`, `layered-grid` and `micro-mean-reversion` do
  not round sizes, so the first listing disagrees with the size sent and later
  partial fills show only at the next listing: too big, the safe side.
- A price is taken from the listing only once it changes between listings, so a
  reprice by hand before the first listing is never taken. An order the venue
  rounds or enlarges counts as sent until listed.
- `flat-mm` and `keel` amend a partly filled order past their size tolerance.
  Without `frozen_lattice` the `flat-mm` amend carries the new slot price, so
  the order loses its place in the queue; either way the amend rests the full
  size again.
