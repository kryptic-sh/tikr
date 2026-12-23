# The take-profit: what is not covered

2026-12-24

`take_profit.rs`. Read and unit tested; not run on a venue.

- A position read that lags a fill the stream has not delivered lets a second
  one out, which that fill then takes off the book.
- What the position loses with no fill told counts as sold by the take-profit
  that is out, also where a grid order sold it: the next is smaller, or none.
- After a cancel-all it is off the book until the next status tick, longer where
  the positions differ, so a strategy that cancels all on every event keeps it
  mostly off. The reconciliation asked for then can overtake a fill's stream
  event (see [fill attribution](fill-attribution.md)).
- It gives way to a resting exit that waits to be sent, so an exit the venue
  goes on refusing keeps it off too, and the bag has neither.
- Once the exit is out it returns beside it: two reduce-only orders above the
  position. Whether Binance takes both is not verified; a refused one is held or
  sent again with a growing wait.
