# What a resting exit covers and how it is priced

2026-12-23

Three choices, as built in `exit_due.rs`, `held_exit.rs` and the strategies'
`resting_exit`. Read and unit tested; not run on a venue.

**A position opened by hand** is taken over by `rsi-mr` and `liq-fade` at a
restart, and closed at market within `max_hold_bars` or `position_timeout_secs`,
or sooner by a stop.

- (a) Keep that.
- (b) Make it opt-in with a config key. Off, such a position gets no exit and
  `rsi-mr` may enter on top of a long.

Recommendation: keep. A bot cannot tell its own position from a hand-made one,
and off leaves the one it opened itself without an exit too.

**An order on the exit side smaller than the position** blocks the full exit,
and a held exit is given up if anything rests on its side at the first try
(`retry_maker_exit`); it is not tried again when that order goes.

- (a) Keep that.
- (b) Add up the listed sizes, send the difference, and drop a held exit only
  once they cover the position.

Recommendation: (b). The rest of the position otherwise has no exit, which is
what the held exit is there to prevent.

**The exit is priced from the entry price**, so after a loss it may rest far
from the market (`rsi-mr` takes the touch when that is better).

- (a) Keep that.
- (b) Price it from the touch and realise the loss as a maker.
- (c) Add a stop.

Recommendation: keep. Pricing from the touch realises a loss at every restart,
and stopping a loss is the strategy's job.
