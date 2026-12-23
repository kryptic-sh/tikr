# A position can lack its exit after a restart or a sweep

2026-12-23

Only `ladder-reentry`, `micro-mean-reversion`, `rsi-mr`, `liq-fade` and `hydra`
answer `Strategy::resting_exit` (`exit_due.rs`). Read and unit tested; not run
on a venue.

- After a restart `ladder-reentry` and `simple-gap` seed first, so the exit is
  not sent and the orders on that side are of `notional` size, not the
  position's. An entry of `micro-mean-reversion` on that side does the same.
- A ladder does not seed again after a sweep: it keeps the one exit and what
  later fills add.
- `rsi-mr` has no stop on an inherited long until its bars give an ATR again. A
  short under it gets the exit and no management, and nothing is entered until
  it is gone. `liq-fade`'s stop-loss can fire on the first book after a restart.
