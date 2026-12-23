# Fills a strategy misses or takes for its own

2026-12-23

Read and unit tested; not run on a venue.

- **A fill replayed by the reconciliation never reaches the strategy.** It is
  applied to the tracker without `Strategy::on_event`, so a strategy that places
  its exit on a fill places none, and the runner asks for one only after its own
  cancels. It can overtake the fill's WebSocket event (the reconciliation also
  runs at once when an amend finds its order gone), whose copy is then skipped
  as a duplicate; `flat-mm` and `keel` requote only once the mid has moved far
  enough, and entries withheld during the read are not sent again. Passing the
  replayed fills on needs their actions dispatched from that tick.
- **Still passed to `on_event` as the strategy's own:** a market close that got
  no answer, a fill that arrives before the lookup of its unanswered order, a
  take-profit of an earlier run (ids are in memory only), and an order made by
  hand, which a listing takes into the mirror. `rsi-mr` clears its position on
  such a sale only once less than a step is left.
- A fill that only the position shows is told to no strategy, so `rsi-mr` keeps
  a position that is gone until its stop or timeout.
- A market close that fills in parts has `rsi-mr` and `micro-mean-reversion`
  replace their exit once for each; `liq-fade` and `hydra` leave their exit at
  the old size after a partial sale.
