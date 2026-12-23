# `spread-scalp` replaces a partly filled order

2026-12-23

The order mirror now shows a strategy what is left of a partly filled order.
`spread-scalp` compares sizes (`policy.rs`), so it cancels the rest and places
its full size again, as in paper runs; only an exit for less than a chunk stays.
Read and unit tested; not run on a venue.

- (a) Keep that.
- (b) Leave a partly filled order resting, which keeps its place in the queue.

Recommendation: keep, so that paper and backtest runs still describe what live
does. Revisit if a live run shows the lost queue place costs fills.
