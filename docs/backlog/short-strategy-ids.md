# Drop the short strategy ids

2026-12-23

`sg`, `lg`, `ss`, `fm`, `wv` and the rest are accepted beside the full strategy
names. No tracked config uses one as a value. The answer shapes the
`StrategyKind` slice of the [refactor](../plan/02-refactor.md).

- (a) Drop them, one name per strategy.
- (b) Keep them.

Recommendation: (a). Every list in `build.rs` and `compare` repeats them.
