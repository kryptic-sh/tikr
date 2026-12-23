# Let Dependabot open cargo bumps

2026-12-14

`.github/dependabot.yml` covers only `github-actions`, and leaves cargo out
until the owner decides: the lockfile is updated only by hand. lyr's
`dependabot.yml` has a weekly `cargo` entry with patch and minor groups.

- (a) Add that entry: a steady stream of PRs against a trading bot's
  dependencies, each needing review.
- (b) Leave it out: advisories and releases wait until someone runs an update.

Recommendation: (a), grouped, with no automatic merge. Advisories then arrive by
themselves, and a review is owed for an update either way.
