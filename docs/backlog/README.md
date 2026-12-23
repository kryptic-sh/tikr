# Backlog

Open work only, one line per item: its title, linked to its file in this
directory, and its issue number if it has one. The commit that closes an item
deletes its file and its line.

## Waiting on the owner

- [Confirm the choices the order fixes made](order-fix-choices.md)
- [What a resting exit covers and how it is priced](resting-exit-choices.md)
- [Bound the orders of `simple-gap` and `ladder-reentry`](ladder-order-bound.md)
- [A taker stop waits out a rate limit](taker-stop-in-rate-limit.md)
- [Keep the take-profit's and bagger's state across a restart](persist-runner-orders.md)
- [`spread-scalp` replaces a partly filled order](spread-scalp-partial-exit.md)
- [Three tide configs start no bot](tide-auto-configs.md)
- [Rename the `_usdt` config keys](money-key-suffix.md)
- [Delete what nothing runs](dead-code-and-legacy-paths.md)
- [Drop the short strategy ids](short-strategy-ids.md)
- [Let Dependabot open cargo bumps](dependabot-cargo.md)

## Next

- [Run the testnet drill before live use](testnet-drill.md)
- [Check on testnet what the order code assumes of the venues](testnet-venue-checks.md)

## Live orders

- [Amends of partly filled orders](amend-gaps.md)
- [`bagboy`'s counts and cancels](bagboy-gaps.md)
- [The bagger's order: what is not covered](bagger-order-gaps.md)
- [`--clear` goes on after a failure](clear-goes-on.md)
- [A position can lack its exit after a restart or a sweep](exits-after-restart.md)
- [Only one of several lost exits is sent again](exits-lost-together.md)
- [Fills a strategy misses or takes for its own](fill-attribution.md)
- [Nothing refuses two bots on one symbol](one-bot-per-symbol.md)
- [The order mirror can count an order too big or too small](order-mirror-gaps.md)
- [Where the position cap does not hold](position-cap-gaps.md)
- [What a rate limit cooldown does not cover](rate-limit-gaps.md)
- [What a stop can leave on the book](stop-gaps.md)
- [The take-profit: what is not covered](take-profit-gaps.md)
- [Order handling on venues the live bot does not run](venues-outside-the-live-bot.md)

## Strategies and examples

- [`run_spot` and `run_live` panic at their first `wss://` connect](example-tls-panic.md)
- [Samples and docs out of step with the code](stale-samples-and-docs.md)
- [Two strategy defects that show only live](strategy-live-gaps.md)

## CI

- [Add cargo-audit to CI](cargo-audit.md)
- [Let CI deny cargo's own warnings again](cargo-warnings-denied.md)
- [Make `CI result` the required check on `main`](ci-result-required-check.md)
- [Run only the CI jobs a pull request needs](pr-ci-scope.md)

## Dependencies

- [Drop the advisory ignores that wait on upstream](advisories-waiting-upstream.md)
- [Move `tikr-binance` to ed25519-dalek 3](ed25519-dalek-3.md)
- [Sanity-check replays on the newer libzstd](zstd-replay-check.md)
