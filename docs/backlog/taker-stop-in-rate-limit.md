# A taker stop waits out a rate limit

2026-12-23

In a cooldown neither the bagger's taker flatten nor a held close is sent. The
cooldown is one second for a 429 or 403 without `Retry-After` and for `-1003` or
`-1015`, a minute for a 418 without it, and otherwise what `Retry-After` says,
which the runner does not cap (`SharedBotState` in `apps/tikr` caps it at ten
minutes). A bagger stop that was itself limited waits at least
`BAGGER_FLATTEN_COOLDOWN_NS`.

- (a) Keep that.
- (b) Wait out a cooldown of up to ten seconds, try once inside a longer one,
  and cap any at ten minutes.

A request into a ban can lengthen it; waiting lets the loss run.

Recommendation: (a), the ten-minute cap included in what not to add. A request
during a ban is refused, so it closes nothing and can make the ban longer, and a
cap would send one into any ban longer than itself. The price: a wild
`Retry-After` holds the close for as long as it says.
