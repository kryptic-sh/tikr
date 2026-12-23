# Keep the take-profit's and bagger's state across a restart

2026-12-24

What has filled of the take-profit is kept in memory only: a restart cancels it
and places one for half of the position left, also where one had filled. The
bagger likewise forgets its order, what had filled of a trim, the periodic timer
and the ratchets (`take_profit.rs`, `bagger_order.rs`). Read, not run on a
venue.

- (a) Keep it in memory.
- (b) Persist it beside the session data.

Recommendation: (a). Both orders are reduce-only and a start takes the position
the venue holds, while saved order state can disagree with the venue.
