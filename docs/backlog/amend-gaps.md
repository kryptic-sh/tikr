# Amends of partly filled orders

2026-12-23

A Binance futures amend sends the size to rest plus what has filled: the fills
the runner heard of, else `executedQty` read from `openOrders`, once per batch
(`amend.rs`). Unit tested against mocks and a local listener; not run on a
venue.

- Where the fills are known, one not heard of comes off the order as off the
  position. Where `executedQty` is read, it does not: the order rests what was
  asked while the position is smaller. The venue bounds a reduce-only order;
  `flat-mm` does not set the flag, so its exit can overshoot until the next
  listing shows its size.
- A listing older than the reconciled position rests the exit too little by that
  fill until the next one (whether Binance's can lag is not known), and a fill
  the position already counts is applied again when the stream delivers it.
- After an outage a resting exit can keep a stale price or size for up to 30 s.
- Flagging the `flat-mm` exit reduce-only is not the simple answer: it matches
  resting orders by side and price, so the exit can be an order first placed as
  a grid rung, and an amend cannot add the flag. A reduce-only order beside
  other rungs may also be refused with `-2022` (not verified).
- A read is one more request. A 429 on it starts the cooldown, which holds
  closes and cancels too; the request limit is only in a comment and nothing
  calls `used_weight_1m`.
- An order not among the open ones is not amended and not reported gone: the
  replace waits with a growing delay until a listing drops the order. The same
  wait follows a replace the venue never got.
- The amend sends no `reduceOnly`, so by the connector's documentation Binance
  holds an amended exit to the minimum notional.
