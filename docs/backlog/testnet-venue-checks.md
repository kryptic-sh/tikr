# Check on testnet what the order code assumes of the venues

2026-12-23

The order rules ([order-rules](../order-rules.md)) were written against the
Binance documentation and a mock venue. Nothing below has been run. Before live
use, on `futures-testnet`:

- A reduce-only stop, then a market close, each beside a resting reduce-only
  exit and beside a plain order: which Binance accepts, and which answer `-2022`
  (that it also means a conflict with resting orders comes from a search
  summary).
- `reduceOnly` on the REST, batch and WebSocket order paths, with an order below
  the minimum notional. A stop larger than the size at the touch.
- Cancels blocked while a position is open: the close still goes out, the
  resting exit waits, and no order that adds exposure follows.
- The position closed by hand while the user stream is cut for half a minute:
  count orders per second.
- A partly filled exit through each of `rsi-mr`, `liq-fade`, `hydra`, `mantis`,
  `spread-scalp` and `micro-mean-reversion`.
- An exit refused as post-only, and one emitted during a rate limit, from
  `simple-gap`, `ladder-reentry` and `mantis`: with no other order on that side,
  one reduce-only order follows, and no second one.
- A start while the account poll fails: a flat bot shows "waiting for account"
  and places nothing; one with a position sends its exits and stops only.
- A restart, and a forced sweep where one is kept, with a position open on each
  of `ladder-reentry`, `micro-mean-reversion`, `rsi-mr`, `liq-fade` and `hydra`:
  one reduce-only exit rests, unless the strategy's own orders already do.
- A placement reply cut off, over REST and WebSocket: the lookup by
  `origClientOrderId` finds the order and adopts it, and nothing is placed
  beside it. How soon `GET /fapi/v1/order` knows a new order, whether it can
  answer `-2013` for one that turns up after `LANDING_WINDOW`, which status a
  refused post-only order gets, and whether `parse_order_state` misses a status.
- What `PUT /fapi/v1/order` answers when the amend takes the order off the book
  (a post-only price that would cross, a size not above the filled one;
  `still_resting` in `amend.rs` expects a final `status`), and for a filled or
  cancelled order, over REST, batch and WebSocket (only `-2011` and `-2013`
  count as gone).
- A partly filled order amended with `executedQty` plus a size: that the size is
  what rests (inferred), that a reduce-only order whose `quantity` is above the
  position is taken, what `openOrders` lists for `price`, `origQty` and
  `executedQty`, and how long a new order can be missing from it (`LISTING_LAG`
  in `mirror.rs` allows for that).
- On Hyperliquid testnet: `orderStatus` by cloid for a resting, a filled and a
  cancelled order, and how late a request cut off by the client's timeout can
  still land.
- On spot testnet, never run yet: `run_spot --env spot-testnet` connects, logs
  on, places orders and stops.
