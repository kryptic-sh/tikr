# Rules live order code keeps

Read this before changing anything that places, replaces, cancels or closes an
order, starts or stops a bot, or logs around a request. The rules are those of
`tikr`'s Binance futures bots, fixed and rampage (`apps/tikr` and the live path
of `tikr-paper`); paper and backtest runs don't take them. `bagboy`, which
trades MEXC spot from `apps/tikr` with its own loop, follows only the write gate
and the rules on errors and logs, and cancels its own buys at a stop
([its gaps](backlog/bagboy-gaps.md)). The fixes that set these rules have not
been run on a venue ([testnet drill](testnet-drill.md)). The module docs named
here hold the detail.

## Writes

- A mainnet write needs `TIKR_BINANCE_ENABLE_MAINNET=1`,
  `TIKR_MEXC_ENABLE_MAINNET=1` or `TIKR_HL_ENABLE_MAINNET=1`.
- Every Binance and MEXC write function is `pub(crate)` and takes a
  `WritePermit`, which only the crate's `gate` module makes, so a write that
  skips the gate does not compile. Callers write through `BinanceClient` or
  `MexcClient`. Hyperliquid checks its flag at run time (`exchange.rs`).
- A Binance futures amend takes the order's whole size, so the adapter sends the
  size to rest plus what has filled (`amend.rs`).
- On mainnet without the flag, `--clear` refuses the whole run and touches
  nothing. It wipes the session data only after `--check` has exited and the
  credentials have loaded.

## Start and position cap

- One bot runs a symbol on an account. A bot's start cancels every order on its
  symbol, exits and hand-made orders included, and what a stop cancels is kept
  per symbol. Rampage keeps one bot per symbol;
  [nothing else checks](backlog/one-bot-per-symbol.md).
- Without `--clear` a start never closes a position. Each bot starts from the
  position the venue holds, and one that cannot read it is not started. With
  `--clear`, only a symbol's first bot is cleared, never a respawn.
- `PositionCap` has three states: `Unread` (the account has not been read),
  `Limit` and `Off` (no cap is wanted). While it is unread, or a limit of zero
  or less, no order that adds exposure goes out. An empty wallet is a limit of
  zero, never `Off`.
- A flat bot is not started before the account has been read. One with a
  position is, so that its exits and stops go out.
- A bagger trigger that measures against the wallet waits until a balance has
  been read; an unread one is not a balance of zero.

## Failed cancels

(`dispatch.rs`)

- A cancel that failed is owed and sent again with a growing wait, the
  take-profit's and the bagger's too. A strategy's cancel that a rate limit
  keeps from being sent is owed the same way.
- No order that adds exposure goes out while a cancel is owed, a held close is
  unfilled, a placement is unanswered, the position has still to be read after
  an order left the book unseen, the bagger is emptying the bag, or the cap
  withholds it.
- A reduce-only close (IOC or FOK) goes out anyway. A resting exit emitted while
  a cancel is owed is held, and goes out once the venue lists nothing on its
  side.

## Unknown outcomes

(`unknown.rs`; the Binance and Hyperliquid adapters)

- A write that got no answer may have been carried out: only a connection that
  was never made shows that it was not. So may a 5xx or 408, and Binance's
  `-1000`, `-1001`, `-1006` and `-1007`. These are `VenueError::Unknown`, never
  a refusal or a network error.
- An unanswered placement is looked up by its client id and counts as exposure
  until settled. "No such order" is believed only after `LANDING_WINDOW`.
  Lookups that get no answer go on for as long as it takes. After `LOOKUP_TRIES`
  of them answered with an error, or for an order without a client id, all
  orders are cancelled.
- A close is not looked up: it never rests and, being reduce-only, cannot flip
  the position, so it is sent again.
- A replace that finds its order gone answers `UnknownQuote` and places nothing.
  The runner drops the order, reads the position, then sends a lost exit again.
- Unanswered placements and owed cancels are kept in memory: a restart forgets
  them and cancels all orders.
- A rate limit ends a batch and starts a cooldown in which the runner sends no
  order or cancel, but for a taker flatten right after its own cancel met the
  limit.

## Exits

(`held_exit.rs` has the state table, `exit_due.rs` the asking)

- The closes of the strategies `tikr` can run (`build.rs`) are reduce-only. A
  resting exit sent without the flag is an exit too when it is on the side that
  reduces the position.
- A reduce-only order skips the side lockout and the minimum-notional filter,
  bump and check; only its minimum quantity is validated.
- A held exit is the strategy's: the runner sends one the strategy emitted, or
  priced when asked (`Strategy::resting_exit`) after the runner's own cancels at
  the start, in the order sweep and for a flatten. It holds one close and one
  resting exit and tries them again itself; live runs never call
  `on_quote_rejected`.
- A held close is tried until the position is flat, what is left is under the
  smallest order, or the strategy rests an exit for that side instead.
- A held resting exit goes out once the venue lists nothing on its side. The
  runner's own orders there give way to it; another order there ends it, even
  one smaller than the position, unless a cancel is owed.
- A held close refused as reduce-only: read the position. If it is flat, send
  nothing, keep the close held and ask again after `RETRY_MAX`; orders that add
  exposure wait meanwhile. Otherwise cancel every order resting on the reducing
  side, flagged or not, and send it again. (`close_at_market`, which the bagger
  and the flattens use, counts a flat venue as done.)

## The take-profit and the bagger's order

(`take_profit.rs`, `bagger_order.rs`, `runner_order.rs`)

- One of each is out at a time. Together they offer no more than the position,
  but for a taker order, which waits for no cancel.
- An order gone from the mirror is not taken as filled. One the stream has not
  reported filled is judged only once the venue's position is the one the fills
  add up to, and no other of its kind goes out until then. A bagger trigger is
  stamped once its size has filled, not when it is sent.
- The take-profit and a maker trim give way to a resting exit that waits to be
  sent: they are cancelled for it, and none is placed meanwhile. Neither goes
  out beside a held close.
- A full flatten gives way to no resting exit. It first cancels every order, and
  holds the strategy's new orders and resting exits until the position is flat
  or its trigger is gone; a try that fails lets them go until the next.
- Strategies are told of the fills of these orders through
  `on_position_changed`, not `on_event`
  ([where that fails](backlog/fill-attribution.md)).

## The order mirror

(`fill_sim/mirror.rs`)

- A fill with a trade id is applied once, whether the stream or the
  reconciliation delivers it first.
- The mirror applies none of the sim's gates: an order the venue took rests
  there at once. A fill shrinks it but never removes it; a full-fill report, a
  cancel or a listing does, and the listing gives its size.

## Stopping

(`supervisor.rs`, `own_orders.rs`, `signals.rs`)

- `:q` in the dashboard, Ctrl-C and SIGTERM stop `tikr`. All bots stop at once.
- Each bot is told to stop and aborted after `BOT_STOP_WAIT`. Only then are the
  orders that add exposure cancelled, by id, within `CANCEL_BUDGET`; an
  unanswered placement is looked up once it can no longer be on its way, and
  cancelled if it rests. The same follows a bot that ends or panics.
- Reduce-only exits and hand-made orders stay. A stop never closes a position.
- `tikr` waits `SHUTDOWN_WAIT`; a second signal, `REPEAT_GRACE` or more after
  the stop began, ends the wait. Either way it prints what may still be open and
  each position left without an exit. A closed stderr must not end the stop part
  way (`tell`).
- A killed process cancels nothing.

## Errors and logs

- Keep `api_key`, `key_material`, listen keys and signed URLs out of logs and
  errors. The error of a signed or listen-key request drops its URL where it is
  made (`without_url`) and keeps the transport's error as its source.
- Binance and MEXC error replies go into an error through
  `tikr_venue::quotable`.
- Every binary and example holds the WebSocket library at info, whatever
  `RUST_LOG` says: set up its logging with `tikr_paper::logs::init`, or add
  `without_wire_dumps` beside its own layers.
