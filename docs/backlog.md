# Backlog

## Scope PR CI runs to the jobs a change needs (asked by the owner, 2026-11-28)

A pull request runs every CI job, whatever files it touches. Run only the jobs
whose inputs changed, judged from the PR's changed files. Not started.

- **What exists:** pull requests run `ci.yml` in full; no workflow filters by
  path.
- **How, without a new dependency:** a first job lists the PR's changed files
  against its base (`git diff --name-only`) and maps them to the jobs that need
  them, and the other jobs read its outputs in their `if:`. Changes to
  `.github/`, the lockfile or the toolchain pin select everything; in a Cargo
  workspace a changed crate selects its reverse dependencies too. A path-filter
  action such as `dorny/paths-filter` would be a new dependency, which is the
  owner's call.
- **Keep:** pushes to the default branch, tags and scheduled runs still run
  everything. A skipped job says why in the run summary rather than passing
  silently, and since a job skipped by `if:` reports as skipped, required checks
  and any release job's `needs` must tolerate it; one summary job to require is
  the usual answer.

## Live-order safety

Listed worst first. Plan [02](plan/02-refactor.md) "Fixes first" holds the
trigger, cost, fix and test of each. All were found on 2026-12-23 by reading the
code, not by running it. The live bot (`apps/tikr`) accepts only
`futures-testnet` and `futures-mainnet` (`venue::parse_env`), so its bots reach
no Binance spot path. `bagboy` trades MEXC spot.

- **No live run happens before the testnet checklist passes** (the owner's to
  run; nothing below has been run). The reduce-only and failed-cancel handling
  was written against the Binance documentation and unit tests with a mock
  venue. Check, on `futures-testnet`:
  - A reduce-only stop, then a market close, each beside a resting reduce-only
    exit and each beside a plain order: which of them Binance accepts, and which
    answer `-2022`.
  - `reduceOnly` on the REST, batch and WebSocket order paths, with an order
    below the minimum notional.
  - Cancels blocked while a position is open: the close still goes out, the
    resting exit waits, and no order that adds exposure follows.
  - A stop larger than the size at the touch.
  - The position closed by hand while the user stream is cut for 30 s: count
    orders per second.
  - A partly filled exit through each of `rsi-mr`, `liq-fade`, `hydra`,
    `mantis`, `spread-scalp` and `micro-mean-reversion`.
  - An exit refused as post-only, and one emitted during a rate limit, from
    `simple-gap`, `ladder-reentry` and `mantis`: with no other order resting on
    that side, one reduce-only order follows, and no second one.
  - A restart with a position open on each of `ladder-reentry`,
    `micro-mean-reversion`, `rsi-mr`, `liq-fade` and `hydra`, and a forced sweep
    on those that keep one: one reduce-only exit rests on the reducing side,
    unless the strategy's own orders already do.
  - A reply to a placement cut off, over REST and over the WebSocket: the lookup
    by `origClientOrderId` finds the order and adopts it, and nothing is placed
    beside it. How soon `GET /fapi/v1/order` knows a new order, and whether it
    can answer `-2013` for one that turns up more than `LANDING_WINDOW`
    (`crates/tikr-paper/src/unknown.rs`) later. Which status it gives a refused
    post-only order, and whether any status is missing from `parse_order_state`.
  - What `PUT /fapi/v1/order` answers when the amend takes the order off the
    book: a post-only price that would cross, and a size not above the filled
    one (`still_resting` in `amend.rs` expects a final `status`). And what it
    answers for a filled or cancelled order, over REST, in a batch and over the
    WebSocket: only `-2011` and `-2013` count as gone.
  - A partly filled order amended with `executedQty` plus a size: that the size
    is what rests (inferred), that a reduce-only order whose whole `quantity` is
    above the position is taken, and what `GET /fapi/v1/openOrders` lists for
    its `price`, `origQty` and `executedQty`. And for how long an order just
    accepted can be missing from that list, which `LISTING_LAG` in
    `crates/tikr-backtest/src/fill_sim/mirror.rs` allows for.
  - On Hyperliquid testnet: `orderStatus` by cloid for a resting, a filled and a
    cancelled order, and how late a request cut off by the client's timeout can
    still land.
- **Unknown outcomes: what is not covered.** (2026-12-23.) MEXC, which `bagboy`
  trades, and Bybit still report a timeout as `Network` and a 5xx as refused.
  The `convert` calls (BNB refill, rampage's profit) do not tell an unknown
  outcome from a failure. Spot has no `order_status`, so an unknown spot
  placement ends in a cancel-all (the live bot cannot reach spot). The
  Hyperliquid adapter puts no expiry on its actions, so one may land after
  `LANDING_WINDOW`, the window taken from Binance's `recvWindow`. Unanswered
  orders are kept in memory only, and a stopping bot does not wait for them.
  Giving up on a lookup cancels all and sends one exit of the mirror again, so
  of a ladder of exits one is kept, and the rest of the position has no exit.
  Where no order on that side has the reduce-only flag in the mirror (a strategy
  that does not set it, or an order the reconciliation imported, as `OpenOrder`
  carries none), the first one is kept, which can be an entry.
- **Held exits: what is not covered.** (2026-12-23.) One resting exit is held,
  so of a ladder of exits lost together only the one nearest the market is sent
  again, and the rest of the position has no exit. The exits of a batch behind a
  rate-limited order are not sent, and are lost the same way. A held exit is
  given up when anything rests on its side at the first try (`retry_maker_exit`
  clears the slot), and is not tried again when that order goes. The owner may
  have the slot cleared only when the listed sizes cover the position, and the
  difference tried otherwise. A `Cancel` by id does not withdraw a held exit,
  and a new order without the flag is still sent while one is held. One without
  the flag under the minimum notional is dropped when it could otherwise go out;
  in a cooldown or a withheld state `place` holds it before that check. Read in
  `held_exit.rs` and `dispatch.rs`; not run on a venue.

- **Priced exits: what is not covered.** (2026-12-23.) After the start's cancel,
  the sweep's and a flatten's, the runner asks `Strategy::resting_exit`
  (`exit_due.rs`). `ladder-reentry`, `micro-mean-reversion`, `rsi-mr`,
  `liq-fade` and `hydra` answer. Read and unit tested; not run on a venue.
  - After a restart `ladder-reentry` and `simple-gap` seed first, so the exit is
    not sent and the orders on that side are of `notional` size, not the
    position's. An entry of `micro-mean-reversion` on that side does the same.
  - A ladder does not seed again after a sweep: it keeps the one exit and what
    later fills add.
  - `rsi-mr` has no stop on an inherited long until its bars give an ATR again.
    A short under it gets the exit and no management, and nothing is entered
    until it is gone. `liq-fade`'s stop-loss can fire on the first book after a
    restart.
  - A position that the start could not read is priced at the first
    reconciliation that reads it, 30 s later.
- **Priced exits: decisions for the owner.** (2026-12-23.) Each is as built
  unless changed.
  - A position opened by hand is taken over by `rsi-mr` and `liq-fade` at a
    restart, and closed at market within `max_hold_bars` or
    `position_timeout_secs`, or sooner by a stop. Keep that, or make it opt-in
    with a config key; off, such a position gets no exit and `rsi-mr` may enter
    on top of a long.
  - An order on the exit side smaller than the position blocks the full exit.
    Keep that, or add up the listed sizes and send the difference.
  - `simple-gap` and `ladder-reentry` run without a sweep, so only the position
    cap and the venue bound their resting orders. Keep that, or add a sweep that
    cancels only the excess, or a limit on their count.
  - With the ladder's sweep off, a stray order is removed only by a restart, an
    owed cancel or a lookup, or once it is the farthest on its side;
    `simple-gap` never cancels one. And a ladder goes on after its exit fills,
    with a new pair of orders of `notional` size, under the cap. Keep that, or
    stop a ladder once it is flat.
  - The exit is priced from the entry price, so after a loss it may rest far
    from the market (`rsi-mr` takes the touch when that is better). Keep that,
    price it from the touch and realise the loss as a maker, or add a stop.
- **A fill replayed by the reconciliation never reaches the strategy.**
  (2026-12-23.) The reconciliation applies the fills the stream missed to the
  tracker and does not call `Strategy::on_event`, so a strategy that places its
  exit on a fill places none for that position, and the runner asks for one only
  after its own cancels. Older than the priced exits. It runs every 30 s, and at
  once when the position is to be read again (an amend that found its order
  gone), where it can overtake the fill's own WebSocket event: that copy is then
  skipped as a duplicate, and `flat-mm` and `keel` requote only once the mid has
  moved far enough. Entries withheld during the read are not sent again by the
  runner. Passing the replayed fills on would need their actions dispatched from
  that tick.
- **Hyperliquid and Binance spot mirrors: what is left.** (2026-12-23.) The live
  bot runs neither: `venue::parse_env` in `apps/tikr` takes Binance futures
  only, so spot is not reachable live. A replace whose old order was cancelled
  and whose placement is then refused or rate limited returns that error, and
  the mirror keeps the dead order until a reconciliation; `UnknownQuote` would
  drop it but hide the rate limit from the runner. A replaced order keeps its
  id, so a late partial fill of the old one is taken off the new one, and the
  mirror counts it too small until a reconciliation. On Binance spot
  `open_orders` answers an empty list instead of an error, so every 30 s the
  reconciliation drops the mirrored orders, and a strategy can quote beside what
  rests. An error instead would stop `retry_maker_exit`, which lists before it
  sends; the listing needs writing. Read in the code; not run on a venue.
- **A taker stop waits out a rate limit: decision for the owner.** (2026-12-23.)
  In a cooldown neither the bagger's taker flatten nor a held close is sent. The
  cooldown is 1 s for a 429 or 403 without `Retry-After` and for `-1003` or
  `-1015`, 60 s for a 418 without it, and otherwise what `Retry-After` says,
  which the runner does not cap (`SharedBotState` in `apps/tikr` caps at 10
  min). A bagger stop that was itself limited waits at least 10 s
  (`BAGGER_FLATTEN_COOLDOWN_NS`). Option: wait out a cooldown of up to 10 s, try
  once inside a longer one, and cap any at 10 min. The trade-off: a request into
  a ban can lengthen it, and waiting lets the loss run.
- **Rate limits and replaces: what is not covered.** (2026-12-23.) The cooldown
  holds back orders and cancels, not reads: the start's and the 30 s
  reconciliation's `fills_since`, `position` and `open_orders` still go out in
  it, and a limit they meet starts none. It is one runner's: the other bots of
  the account do not hear of it (`SharedBotState` is fed by `apps/tikr` only).
  Over the WebSocket the legs of a batch leave at once, so a limit stops none of
  them, and the `retryAfter` Binance puts in a WebSocket error is not read. An
  amend that Binance answers by taking the order off the book (a post-only price
  that would cross, or a size not above the filled one) counts as gone when its
  answer says so in `status`; which status or error Binance gives is not
  documented. Hyperliquid's `replaced` map lives in memory, and keeps the entry
  of a replaced order that ends by filling or in a `cancel_all`.
- **Order mirror: what is not covered.** (2026-12-23.) Until the next 30 s
  reconciliation the mirror counts an order too big in these cases: a
  reduce-only order the runner cut to the position, an order only a listing told
  of that then fills in part, one a partial fill reached after a listing
  disagreed with the fills, and one gone within `LISTING_LAG` of its acceptance
  before any listing had it, for which an exit is not offered again meanwhile.
  An order its fills have used up is not kept that way, judged with the size
  sent cut to the decimals the venue writes a fill with: trailing zeros past the
  lot step keep a rounded order in all the same, and stripped ones, like a size
  the venue enlarged, can drop a partly filled order the listing also lacks,
  counted too small until the next one. `simple-gap`, `ladder-reentry`,
  `layered-grid` and `micro-mean-reversion` do not round sizes, so the first
  listing disagrees with the size sent and later partial fills only show at the
  next listing: counted too big, which is the safe side. The mirror takes a
  price from the listing only once that changes from one listing to the next,
  because the first one may be the venue's rounding, by which a strategy would
  no longer know its order; a reprice by hand before the first listing is never
  taken. An order the venue rounds or enlarges is counted as sent until it is
  listed.

  A strategy that compares sizes now sees a partly filled order. `spread-scalp`
  cancels the rest and places its full size again, as in paper runs, except an
  exit for less than a chunk: the owner may want it to leave a partly filled
  order instead. `flat-mm` and `keel` amend it, after each partial fill past
  their size tolerance. Without `frozen_lattice` the `flat-mm` amend carries the
  new slot price, so the order moves and loses its place in the queue. With it,
  and in `keel`, the price is the resting one; the amend, like the cancel and
  place of Hyperliquid and spot, rests the full size again. Read and unit
  tested; not run on a venue.

- **Amends of partly filled orders: what is not covered.** (2026-12-23.) A
  Binance futures amend sends the size to rest plus what has filled: the fills
  the runner has heard of, which the mirror keeps across replaces, so that one
  not yet heard of comes off the order as it will off the position. Where the
  mirror cannot tell (an order from a listing or a lookup, after a fill without
  a trade id or a position set from the venue) `executedQty` is read from
  `openOrders`, once per batch. Unit tested against mocks and a local listener;
  not run on a venue.
  - Where it is read, a fill the bot has not heard of does not come off the
    size: the order rests what was asked while the position is smaller by that
    fill. The venue bounds a reduce-only order; `flat-mm` does not set the flag,
    so its exit can overshoot. When the fill arrives the mirror takes it off and
    matches the position, so nothing amends the order before the next listing
    shows its size.
  - A read can err the other way too: an `openOrders` older than the reconciled
    position rests the exit too little by that fill until the next listing.
    Whether Binance's listing can lag is not known. And a fill the reconciled
    position already counts is applied again when the stream delivers it, until
    the next tick.
  - After an outage a resting exit can keep a stale price or size for up to 30
    s, as its replace waits.
  - Flagging the `flat-mm` exit reduce-only is not the simple answer. It matches
    resting orders to what it wants by side and price, so the exit can be an
    order first placed as a grid rung, and an amend cannot add the flag. A
    reduce-only order beside other rungs on its side may also be refused with
    `-2022` (not verified).
  - A read is one more request (weight 1). A 429 on it starts the runner's
    cooldown, which holds closes and cancels too. The limit of 2400 a minute is
    only written in a comment, and nothing calls `used_weight_1m`.
  - An order that is read and is not among the open ones is not amended, and is
    not reported gone: the replace waits 1 s, doubling to 30 s, until a listing
    drops the order. The same wait follows any replace the venue never got.
  - The amend sends no `reduceOnly`, so by the connector's documentation Binance
    holds an amended exit to the minimum notional and refuses one under it.
- **Take-profit: what is not covered.** (2026-12-24.) Read and unit tested; not
  run on a venue.
  - What has filled of it is kept in memory only. A restart cancels it and
    places one for half of the position left, also where one had filled.
    Persisting it is the owner's call.
  - Before the next one goes out, the venue's position has to equal the one the
    fills add up to. A position read that lags a fill the stream has not
    delivered lets a second one out, which that fill then takes off the book.
  - What the position loses with no fill told, by the stream or by the trades,
    while one is out counts as sold by it, also where a grid order sold it: the
    next one is smaller, or none.
  - It is off the book from a cancel-all to the next status tick (1 s), two more
    where the positions differ, so a strategy that cancels all on every event
    keeps it mostly off. The reconciliation asked for then can overtake a fill's
    stream event (see "A fill replayed by the reconciliation" below).
  - It gives way to a resting exit that waits to be sent, so an exit the venue
    goes on refusing keeps it off too, and the bag has neither.
  - Once the exit is out it returns beside it, also after a sweep or a
    cancel-all: two reduce-only orders above the position, as after a start.
    Whether Binance takes both is not verified; one refused as reduce-only is
    sent again with a growing wait.
- **Fills of the runner's own orders: what is not covered.** (2026-12-24.) Read,
  with unit tests; not run on a venue. The runner knows its orders by id
  (`FillSim::is_manager`) and tells a strategy `on_position_changed` for their
  fills.
  - Still passed to `on_event` as the strategy's own: a market close that got no
    answer; a fill that arrives before the lookup of its unanswered order; a
    take-profit of an earlier run (the ids are kept in memory only); and an
    order made by hand, which a listing also takes into the mirror as the
    strategy's. `rsi-mr` clears its position on such a sale only once less than
    a step is left.
  - A fill the position alone shows (the reconciliation sets the position from
    the venue) is told to no strategy, so `rsi-mr` keeps a position that is gone
    until its stop or timeout.
  - A market close that fills in parts has `rsi-mr` and `micro-mean-reversion`
    replace their exit once for each.
  - `liq-fade` and `hydra` leave their exit at the old size after a partial
    sale.
  - The exit placed again beside a partly filled take-profit puts two
    reduce-only orders above the position. Whether Binance takes it is not
    verified; refused, it is held and the take-profit gives way.
- **Bagger orders: what is not covered.** (2026-12-24.) Read, with unit tests;
  not run on a venue (`bagger_order.rs`).
  - All of it is in memory. A restart cancels the order, forgets what had filled
    of a trim, and starts the periodic timer and the ratchets afresh.
  - A trim counts as made once its size has filled, by the fill reports or by
    what the position lost with none told, so a grid sale in that time counts
    too. A position read that lags a fill the stream has not delivered lets the
    next order offer that fill's size again; reduce-only bounds it.
  - A taker order goes out without waiting for the maker order it replaces to be
    confirmed cancelled, or behind one that got no answer: for a moment both may
    fill, and a taker trim then sells more than it was for.
  - A full flatten holds the strategy for as long as its order rests or has had
    no answer and its trigger lasts. While the venue refuses it, the grid is
    cancelled and placed again with each try, at most one per
    `BAGGER_FLATTEN_COOLDOWN_NS`, longer apart as the wait grows, and no longer
    for a post-only race. A maker order is moved to the touch at most once per
    `BAGGER_FLATTEN_COOLDOWN_NS`, and its trigger being gone is seen as seldom.
  - A strategy that places its orders once, not on each book, has none after a
    full flatten, as in paper runs.
  - A trim gives way to a waiting resting exit, a full flatten to none. A trim
    cancelled for one stamps nothing, so its trigger stays due; the plan for
    this fix had it stay committed until the next trigger, but nothing was sold.
    None goes out while the exit waits. Once the exit rests, a trim may go
    beside it as soon as the cooldown since the last send has passed, which may
    be at once: two reduce-only orders above the position, as with the
    take-profit.
  - An average take-profit the market has passed rests at its touch, so it can
    fill far from `avg ± avg_tp_bps`, on the profit side. It is looked at before
    most other triggers, and none after it is looked at while it is due, its
    order resting or not. The runner does not know the tick, so an order can be
    replaced at the same wire price once per `BAGGER_FLATTEN_COOLDOWN_NS` while
    the touch sits on the tick its price is rounded to.
  - A refused order makes only its own trigger wait, up to `RETRY_MAX`, and the
    wait is forgotten when another trigger's order fails.
  - A taker flatten goes out right after its own cancel met a rate limit; one
    that comes due while the venue is already limiting waits it out.
- **Stopping the bots: what is not covered.** (2026-12-24.) Read, with unit
  tests; not run on a venue (`own_orders.rs`, `supervisor.rs`, `bagboy.rs`).
  - A killed process cancels nothing: `kill -9`, SIGHUP, and on Windows a closed
    console or Ctrl-Break, which `signals.rs` does not listen for. A signal
    before the bots are up, as during `--clear`, kills as before.
  - A placement the venue has not answered when its bot is aborted has no id to
    cancel by: it is named, not cancelled. So are orders from before a run whose
    start never got its cancel-all confirmed. A cancel-all would take the exits
    and hand-made orders with it.
  - The ids are those of the order mirror. An order one listing lacked is
    cancelled by a stop only once a later listing has it again, and only the
    latest such ids are kept (`DROPPED_KEPT`). A hand-made order a strategy
    replaced counts as the runner's own.
  - If the next bot's start never gets its cancel-all through, what the bot
    before it left is no longer named at the stop.
  - The start of a bot still cancels every order on its symbol, the exits a stop
    kept and hand-made orders among them.
  - `run_spot`, the Hyperliquid `run_live` and other callers of
    `run_with_resume` cancel nothing.
  - Not tested: the signals and the second one, the dashboard's exit, the exit
    of the process, and `spawn_bagboy`'s own loop (its `Ledger`, its cancel and
    its client are tested).
- **`bagboy`'s counts.** (2026-12-24.) Read; not run on MEXC.
  - A buy whose placement failed is cancelled by id at a stop for `UNSURE_AGE`,
    and forgotten after. How late MEXC lists an order, or one it had not
    answered for can still land, is not verified, nor what it answers to a
    cancel of an order it never got.
  - A buy and a sale between two looks at the balance net out, and only the gain
    is counted. A fall is taken once a second reading agrees, so two bad
    readings in a row are believed, and so is one followed by a real sale: the
    difference then counts as bought.
  - A reached cap, or a state that cannot be read or saved, calls `cancel_all`,
    which takes hand-made orders too.
- **Clients with no request timeout.** (2026-12-24.) Read. Hyperliquid's info
  client (`client.rs`), Bybit's (public data only) and the one `subscribe_fills`
  builds in `apps/tikr/src/venue.rs` set none. MEXC's and Binance's REST clients
  do.
- **Some Binance writes skip the mainnet gate.** (2026-12-23.)
  `check_mainnet_gate` is a method of `BinanceClient`, and the free functions in
  `tikr_binance::futs` do not call it. With `env = "futures-mainnet"`, keys and
  no `TIKR_BINANCE_ENABLE_MAINNET=1`, two callers in `apps/tikr` still write.
  - `--clear` needs nothing more. The cancel pass of
    `flatten_all_open_positions` cancels all open futures orders, while the
    closes that follow are refused, so positions stay open without their resting
    orders.
  - The BNB auto-refill (`bnb_refill::spawn_bnb_monitor`) also needs
    `bnb_refill_enabled = true` (off by default, on in the root `config.toml`),
    BNB-pays-fees on, and a BNB value below `bnb_min_balance_usdt`. Each convert
    is capped at `bnb_target_balance_usdt`.
  - Rampage's retire profit-to-BNB convert is ungated too, but cannot run with
    the gate closed: the gated flatten before it fails and the loop hits
    `continue`.
- **Two gate tests cannot fail when the gate breaks.** (2026-12-23.)
  `mainnet_gate_refuses_without_flag` in `tikr-binance` and
  `mainnet_writes_refused_without_env_flag` in
  `crates/tikr-hyperliquid/src/exchange.rs` rebuild the condition locally.
  `mainnet_gate_refuses_when_disabled` in `tikr-mexc` calls the real gate.
- **Bots start with no position cap.** With `order_balance_pct = "0"` (the root
  `config.toml`), or on a USDC account, `default_order_notional` in
  `supervisor.rs` gives zero until the first account poll, and a position cap of
  zero means no cap. It reads `futures_balance("USDT")` whatever the account's
  margin asset.
- **Request errors carry secrets.** `network_err` in `futs` and Binance `spot`
  keeps the text of `reqwest::Error`, which ends with the request URL, signature
  included. `keepalive_listen_key` does the same with the listen key, which
  lasts 60 minutes, and its error is logged. MEXC's `network_err` does it with
  signed URLs, and `bagboy` logs them. Read in the reqwest source.
- **`--clear --check` deletes the session data.** `main` in `apps/tikr` removes
  the session directory before it reaches the `--check` exit. The directory
  holds `bagboy`'s cumulative totals, so its hard cap starts again.

## Small defects

- **Dust stops some strategies.** (2026-12-23.) With a position under `minQty`,
  `mantis` and `hydra` stand still by their own logic, and so do `static-grid`
  and `spread-scalp` while TP/SL is breached. The runner drops the close and
  lets entries through, but these emit none.
- **`reject_cooldown_ms` of `spread-scalp` does nothing live.** (2026-12-23.)
  The cooldown is set in `on_quote_rejected`, which only paper and backtest runs
  call. Tracked mainnet configs set the key.
- **README.md shows `[[bots]]`.** (2026-12-23.) The code reads `[[bot]]`
  (`DashboardConfig`).
- **`.env.example` is out of step with the code.** (2026-12-23.) It lacks
  `TIKR_MEXC_ENABLE_MAINNET`, `MEXC_API_KEY`, `MEXC_API_SECRET` and the HMAC
  `API_SECRET` form of the Binance variables, and lists `TIKR_DODO_*`,
  `TIKR_BSC_*` and `TIKR_CHAINLINK_FEED`, which no code reads.
- **`config.toml` comments name stale keys.** (2026-12-23.) They say
  `bnb_min_balance_usdc` and `bnb_target_balance_usdc`; the keys in
  `AccountConfig` end in `_usdt`.
- **Three shipped configs start no bot.** (2026-12-23.)
  `config/tide.auto.mainnet.toml`, `config/tide.btcusdc.mainnet.toml` and
  `config/tide.top5-usdt.mainnet.toml` hold only a `[tide_auto]` table, which no
  code reads and which is ignored without a word. Unknown keys are ignored
  everywhere outside a few param structs; the `notional` that a comment in
  `config/hydra.majors.toml` lists under `[bot.hydra]` is another.
- **README.md's rampage example sets keys the strategy does not have.**
  (2026-12-23.) `kind = "wave"` with `grid_levels`, `step_bps`, `inner_steps`,
  `refill_threshold`, `chase` and `chase_to_avg` under `params`: the `Wave`
  variant of `RampageStrategy` has none of them, so the bot runs on defaults.
- **`compare` misreads live configs.** (2026-12-23.) `live_config_to_args` turns
  `-` into `_` and turns back only `flat-mm`, so a multi-word name such as
  `static-grid` selects no preset. It maps params for `wave` and `flat_mm` only,
  and looks for `[bot.static_grid]` where the file has `[bot.sg]` (the same for
  `lg`), so other params are dropped without a word. Found by reading.
- **`compare` cannot autodetect spot filters.** (2026-12-23.)
  `autodetect_filters` reads `notional`; the spot `NOTIONAL` filter names it
  `minNotional`. It then falls back to a zero minimum. Backtest only. Found by
  reading.
- **Stale backtest docs and scripts.** (2026-12-23.) The four `scripts/*.sh`
  call `backtest` or `backtest_rsi_mr`, which do not exist. BACKTEST.md
  documents a `backtest` binary and `record_binance` under `tikr-backtest` (it
  is in `tikr-record`). Doc comments in `compare.rs` name
  `--no-autodetect-filters`; the flag is `--autodetect-filters false`.
- **`bagboy` can panic on its symbol.** (2026-12-23.) `split_symbol_assets`
  slices by byte, so a non-ASCII `symbol` panics. No real symbol does that, so
  it is all but unreachable.

## CI

- **Let CI deny cargo's own warnings again.** (2026-12-14.)
  `.github/workflows/ci.yml` sets `CARGO_BUILD_WARNINGS: warn` because
  `rust-checks` sets `deny`, and the same default in `rust-setup` made two
  cargo-level warnings fatal on a branch CI run:
  - `tikr-hyperliquid` is reported unused in `crates/tikr-paper/Cargo.toml`. It
    is used by `crates/tikr-paper/tests/smoke.rs`, not by `src/`, so the fix is
    to move it to `[dev-dependencies]`, not to remove it.
  - A future-incompatibility notice for `proc-macro-error2` 2.0.1. The update
    removed that crate: `Cargo.lock` has no `proc-macro-error2` now, and
    `alloy-sol-macro` uses `proc-macro-error3` 3.0.1. Whether
    `proc-macro-error3` or anything else raises a notice is unknown; only a CI
    run with the opt-out removed can tell.

  Drop the variable once the first is done and a run without it is clean. Not
  verified: whether anything else would trip `deny`, since no run has had it on
  past those two.

- **Make `CI result` the required check on `main`.** (2026-12-14.) The `main`
  ruleset only blocks deletion and non-fast-forward pushes (read with `gh api`,
  2026-12-22), and there is no classic branch protection. Then close phase 01:
  delete `docs/plan/01-shared-ci-actions.md` and mark its line in
  `docs/plan/00-index.md` done.
- **Release jobs are deliberately not migrated.** tikr has never released and
  publishes nothing, so `ci.yml` has no preflight, release, publish or rehearsal
  job. Add them only when a first release is planned.

- **Add cargo-audit to CI.** (2026-11-28.) The owner wants every kryptic-sh repo
  we own to run both cargo-deny and cargo-audit in CI. This one runs cargo-deny
  (the `linux` job of `.github/workflows/ci.yml`, and `cron.yml`) but not
  cargo-audit. Turning it on is `audit: 'true'` on that job's `rust-checks`
  step, which runs plain `cargo audit` and fails only on vulnerabilities
  (unmaintained and yanked crates are warnings). cargo-audit does not read
  `deny.toml`, so RUSTSEC-2025-0003, RUSTSEC-2026-0387 and RUSTSEC-2026-0620
  need the same ignores, with their reasons, in a `.cargo/audit.toml` first, or
  the job goes red. Not run yet, so whether it reports others is unknown.

## Dependencies

- **Decide whether Dependabot opens cargo bump PRs.** (2026-12-14.) **Needs the
  owner's call; `.github/dependabot.yml` leaves the cargo ecosystem out until
  then.** It has only the `github-actions` ecosystem, so workflow action pins
  get bump PRs and the lockfile does not: dependency updates happen only by
  hand. lyr's `dependabot.yml` has a weekly `cargo` entry with patch and minor
  groups. The trade-off is a steady stream of PRs against a trading bot's
  dependencies, each needing review, versus advisories and new releases waiting
  until someone runs an update.

- **A newer polars might drop the remaining chrono dependency.** (2026-12-22.)
  RUSTSEC-2026-0543 marks chrono unmaintained and `deny.toml` ignores it. tikr's
  own crates no longer use it; `cargo tree --offline -i chrono` shows the only
  path is `polars-arrow` 0.43.1 under `polars` 0.43.1 (`tikr-backtest` and
  `tikr-record`). Not checked: whether a newer polars still depends on chrono.
  - **Done when:** no chrono in the built graph and the ignore is removed.

- **Move tikr-binance to ed25519-dalek 3.** (2026-12-14.) `deny.toml` ignores
  RUSTSEC-2026-0620: `curve25519-dalek` 4.1.3 has a wrong scalar multiplication
  in its AVX-512 backend, patched only in 5.1.0 or later. The only path is
  `curve25519-dalek` 4.1.3 ← `ed25519-dalek` 2.2.0 ← `tikr-binance` (checked
  with `cargo tree --locked -i curve25519-dalek`). 4.1.3 compiles that backend
  only on a nightly rustc (its `build.rs` sets `--cfg nightly`); tikr's own and
  CI builds use stable (`rust-toolchain.toml`), so they never include it; only a
  nightly rustc, or stable with both `RUSTC_BOOTSTRAP=1` and `--cfg nightly`,
  compiles it in (`--cfg nightly` alone fails to build on stable). The owner
  decided to ignore it now and upgrade later.
  - **Why:** the fix is in tikr's own hands, unlike the other ignores, which
    wait on upstream: move to `ed25519-dalek` 3 with `curve25519-dalek` resolved
    to 5.1.0 or later. `ed25519-dalek` 3.0.0 requires `^5.0.0`, and 5.0.0 is
    still affected (patched in 5.1.0), so the lockfile must resolve 5.1.0+.
  - **Unblocks:** dropping the RUSTSEC-2026-0620 ignore from `deny.toml`.
  - **Not checked:** the `ed25519-dalek` 3 API changes against `tikr-binance`'s
    signing code.
  - **Done when:** no `curve25519-dalek` below 5.1.0 in `Cargo.lock`, and the
    ignore is removed from `deny.toml`.

- **`deny.toml` ignores RUSTSEC-2026-0387 for now.** `crypto-bigint` 0.5 could
  branch on secret values in subtraction, division and Montgomery
  multiplication, and only 0.7.6+ is fixed. tikr reaches it through
  `alloy-signer-local` (the Hyperliquid signer in `tikr-hyperliquid`) →
  `alloy-signer` → `k256` 0.13 → `elliptic-curve` 0.13, and the latest
  `alloy-signer`, 2.8.0 (checked 2026-12-14), still requires `k256` ^0.13. Not
  analysed: which of the affected operations k256 0.13 signing actually reaches.
  Once an alloy release moves to `k256` 0.14, bump alloy and drop the ignore.

- **The lockfile update made two changes worth knowing.** (2026-12-14.)
  - `generic-array` went from 0.14.9 to 0.14.7: a downgrade, because
    `crypto-common` 0.1.7 pins `=0.14.7`.
  - `zstd-sys` 2.2.0 bundles libzstd 1.6.0 (it was 1.5.7) under
    `polars-parquet`. It is expected to be compatible, since the zstd frame
    format is stable, but that was not verified; replay a recording or a
    backtest to sanity-check it.
- **`run_spot` and `run_live` panic at their first `wss://` connect.**
  (2026-12-15.) rustls is built with both the `aws_lc_rs` and `ring` providers
  (the first from tikr's own manifests, the second from reqwest's `rustls-tls`),
  and with both on, `ClientConfig::builder()` panics unless a process default is
  installed. The `tikr` and `tikr-record` binaries install aws-lc-rs first thing
  in `main`. The examples `tikr-binance/examples/run_spot.rs` and
  `tikr-hyperliquid/examples/run_live.rs` install nothing, and tokio-tungstenite
  builds its TLS config that way on each connect. `run_spot` always panics;
  `run_live` only in a workspace or `--all-targets` build. This predates the
  aws-lc-rs switch: the old dev-dependency already turned `aws_lc_rs` on. Fix:
  call `rustls::crypto::aws_lc_rs::default_provider().install_default()` at the
  top of each example's `main`. Found by review, not run.
- **Unused `rustls` dev-dependencies in tikr-binance and tikr-bybit.**
  (2026-12-15.) Neither crate's code names `rustls`; the dev-dependency only
  sets provider features. Removing it changes which providers those crates' test
  builds compile in, so check the examples above first.
