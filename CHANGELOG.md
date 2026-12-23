# Changelog

All notable changes to this project will be documented in this file. Follows
[Keep a Changelog](https://keepachangelog.com/) and
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Breaking

- `tikr_binance::load_credentials_from_env`, `load_credentials_from_file` and
  `load_key_material_from_env` return the new `CredentialError` in place of a
  `String`.
- `FillSim::unmark_manager` is removed. A manager order's mark is now kept after
  the order is gone, and the oldest marks are forgotten.
- `tikr_venue::QuoteIntent` has a new field, `reduce_only`. Every place that
  builds one must set it: `true` for a close or exit, `false` for an order that
  may open a position.
- `tikr_paper::RunnerConfig` has a new field, `own_orders`, where a live runner
  keeps the orders that add exposure. The runner cancels nothing as it ends:
  call `OwnOrders::cancel` once the bot has stopped.
- `VenueError` has a new variant, `ReduceOnlyRejected`. An exhaustive `match`
  needs an arm for it. Binance error `-2022` now returns it; it was `Rejected`,
  wrongly labelled a duplicate `clientOrderId`.
- The write functions that skipped the mainnet gate are no longer public: in
  `tikr_binance::futs` and `spot` every one that places, amends or cancels an
  order, sets the leverage or converts (with `BatchOrderReq`,
  `convert_get_quote` and `ConvertQuote`), `WsOrderClient::place`, `modify` and
  `cancel`, and `tikr_mexc::spot::place_limit_order`, `cancel_order` and
  `cancel_all_orders`. Write through `BinanceClient` or `MexcClient`, which
  apply the gate.
- `tikr_paper::RunnerConfig` has a new field, `min_qty`. Set it to the venue's
  smallest order size. At zero, dust left by a close that no order can fill
  keeps new orders held back.
- `VenueError` has a new variant, `Unknown`: nobody knows whether the venue
  carried the request out. An exhaustive `match` needs an arm for it, and it
  must not be read as refused. The Binance and Hyperliquid adapters return it
  for a request with no response, a 5xx or 408, an answer that does not say what
  happened, and Binance errors `-1000`, `-1001`, `-1006` and `-1007`. These were
  `Network`, `Rejected` or `Internal`.
- The default `Venue::batch_quote`, `batch_cancel` and `batch_requote` stop at
  the first `RateLimited` answer and give it for every leg not sent. An adapter
  that relied on each leg being tried sees fewer calls.
- `Venue::requote` returns no id, so an implementor must keep `id` naming any
  order it places for it, and must place nothing for an order it finds gone and
  answer `VenueError::UnknownQuote`: the live runner then forgets the order and
  reads the position. The Binance and Hyperliquid adapters do both.
- `FillSim::reconcile_quotes_for` takes when the listing was asked for, a
  `tokio::time::Instant`: an order of a live mirror that no listing has had is
  not dropped if the venue accepted it too late to be in that one.
- `Venue::requote` takes a third argument, `filled`: what has filled of the
  order as far as the caller's position accounts for it, or `None` if the caller
  does not know. `Venue::batch_requote` takes
  `(QuoteId, QuoteIntent, Option<Size>)`. A venue whose amend counts the filled
  part adds it to `intent.size`.
- `Venue::market_close` returns the `QuoteId` that the close's fills carry, not
  `()`.
- `tikr_strategy::Strategy` has a new method, `on_position_changed`, with no
  default. The live runner calls it, instead of `on_event`, for a fill of its
  own take-profit or bagger order: bring anything sized to the position up to
  date there, and return nothing if there is nothing.
- `tikr_paper::RunnerConfig::max_position_rx` carries the new
  `tikr_paper::PositionCap` in place of a `Decimal`. A live runner sends no
  order that adds exposure while it says `Unread`, or a `Limit` of zero, which
  no longer turns the cap off there.
- `tikr_paper::bagger::GuardInput::balance` is an `Option`, `None` while the
  balance is not known.
- `tikr_binance::futs::get_all_balances` takes the margin asset of the wallet,
  whose row must be readable. Another row that is not is left out.

### Added

- `FillSim::fill_resting` takes a partial fill off an order of a live mirror,
  and `FillSim::drop_filled` drops one those fills were for once the venue says
  it is done.
- `tikr_venue::BatchLimit`, which an adapter's own batch methods use to end at a
  rate limit.
- `tikr_paper::close_at_market`, a `market_close` that clears the way when the
  venue refuses it and reports what it cancelled and the close's id.
- `tikr_paper::OwnOrders`, which cancels by id what a stopped bot left that adds
  exposure, within `CANCEL_BUDGET`, and tells what may still be open.
  `tikr_binance::BinanceClient` and `BinanceKeyMaterial` are now `Clone`, and a
  clone of the client can cancel what the original placed.
- `tikr_binance::BinanceClient::min_qty`, the smallest order size of a symbol.
- `tikr_binance::BinanceClient::convert`, the futures convert behind the mainnet
  gate, `BinanceClient::for_account`, a client for `convert` and `cancel_all`
  that places no order, and `BinanceEnv::check_write_gate`.
- `tikr_strategy::Strategy::resting_exit`, the exit for a position, asked for by
  the live runner after it has cancelled its orders. It defaults to `None`.
- `Venue::order_status` looks an order up by the client id it was sent with
  (`ClientId`), and answers an `OrderState`. Binance futures and Hyperliquid
  implement it; the default refuses. `VenueError::with_client_id` names the
  order of an `Unknown` placement.
- `FillSim::heard_filled` tells what has filled of a mirrored order by its
  fills, across its replaces, and `FillSim::forget_filled` and
  `forget_filled_for` say that some may be missing.
- `FillSim::is_filled_whole` tells whether fills make up an order's size, and
  `FillSim::is_manager` whether an order is one of the runner's own.

### Changed

- `FillSim::drop_quotes_for`, and a cancel-all the sim carries out, now drop the
  orders marked with `mark_manager` too, and only the latest such marks are
  kept. Paper and backtest runs mark none.
- A `FillSim` in live-mirror mode applies none of its gates:
  `enqueue_place_with_id` puts a resting order in the mirror at once, in the
  stead of any with the same id, and `reconcile_quotes_for` also takes the
  listed size, and a price that changed between two listings. Paper and backtest
  runs are unchanged.
- `spread-scalp` sizes the exit it rests in a book too tight to quote to one
  chunk capped at the position, as its other exits are. Default `spread-scalp`
  paper and backtest runs change, `close_side_always_quotes` being on by default
  in `apps/tikr` and `compare`: that exit could fill past the position. A live
  bot already sent no more than the position.
- Hyperliquid reconciliation now filters account fills by symbol, keeps
  individual fills partial until open-order reconciliation confirms completion,
  aborts requotes on ambiguous cancellation failures, and closes positions with
  reduce-only IOC orders.
- `FillSim::live_quotes_for`, `live_quotes_into`, `all_live_quotes_for` and
  `open_quotes` return the `reduce_only` flag of a resting order; they returned
  `false` for every one. Matching does not read it.
- `Venue::market_close` now reports unsupported adapters instead of submitting a
  zero-priced quote.
- Bagboy persists cumulative base and quote acquisition totals under its session
  state directory, restores them across restarts, and disables placements when
  state cannot be read or written.
- The root `run` launcher now starts the supported `tikr` application from
  configuration files and stores logs in an atomically created owner-only
  directory.
- The `tikr` and `tikr-record` binaries now install the `aws-lc-rs` rustls
  crypto provider at startup instead of the deprecated `ring` provider. Hybrid
  post-quantum key exchange (X25519MLKEM768) is offered first; whether it is
  used depends on the exchange's servers. `tikr-paper`'s compare binary still
  uses `ring`, through reqwest's fallback.
- `tikr-record` now takes its output file name stamp (`YYYYMMDD_HHMMSS`, UTC)
  from `jiff` instead of `chrono`, which RUSTSEC-2026-0543 marks unmaintained.
  File names are unchanged. chrono remains in the build through `polars-arrow`,
  so the `deny.toml` ignore stays.

### Fixed

- The `run_spot` and Hyperliquid `run_live` examples panicked at their first
  `wss://` connect, `run_live` only in a workspace or `--all-targets` build.
  Both now install the `aws-lc-rs` rustls provider, and log at info while
  `RUST_LOG` is unset.
- Secrets could reach the log. A request that got no answer logged its URL,
  which held the signature of a signed Binance or MEXC request (`bagboy`), and
  for a failed listenKey keepalive the whole listen key, which reads the
  account's orders and fills. Every start of the futures user stream logged the
  key's first characters, and `RUST_LOG=trace` the whole key, the API key and
  logon signatures. A failed alert webhook logged its URL. A wrong value of
  `TIKR_BINANCE_*_KEY_TYPE` or `*_PRIVATE_KEY_PATH` was repeated in the error,
  and a venue's reply could be quoted with what the request had sent. Old log
  files may hold any of these: delete them, or keep them private. Stopping every
  bot for over an hour lets a logged listen key expire. A webhook URL, or a key
  put into the wrong variable, does not expire: replace it if an old log was
  shared.
- A bot could trade with no position cap: from its start until the first account
  poll with `order_balance_pct = "0"` or on a USDC account, for as long as the
  polls failed, and again once the wallet read empty. A flat bot now shows
  "waiting for account" and places nothing until a poll has read the balances. A
  bot with a position starts at once, so that its exits and stops go out, and
  adds nothing until then. An empty wallet allows no order that adds exposure,
  with `max_position_pct = "0"` and a strategy's own `max_position_usdt` too,
  and is logged as an error. Such a wallet, or a reply with no rows, changes
  only that cap: the bot count, the order size and the dashboard keep the last
  figures. A figure of the margin asset that cannot be read now fails the poll
  instead of counting as zero; another asset whose balance cannot be read is
  left out with a warning. An account that holds no priced funds, only assets
  with no `{ASSET}USDT` ticker, is never read, so its flat bots wait for good;
  the warning names the assets.
- The bagger measured against a wallet of zero until the first account poll, on
  a bot with a position: `size_gate_pct` armed every bag, `cap_pct` trimmed all
  of it and `sl_pct` closed it, and the equity and lock baselines were taken
  from unrealized P&L alone. Those mechanisms now wait until the wallet has been
  read.
- On `futures-mainnet` without `TIKR_BINANCE_ENABLE_MAINNET=1`, `--clear` still
  cancelled every open order, leaving the positions, which it could not close,
  without their resting exits, and the BNB auto-refill still converted funds.
  `--clear` is now refused there before anything is cancelled or deleted, and
  the refill stays off and says so. To use either on mainnet, set the variable.
  The convert requests now time out after 15 seconds.
- `--clear --check` deleted the session data, `bagboy`'s totals with it, so its
  hard cap started again. `--check` now exits before anything is deleted. A
  `--clear` run that stops over a bad setting or a missing credential now keeps
  the data too.
- A respawned `--clear` bot closed its symbol's position again, and a bot whose
  position could not be closed or read started as if it were flat. Only a
  symbol's first bot is cleared now, and every bot starts from the position the
  venue holds. One whose position cannot be read is not started, and is tried
  again; the log says why.
- A bot start that failed after its fill stream had opened left the stream's two
  tasks each spinning on a CPU core until `tikr` exited.
- An error of a Binance futures request that could not be sent no longer holds
  the signed URL.
- Stopping a live bot now cancels the orders it placed that add exposure, which
  stayed on the book to fill with no bot running. This holds for `q`, Ctrl-C,
  SIGTERM (which used to kill `tikr` outright), a bot that ends or panics, one
  aborted for not stopping in time, and rampage's bots. Reduce-only exits stay,
  as do orders made by hand. Grid and `wave` quotes are not reduce-only, so
  those bots keep no order: `tikr` names each position left without an exit, and
  each order that may still be open. A second signal exits at once, and a
  terminal that is gone no longer ends the stop part way. See "Stopping the
  bots" in README.md. A killed process still cancels nothing.
- `bagboy` now cancels its resting buys when it stops, and counts at start what
  filled while it was off, which its hard cap did not see. It prices such fills
  at the last bid it saved, and counts any other gain of the base balance in
  that time as a fill. A state file from an earlier version holds no balance, so
  the first start counts nothing.
- After a sale or a withdrawal of the base asset, `bagboy` did not count its
  buys until the balance passed its old height, so it could pass its hard cap. A
  lower balance is now counted from once a second reading bears it out.
- A MEXC balance figure that could not be read was taken as zero; it is now an
  error. A cancel of an order that is gone is a success also when MEXC says so
  with HTTP 400.
- `bagboy` no longer saves over a state file it cannot read, which gave the next
  start a fresh budget.
- MEXC requests had no timeout, so one with no answer hung `bagboy`. They now
  time out.
- A live bot's bagger now has one order out at a time, and a full flatten takes
  the resting grid off the book. In maker mode each trigger placed another
  reduce-only order beside the last, and a full flatten left the grid to fill
  the bag again. The order is now cancelled before it is replaced, a trim counts
  as made once its size has filled instead of when it is sent, what a part
  filled one left is offered again, and one refused, cancelled or unanswered is
  sent again later. The bagger's order and the take-profit together offer no
  more than the position. A full flatten cancels every order first, as paper
  runs drop them, and sends no new order or resting exit of the strategy until
  the position is flat or the trigger is gone, when a maker order of it is
  cancelled; stops still go out. A full flatten that is refused or fails lets
  them go until the next try. An average take-profit the market has passed was
  refused as post-only try after try: it now rests at the ask (the bid for a
  short) and follows it. A taker flatten does not wait for a cancel, also one
  that was rate limited; a maker one does. A trim gives way to a resting exit
  that waits to be sent. A restart still forgets what had filled of a trim.
  Nothing needs setting; paper and backtest runs are unchanged.
- A live bot no longer takes a fill of its take-profit or of a bagger order for
  one of its strategy's own. Such a fill made `rsi-mr` forget its position, so
  what was left had no stop and no timeout; `ladder-reentry`, `layered-grid` and
  `simple-gap` placed new orders off it, `static-grid` could rebuild its grid,
  and `spread-scalp` placed a second order beside the one it rested. The
  strategy is now told of the position left alone, after partial fills too, and
  `rsi-mr` and `micro-mean-reversion` place their exit again at that size,
  cancelling the old one. A market close that got no answer, and an order placed
  by hand, are still taken for the strategy's own, but `rsi-mr` now ends its
  position on a filled sell only once less than one step is left: what remains
  keeps its stop and timeout, with an exit of its size. Nothing needs setting;
  paper and backtest runs change only for `rsi-mr`, where a filled sell leaves a
  step or more.
- A live bot with `take_profit_pct` above zero now places its take-profit again
  after a cancel-all. The order sweep, a strategy's cancel-all and a market
  close clearing its side cancelled it on the venue, and the bot took it for
  filled and placed no other for that position. It now goes by the fill reports
  and the venue's position, one more read each time the order leaves the book,
  and places the next one for what the earlier ones did not sell; so does a
  re-pegged one that had filled in part, and one the venue dropped by itself.
  None is placed beside a close that is being retried, and it gives way to a
  resting exit that waits to be sent: a resting one is cancelled, and it comes
  back once no exit waits, so an exit the venue goes on refusing keeps the
  take-profit off too: the log reports it as an error. A refused take-profit is
  sent again less and less often. A restart still forgets that a take-profit
  filled, and places one for half of what is left. Nothing needs setting; paper
  and backtest runs are unchanged.
- A Binance futures amend of a partly filled order now rests the size asked for.
  It sent that size as the order's whole size, filled part included, so the
  order rested less, which could leave part of a position without an exit, and
  was cancelled when the size was not above the filled part. The amend now adds
  what the bot has heard has filled or, where it cannot tell, what the list of
  open orders says, one more request for such a batch; when that fails the order
  is left as it was and tried again after a growing wait. An amend that takes
  its order off the book is reported as the order gone. Of the live strategies
  `flat-mm` amends: it now tops a partly filled order back up to its full size,
  as paper runs do. If you ran it, check that the resting exits cover the
  positions.
- A live bot's record of its resting orders now agrees with the venue better, so
  it is less likely to quote beside an order it holds, or to count one that is
  smaller or gone. The record applied the paper run's checks to orders the venue
  had already accepted, and left out one that would cross the last book seen, or
  one past Binance's order limit. A partial fill did not shrink an order, and
  the 30 s reconciliation compared ids only. Now an accepted order or replace is
  recorded at once, a partial fill takes its size off, and the reconciliation
  takes the venue's size and a changed price, without dropping an order accepted
  too recently to be listed. On Hyperliquid and Binance spot, a replace that
  finds its order gone, which usually means filled, now places nothing, as on
  Binance futures. A strategy that compares sizes now sees a partly filled order
  as smaller, as in paper runs: `spread-scalp` cancels the rest and places its
  full size again, so more can fill than before; `flat-mm` and `keel` amend it.
  Nothing needs setting; keeping the record changes no paper or backtest run.
- A rate limit now stops a live bot's orders and cancels instead of drawing
  more, which could lengthen a ban; its position and order reads still go out.
  The Binance adapter sends no further chunk of a batch after a limited request
  or order, and amends a batch order by order only when the request was refused.
  The bagger, the take-profit and the order sweep wait for the limit to pass,
  and a limit that a bagger or take-profit order meets holds the bot's other
  orders back.
- A WebSocket order answered with an IP ban (status 418) waits as long as one
  over REST, not one second.
- A Binance futures amend that finds its order gone, which usually means filled,
  no longer places a new order, so the position does not grow by it. The runner
  forgets the order, adds nothing until it has read the position, and then sends
  an exit that was being amended again if none rests.
- On Hyperliquid and Binance spot a replaced order can be cancelled by the id it
  had. The new order rested unnamed: the cancel answered `Ok` and the bot forgot
  it. Binance spot also placed the new order when the cancel of the old one
  failed, leaving two. Check the venue for stray orders if you ran either. Paper
  and backtest runs are unchanged.
- A live position no longer loses its exit to the 30 s order sweep or a restart.
  The sweep cancelled every order of `ladder-reentry` (at its first pass), of
  `simple-gap` (after a fill) and of `micro-mean-reversion` with
  `max_open_entries` above 1, then put the cancelled orders back into the
  runner's copy of the book. It is now off for `simple-gap` and
  `ladder-reentry`, and its limit follows `max_open_entries` for
  `micro-mean-reversion`. After a start, a sweep or a flatten that had to cancel
  orders, `ladder-reentry`, `micro-mean-reversion`, `rsi-mr`, `liq-fade` and
  `hydra` price a reduce-only exit, sent when no order rests on its side.
  `rsi-mr` and `liq-fade` also take that position in as their own: their stops
  and time-stops, which close at market, apply to it from then on, and they open
  nothing on top of it (`rsi-mr` takes in longs only, and enters nothing until a
  short it finds is gone). `liq-fade`'s stop-loss can fire on the first book
  after a restart. Check the positions of a bot before restarting it. Paper and
  backtest runs are unchanged.
- Live trading no longer places new orders after a cancel failed. A failed
  `cancel_all` or `cancel` was only logged, so the old orders kept resting
  beside the new ones, and an old and a new exit could both fill and flip the
  position. Anyone running a live bot was affected. Orders that add exposure are
  now held back until the cancel succeeds, which is retried with backoff and
  waits out the venue's rate limit. The same happens when the startup
  reconciliation cannot list the open orders. A stop or other IOC close still
  goes out at once. A resting exit waits for the cancel, unless the venue lists
  no order on its side. Held orders are not kept across a restart, so check the
  position and open orders after stopping a bot whose log reports a failed
  cancel.
- Live trading no longer reads an order with no answer as not placed. After a
  timeout, a lost connection, a 5xx or a Binance `-1006` or `-1007`, the order
  could rest unseen and be placed again beside itself, and the supervisor's
  limit flatten was followed at once by a market close. Anyone running a live
  bot on Binance or Hyperliquid was affected. Such an order is now looked up by
  its client id, and no order that adds exposure goes out until it is settled.
  While the lookup goes unanswered too, it is repeated and new orders stay held.
  If the venue keeps answering it with an error, all orders of the symbol are
  cancelled and the resting exit is sent again. MEXC and Bybit behave as before.
  Hyperliquid needs `user_address` for the lookup; nothing else needs setting.
  Check the open orders of a bot stopped just after such a failure.
- Live trading no longer drops an exit that did not get to the venue's book.
  `simple-gap` and `ladder-reentry` send their exits without the reduce-only
  flag, so one the venue rejected (often a post-only cross), or one kept back by
  a rate limit, a locked-out side, an unconfirmed cancel or an unanswered order,
  was lost and the position had no exit. Other strategies could lose a resting
  exit sent or requoted during a rate limit, or one whose requote the venue
  refused. Such an exit is now held and tried again with backoff, reduce-only
  and cut to the position. It is given up if any order rests on its side at the
  first try, even one smaller than the position (the runner's take-profit and
  bagger orders aside, which are cancelled for it), and is not tried again when
  that order goes: check the position's cover. An order without the flag does
  not replace a held exit that has it, but that exit too is given up once such
  an order is found resting. This covers every strategy's order without the flag
  on the side that reduces the position, so a grid can now show a reduce-only
  order the runner placed. Of several lost at once only the one nearest the
  market is held. Nothing needs setting; paper and backtest runs are unchanged.
- A Binance futures bot no longer takes a cancel it never sent for one that was
  made. The client forgot how to cancel an order that a list of open orders
  lacked, as one listed late does, and had no name for an order it had not
  placed; cancelling either answered `Ok` and left it resting. It now keeps the
  first and learns the second from the list, so such orders are cancelled, one
  of your own on the symbol included where the bot cancels it. Nothing needs
  setting.
- A take-profit whose cancel failed is no longer forgotten: the cancel is
  retried, and no new one is placed until it is confirmed.
- Hyperliquid requests that write now time out, instead of holding the runner
  for as long as the reply stays away.
- A close that fails or does not fill completely is sent again until the
  position is flat, and no order that adds exposure goes out meanwhile. It is
  given up when the strategy rests an exit for that side instead, or when what
  is left is under the venue's smallest order. A reduce-only order that failed
  or was refused is retried with backoff, however often the strategy repeats it;
  after a post-only rejection the wait does not grow.
- A requote the venue refused no longer changes the local record of the resting
  order.
- Closes and exits are now sent reduce-only, so the venue refuses one that would
  open or flip a position: stop, take-profit and timeout closes, resting exits
  and the supervisor's limit flatten. Such an order is no longer dropped by the
  side lockout or the minimum-notional filter, nor enlarged to the minimum
  notional.
- When Binance refuses a close as reduce-only while a position is left, the
  orders resting on the closing side are cancelled and the close is sent again.
  This includes market closes from the bagger, the flattens and `--clear`. A
  resting order of your own on that side of the symbol is cancelled with them.
- `micro-mean-reversion` took the side of its exit from the fill. After a partly
  filled exit it sent an order that added to the position and left the rest with
  no exit. The exit now takes its side and size from the position, which also
  changes its size in paper and backtest runs.
- The Hyperliquid adapter sent every order post-only, so an IOC close never
  executed. IOC and GTC now go out as such; fill-or-kill is refused.
- Dependencies bumped for security advisories: `tokio` 1.54.1
  (RUSTSEC-2026-0386), `rustls` 0.23.46 (RUSTSEC-2026-0285, -0346, -0348,
  -0349), `rustls-webpki` 0.103.16 and `webpki-roots` 1.0.11 (RUSTSEC-2026-0381,
  -0382), `anyhow` 1.0.104 (RUSTSEC-2026-0190), `crossbeam-epoch` 0.9.21
  (RUSTSEC-2026-0204), `ruint` 1.21.1 (RUSTSEC-2026-0220), `zstd` 0.13.6
  (RUSTSEC-2026-0391), `zstd-safe` 7.4.2 (RUSTSEC-2026-0398, -0403), `url` 2.5.9
  (RUSTSEC-2026-0592) and `serde_json` 1.0.157 (RUSTSEC-2026-0649, -0650,
  -0659). RUSTSEC-2026-0387 (crypto-bigint 0.5, via alloy-signer) has no fixed
  release reachable through alloy yet and is ignored in `deny.toml` with the
  reason. RUSTSEC-2026-0620 (curve25519-dalek 4.1.3, via ed25519-dalek in
  tikr-binance) is ignored the same way: its AVX-512 backend is built only on
  nightly, and the fix needs ed25519-dalek 3 with curve25519-dalek 5.1.0 or
  later.
- MEXC order mutations now require `TIKR_MEXC_ENABLE_MAINNET=1`, and every REST
  endpoint preserves venue rate-limit cooldowns from HTTP 418/429 responses.
- Bybit order-book throttling now returns `VenueError::RateLimited` with
  `Retry-After` cooldowns and bounded non-success response context.
- Post-fill quote failures now record their failure timestamp so side lockouts
  expire after `SIDE_FAILS_RESET_AFTER`.
