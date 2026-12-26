//! The one path from strategy actions to a live venue.
//!
//! Both the market-event loop and the post-fill refill go through
//! [`LiveDispatch::dispatch`], so a cancel the venue did not confirm holds back
//! new orders on either of them:
//!
//! - A failed or skipped cancel is owed and retried. While one is, while a
//!   close is held, while a placement is unanswered, or while the position cap
//!   is unread or zero, no order that can add exposure goes out.
//! - A reduce-only close (IOC or FOK) goes out anyway.
//! - A reduce-only resting exit waits for the cancel.
//! - A resting exit that the venue does not take, or that is kept back, is held
//!   and tried again, with the reduce-only flag or without.
//!
//! Exits that have to be tried again are in [`crate::held_exit`], placements the
//! venue did not answer for in [`crate::unknown`].

use std::collections::HashMap;
use std::time::Duration;

use tikr_backtest::fill_sim::FillSim;
use tikr_core::{
    Decimal,
    Side,
    Size,
    Snapshot,
    Symbol,
    Timestamp,
};
use tikr_strategy::Action;
use tikr_venue::{
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tokio::time::Instant;
use tracing::{
    debug,
    info,
    warn,
};

use crate::exit_due::ExitDue;
use crate::held_exit::{
    HeldExits,
    Standing,
    is_close,
    keep_nearest,
    reducing_side,
    rests_against,
};
use crate::own_orders::{
    Dropped,
    Order,
    OwnOrders,
};
use crate::position_cap::PositionCap;
use crate::unknown::{
    Origin,
    UnknownOrders,
};

/// Max consecutive venue rejections per side before switching to single-sided quoting.
/// When one side hits this threshold, that side is skipped in subsequent quote rounds
/// until either (a) a fill on this symbol arrives, (b) a `CancelAll` action
/// is dispatched, or (c) `SIDE_FAILS_RESET_AFTER` elapses since the most
/// recent rejection. The time-based recovery exists because the original
/// reset triggers don't fire when the position is capped + the close-side
/// itself is what's blocked — without it, a brief burst of `-5022` cross
/// rejections during a fast move can strand the position for hours.
/// Reduce-only orders are never skipped, and the exit of one skipped without the
/// flag is held (see [`crate::held_exit`]).
pub(crate) const MAX_FAILS_PER_SIDE: u32 = 3;

/// Time after which a side-lockout auto-recovers even without a fill or
/// `CancelAll`. Picked to be long enough that a continuing burst of
/// rejections still produces back-pressure (each new rejection re-stamps
/// the timestamp), but short enough that a transient venue hiccup doesn't
/// strand a position.
pub(crate) const SIDE_FAILS_RESET_AFTER: Duration = Duration::from_secs(10);

/// First wait before a failed cancel or a held exit is tried again.
pub(crate) const RETRY_FIRST: Duration = Duration::from_secs(1);

/// The wait doubles on every try, up to this.
pub(crate) const RETRY_MAX: Duration = Duration::from_secs(30);

/// When to try something again.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Backoff {
    at: Instant,
    delay: Duration,
}

impl Backoff {
    /// Due at once.
    pub(crate) fn now() -> Self {
        Self {
            at: Instant::now(),
            delay: RETRY_FIRST,
        }
    }

    /// Due after `delay`.
    pub(crate) fn after(delay: Duration) -> Self {
        Self {
            at: Instant::now() + delay,
            delay,
        }
    }

    pub(crate) fn due(&self) -> bool {
        self.at <= Instant::now()
    }

    /// Whether the delay has grown to [`RETRY_MAX`].
    pub(crate) fn longest(&self) -> bool {
        self.delay >= RETRY_MAX
    }

    /// Count a try: not due again until the current delay has passed.
    pub(crate) fn arm(&mut self) {
        self.at = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(RETRY_MAX);
    }
}

/// What the runner knows about the market when it dispatches.
pub(crate) struct Market<'a> {
    pub(crate) symbol: &'a Symbol,
    /// Signed position size, as the tracker has it.
    pub(crate) position: Decimal,
    pub(crate) book: &'a Snapshot,
    pub(crate) ts: Timestamp,
    /// Orders that add exposure under this notional are not sent.
    pub(crate) min_notional: Decimal,
    /// The venue's smallest order size; `0` if unknown. No close is sent for a
    /// position under it.
    pub(crate) min_qty: Decimal,
}

/// Cancels the venue has not confirmed.
struct OwedCancels {
    all: bool,
    ids: Vec<QuoteId>,
    retry: Backoff,
}

/// Live dispatch state of one symbol's runner.
pub(crate) struct LiveDispatch {
    /// Consecutive rejections per side, `(bid, ask)`, keyed by base asset.
    pub(crate) side_fails: HashMap<String, (u32, u32)>,
    pub(crate) side_fails_last: HashMap<String, Instant>,
    /// Until then the venue asked for no more requests.
    pub(crate) rate_limited_until: Option<Instant>,
    owed: OwedCancels,
    /// An order may have been placed since the last confirmed cancel-all.
    pub(crate) sent_since_cancel_all: bool,
    pub(crate) exits: HeldExits,
    pub(crate) unknown: UnknownOrders,
    pub(crate) exit_due: ExitDue,
    /// The bagger is emptying the bag: the strategy gets no new order and no
    /// resting exit out until it is flat ([`crate::bagger_order`]).
    pub(crate) flattening: bool,
    /// The account's cap on the position. While it is unread or zero, no order
    /// that adds exposure goes out.
    pub(crate) cap: PositionCap,
    /// Orders whose replace the venue never got, and when each is tried again.
    requote_waits: HashMap<QuoteId, Backoff>,
    /// Those the runner placed or replaced that add exposure.
    pub(crate) adding: HashMap<QuoteId, Order>,
    /// Those of them gone from the mirror, in case they are listed again.
    pub(crate) dropped: Dropped,
    /// Where they are told to whoever stops the bot.
    pub(crate) own: OwnOrders,
}

impl LiveDispatch {
    pub(crate) fn new() -> Self {
        Self {
            side_fails: HashMap::new(),
            side_fails_last: HashMap::new(),
            rate_limited_until: None,
            owed: OwedCancels {
                all: false,
                ids: Vec::new(),
                retry: Backoff::now(),
            },
            sent_since_cancel_all: true,
            exits: HeldExits::default(),
            unknown: UnknownOrders::default(),
            exit_due: ExitDue::default(),
            flattening: false,
            cap: PositionCap::Off,
            requote_waits: HashMap::new(),
            adding: HashMap::new(),
            dropped: Dropped::default(),
            own: OwnOrders::default(),
        }
    }

    pub(crate) fn cooling(&self) -> bool {
        self.rate_limited_until
            .is_some_and(|until| until > Instant::now())
    }

    /// Start the cooldown if `error` is the venue's rate limit. A shorter one
    /// does not cut a running cooldown.
    pub(crate) fn note_rate_limit(&mut self, error: &VenueError) {
        if let VenueError::RateLimited { retry_after_ms } = error {
            let until = Instant::now() + Duration::from_millis(*retry_after_ms);
            self.rate_limited_until = self.rate_limited_until.max(Some(until));
        }
    }

    /// True while a cancel is unconfirmed: orders may rest that the runner
    /// meant to remove.
    pub(crate) fn owes_cancel(&self) -> bool {
        self.owed.all || !self.owed.ids.is_empty()
    }

    /// True while a whole-symbol cancel is unconfirmed: it will also remove
    /// whatever is placed now.
    pub(crate) fn owes_cancel_all(&self) -> bool {
        self.owed.all
    }

    /// The orders whose cancel is unconfirmed.
    pub(crate) fn owed_ids(&self) -> &[QuoteId] {
        &self.owed.ids
    }

    /// A whole-symbol cancel failed or could not be sent.
    pub(crate) fn owe_cancel_all(&mut self) {
        self.start_retry_clock();
        self.owed.all = true;
        self.unknown.cancelled_all();
    }

    /// A cancel of one order failed or could not be sent.
    pub(crate) fn owe_cancel(&mut self, id: QuoteId) {
        self.start_retry_clock();
        if !self.owed.ids.contains(&id) {
            self.owed.ids.push(id);
        }
    }

    /// Before the first cancel is owed: try it after one delay, or as soon as
    /// a cooldown that kept it from being sent ends.
    fn start_retry_clock(&mut self) {
        if !self.owes_cancel() {
            self.owed.retry = Backoff::now();
            if !self.cooling() {
                self.owed.retry.arm();
            }
        }
    }

    /// Send `actions` to the venue, then whatever is still owed to it. Call it
    /// with no actions to do only the latter.
    pub(crate) async fn dispatch<V: Venue>(
        &mut self,
        actions: Vec<Action>,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        let key = market.symbol.base.0.as_ref();
        // Time-based lockout recovery: a brief burst of `-5022` cross
        // rejections must not lock a side when neither a fill nor a
        // `CancelAll` can arrive.
        if self
            .side_fails_last
            .get(key)
            .is_some_and(|last| last.elapsed() >= SIDE_FAILS_RESET_AFTER)
        {
            self.side_fails.remove(key);
            self.side_fails_last.remove(key);
        }
        self.exits.observe(market.position, market.min_qty);
        let has_close = self.exits.take_in(&actions);
        // A cancel can be slow or limited: a due close goes ahead of it. One
        // the batch holds leaves with the batch, or it would go out twice, so
        // the owed cancels then follow the actions.
        if !has_close {
            self.retry_close(venue, fill_sim, market).await;
            self.retry_cancels(venue, fill_sim, market).await;
        }

        // Consecutive actions of one kind go out as one batch request, in the
        // order the strategy emitted them.
        let mut actions = actions.into_iter().peekable();
        while let Some(action) = actions.next() {
            match action {
                Action::Quote(intent) => {
                    let mut run = vec![intent];
                    while let Some(Action::Quote(next)) =
                        actions.next_if(|a| matches!(a, Action::Quote(_)))
                    {
                        run.push(next);
                    }
                    self.place(run, venue, fill_sim, market).await;
                }
                Action::Cancel(id) => {
                    let mut run = vec![id];
                    while let Some(Action::Cancel(next)) =
                        actions.next_if(|a| matches!(a, Action::Cancel(_)))
                    {
                        run.push(next);
                    }
                    self.cancel(run, venue, fill_sim).await;
                }
                Action::Requote { id, intent } => {
                    let mut run = vec![(id, intent)];
                    while let Some(Action::Requote { id, intent }) =
                        actions.next_if(|a| matches!(a, Action::Requote { .. }))
                    {
                        run.push((id, intent));
                    }
                    self.requote(run, venue, fill_sim, market).await;
                }
                // Nothing of the strategy's rests while the bagger empties
                // the bag, and this would take its order.
                Action::CancelAll if self.flattening => self.exits.maker.withdraw(),
                Action::CancelAll => self.cancel_all(venue, fill_sim, market).await,
                Action::NoOp => {}
            }
        }

        self.retry_close(venue, fill_sim, market).await;
        if has_close {
            self.retry_cancels(venue, fill_sim, market).await;
        }
        self.retry_maker_exit(venue, fill_sim, market).await;
        // Last: a lookup only reads, and no close or cancel waits for one.
        self.look_up_unknown(venue, fill_sim, market).await;
        self.publish_own(fill_sim, market.symbol, market.position);
    }

    /// Why no order that adds exposure may go out now, if anything.
    fn exposure_withheld(&self, market: &Market<'_>) -> Option<&'static str> {
        if self.owes_cancel() {
            Some("cancel unconfirmed")
        } else if self.exits.close.live(market.position).is_some() {
            Some("close not yet filled")
        } else if self.unknown.withholds() {
            Some("order outcome unknown")
        } else if self.flattening {
            Some("bagger flattening the bag")
        } else {
            self.cap.withholds()
        }
    }

    pub(crate) async fn cancel_all<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        self.side_fails.remove(market.symbol.base.0.as_ref());
        self.unknown.cancelled_all();
        // The strategy starts over: what it wants resting follows this action.
        self.exits.maker.withdraw();
        if self.owed.all {
            return;
        }
        // A strategy that repeats `[CancelAll, close]` behind a close that
        // fails, or that dust keeps from going out, has nothing new to cancel.
        if !self.sent_since_cancel_all
            && (self.exits.close.standing() != Standing::Clear || self.exits.dust())
        {
            return;
        }
        if self.cooling() {
            self.owe_cancel_all();
            return;
        }
        let sent = Instant::now();
        match venue.cancel_all(market.symbol).await {
            Ok(()) | Err(VenueError::UnknownQuote) => {
                fill_sim.drop_quotes_for(market.symbol);
                self.owed.ids.clear();
                self.sent_since_cancel_all = false;
                self.unknown.cancel_all_confirmed(sent);
                self.unknown.cancels_confirmed();
            }
            Err(e) => {
                warn!(error = ?e, "live: venue.cancel_all failed — holding new orders until it succeeds");
                self.note_rate_limit(&e);
                self.owe_cancel_all();
            }
        }
    }

    pub(crate) async fn cancel<V: Venue>(
        &mut self,
        mut ids: Vec<QuoteId>,
        venue: &V,
        fill_sim: &mut FillSim,
    ) {
        ids.retain(|id| !self.owed.ids.contains(id));
        if self.cooling() {
            for id in ids {
                self.owe_cancel(id);
            }
            return;
        }
        if ids.is_empty() {
            return;
        }
        let results = venue.batch_cancel(ids.clone()).await;
        for (id, result) in ids.into_iter().zip(results) {
            match result {
                // Already gone: drop the mirror entry so it is never
                // cancelled again.
                Ok(()) | Err(VenueError::UnknownQuote) => fill_sim.drop_quote(id),
                Err(e) => {
                    warn!(error = ?e, "live: venue.cancel failed — holding new orders until it succeeds");
                    self.note_rate_limit(&e);
                    self.owe_cancel(id);
                }
            }
        }
    }

    async fn retry_cancels<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        if !self.owes_cancel() || self.cooling() || !self.owed.retry.due() {
            return;
        }
        self.owed.retry.arm();
        if self.owed.all {
            let sent = Instant::now();
            match venue.cancel_all(market.symbol).await {
                Ok(()) | Err(VenueError::UnknownQuote) => {
                    fill_sim.drop_quotes_for(market.symbol);
                    self.owed.all = false;
                    self.owed.ids.clear();
                    self.sent_since_cancel_all = false;
                    // Including any sent since the cancel-all was first owed.
                    self.unknown.cancel_all_confirmed(sent);
                }
                Err(e) => {
                    warn!(error = ?e, "live: venue.cancel_all failed again — new orders still held");
                    self.note_rate_limit(&e);
                }
            }
        } else {
            let ids = self.owed.ids.clone();
            let results = venue.batch_cancel(ids.clone()).await;
            for (id, result) in ids.into_iter().zip(results) {
                match result {
                    Ok(()) | Err(VenueError::UnknownQuote) => {
                        fill_sim.drop_quote(id);
                        self.owed.ids.retain(|owed| *owed != id);
                    }
                    Err(e) => {
                        warn!(error = ?e, "live: venue.cancel failed again — new orders still held");
                        self.note_rate_limit(&e);
                    }
                }
            }
        }
        if !self.owes_cancel() {
            info!("live: owed cancel confirmed — resuming new orders");
            self.unknown.cancels_confirmed();
            self.exits.maker.release();
        }
    }

    async fn requote<V: Venue>(
        &mut self,
        mut run: Vec<(QuoteId, QuoteIntent)>,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        if self.cooling() || self.flattening {
            self.hold_skipped(run.into_iter().map(|(_, intent)| intent), market);
            return;
        }
        if self.exposure_withheld(market).is_some() {
            let (exits, skipped): (Vec<_>, Vec<_>) =
                run.into_iter().partition(|(_, intent)| intent.reduce_only);
            self.hold_skipped(skipped.into_iter().map(|(_, intent)| intent), market);
            run = exits;
        }
        // Each leaves its order as it is: trying it again on every event would
        // only repeat the request and the warning.
        self.requote_waits.retain(|id, _| fill_sim.is_tracked(*id));
        run.retain(|(id, _)| self.requote_waits.get(id).is_none_or(Backoff::due));
        if run.is_empty() {
            return;
        }
        let filled: Vec<Option<Size>> = run
            .iter()
            .map(|(id, _)| fill_sim.heard_filled(*id))
            .collect();
        let sent = run
            .iter()
            .zip(&filled)
            .map(|((id, intent), filled)| {
                let intent = clamp_to_position(intent.clone(), market.position);
                (*id, intent, *filled)
            })
            .collect();
        self.sent_since_cancel_all = true;
        // Whatever becomes of the replace, the order under this id is the
        // runner's from here on: kept before the bot can be aborted.
        for (id, intent) in run.iter().filter(|(_, intent)| !intent.reduce_only) {
            self.adding.insert(*id, intent.into());
        }
        self.publish_own(fill_sim, market.symbol, market.position);
        let results = venue.batch_requote(sent).await;
        let mut refused = None;
        for (((id, intent), filled), result) in run.into_iter().zip(filled).zip(results) {
            if matches!(result, Err(VenueError::Network(_))) {
                let wait = self.requote_waits.entry(id).or_insert_with(Backoff::now);
                wait.arm();
            } else {
                self.requote_waits.remove(&id);
            }
            match result {
                Ok(()) => {
                    info!(
                        side = ?intent.side,
                        price = %intent.price.0,
                        size = %intent.size.0,
                        old_id = ?id,
                        "live: order requoted"
                    );
                    // This exit supersedes a held one, unless a cancel-all
                    // still owed will remove it.
                    if !self.owes_cancel_all()
                        && rests_against(&intent, market.position)
                        && !self.exits.maker.outranks(&intent)
                    {
                        self.exits.maker.clear();
                    }
                    // The venue keeps the id for the replacement.
                    fill_sim.enqueue_place_with_id(intent, market.ts, id);
                    if filled.is_none() {
                        fill_sim.forget_filled(id);
                    }
                }
                Err(e) => {
                    warn!(error = ?e, "live: venue.requote failed");
                    self.note_rate_limit(&e);
                    if let VenueError::Unknown { client_id, .. } = &e {
                        match client_id {
                            // The old order was gone, and the one placed for it
                            // may rest.
                            Some(_) => {
                                fill_sim.drop_quote(id);
                                self.unknown.track_if_unknown(&e, &intent, Origin::Strategy);
                            }
                            // The old order rests, at the old price and size
                            // or the new, or has filled: cancel it.
                            None => {
                                self.owe_cancel(id);
                                self.unknown.replace_unanswered();
                            }
                        }
                    } else if matches!(e, VenueError::UnknownQuote) {
                        // Gone, usually filled: the position may have moved
                        // unseen. An exit is held below, and tried once it has
                        // been read.
                        fill_sim.drop_quote(id);
                        self.unknown.ask_reread();
                    }
                    // Whatever the error, the exit asked for may not be on the
                    // book.
                    if !intent.reduce_only {
                        if let Some(exit) = self.unflagged_exit(&intent, market) {
                            keep_nearest(&mut refused, exit, e);
                        }
                    } else if rests_against(&intent, market.position) {
                        // An unanswered one is looked up or cancelled first,
                        // and the retry waits for that.
                        if matches!(e, VenueError::Unknown { .. }) {
                            self.exits.maker.put(intent);
                        } else {
                            self.hold_rejected(intent, &e);
                        }
                    }
                }
            }
        }
        if let Some((exit, error)) = refused {
            self.hold_rejected(exit, &error);
        }
    }

    async fn place<V: Venue>(
        &mut self,
        run: Vec<QuoteIntent>,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        let key = market.symbol.base.0.to_string();
        let mut send = Vec::new();
        // What a cooldown or a withheld state keeps back: an exit among them is
        // held.
        let mut skipped = Vec::new();
        for intent in run {
            if intent.reduce_only {
                let reduces = reducing_side(market.position) == Some(intent.side);
                if is_close(&intent) {
                    // Already in its slot. After a failed try only the
                    // runner sends it, at the retry rate. One with nothing to
                    // reduce is not kept, and goes out once per delay.
                    if self.exits.dust()
                        || self.cooling()
                        || self.exits.close.standing() != Standing::Clear
                        || (!reduces && !self.exits.close.due())
                    {
                        continue;
                    }
                } else if !reduces {
                    if self.owes_cancel()
                        || self.cooling()
                        || !self.exits.maker.due()
                        || self.unknown.exit_open(intent.side)
                    {
                        continue;
                    }
                } else if self.owes_cancel() {
                    self.exits.maker.hold(intent);
                    continue;
                } else if self.cooling()
                    || self.flattening
                    || self.exits.maker.standing() != Standing::Clear
                    || self.unknown.exit_open(intent.side)
                {
                    self.exits.maker.put(intent);
                    continue;
                }
                send.push(intent);
                continue;
            }
            if self.cooling() {
                debug!("live: venue rate-limited — dropping quote");
                skipped.push(intent);
                continue;
            }
            if let Some(reason) = self.exposure_withheld(market) {
                debug!(side = ?intent.side, reason, "live: withholding quote");
                skipped.push(intent);
                continue;
            }
            let (bid_fails, ask_fails) = self.side_fails.get(&key).copied().unwrap_or_default();
            let locked = match intent.side {
                Side::Bid => bid_fails >= MAX_FAILS_PER_SIDE,
                Side::Ask => ask_fails >= MAX_FAILS_PER_SIDE,
            };
            // Drop dust before the venue rejects it.
            if market.min_notional > Decimal::ZERO
                && intent.size.0 * intent.price.0 < market.min_notional
            {
                debug!(
                    side = ?intent.side,
                    qty = %intent.size.0,
                    price = %intent.price.0,
                    min = %market.min_notional,
                    "live: dropping sub-min-notional quote"
                );
            } else if locked {
                debug!(
                    side = ?intent.side, bid_fails, ask_fails,
                    "live: skipping quote — side exceeded max failures"
                );
                skipped.push(intent);
            } else {
                send.push(intent);
            }
        }
        self.hold_skipped(skipped, market);
        if send.is_empty() {
            return;
        }
        // One request per 5 orders (`POST /fapi/v1/batchOrders`).
        let sized = send
            .iter()
            .map(|intent| clamp_to_position(intent.clone(), market.position))
            .collect();
        self.sent_since_cancel_all = true;
        let adding = send.iter().filter(|intent| !intent.reduce_only);
        self.own.sending(adding.map(Order::from).collect());
        let results = venue.batch_quote(sized).await;
        let mut refused_close = false;
        let mut refused = None;
        for (intent, result) in send.into_iter().zip(results) {
            let close = intent.reduce_only && is_close(&intent);
            // An exit with nothing to reduce is in no slot: only its rate is
            // kept.
            if intent.reduce_only && reducing_side(market.position) != Some(intent.side) {
                let slot = if close {
                    &mut self.exits.close
                } else {
                    &mut self.exits.maker
                };
                slot.restart_clock();
                match result {
                    Ok(id) => fill_sim.enqueue_place_with_id(intent, market.ts, id),
                    Err(e) => {
                        warn!(error = ?e, "live: exit with nothing to reduce not accepted");
                        self.note_rate_limit(&e);
                        if !close {
                            self.unknown.track_if_unknown(&e, &intent, Origin::Strategy);
                        }
                    }
                }
                continue;
            }
            match result {
                Ok(id) => {
                    info!(
                        side = ?intent.side, price = %intent.price.0, size = %intent.size.0,
                        reduce_only = intent.reduce_only, quote_id = ?id, "live: order placed"
                    );
                    if close {
                        self.exits.close.accepted();
                    } else if intent.reduce_only {
                        self.exits.maker.clear();
                    } else {
                        let state = self.side_fails.entry(key.clone()).or_insert((0, 0));
                        match intent.side {
                            Side::Bid => state.0 = 0,
                            Side::Ask => state.1 = 0,
                        }
                        // An exit without the flag supersedes a held one
                        // without it.
                        if rests_against(&intent, market.position)
                            && !self.exits.maker.outranks(&intent)
                        {
                            self.exits.maker.clear();
                        }
                    }
                    if !intent.reduce_only {
                        self.adding.insert(id, Order::from(&intent));
                    }
                    fill_sim.enqueue_place_with_id(intent, market.ts, id);
                }
                Err(e) => {
                    warn!(error = ?e, reduce_only = intent.reduce_only, "live: venue.quote failed");
                    self.note_rate_limit(&e);
                    if close {
                        self.exits.close.failed(&e);
                        self.exits.close.restart_clock();
                        refused_close |= matches!(e, VenueError::ReduceOnlyRejected { .. });
                        continue;
                    }
                    // It may rest all the same: it is looked up, and not
                    // counted against its side.
                    let unanswered = self.unknown.track_if_unknown(&e, &intent, Origin::Strategy);
                    if intent.reduce_only {
                        self.exits.maker.put(intent);
                        self.exits.maker.failed(&e);
                        self.exits.maker.restart_clock();
                        continue;
                    }
                    if !unanswered {
                        let msg = format!("{e:?}");
                        // Post-only races and throttling are market jitter, not
                        // a strategy or config bug: they spend no failure
                        // budget.
                        let transient = msg.contains("-5022")
                            || msg.contains("Post Only")
                            || msg.contains("RateLimited")
                            || msg.contains("-4400")
                            || msg.contains("Quantitative Rules");
                        if !transient {
                            let state = self.side_fails.entry(key.clone()).or_insert((0, 0));
                            record_side_failure(
                                intent.side,
                                state,
                                &mut self.side_fails_last,
                                &key,
                            );
                        }
                    }
                    // Nothing that adds exposure is tried again: the
                    // strategy's next emit does that. An exit is.
                    if let Some(exit) = self.unflagged_exit(&intent, market) {
                        keep_nearest(&mut refused, exit, e);
                    }
                }
            }
        }
        if let Some((exit, error)) = refused {
            self.hold_rejected(exit, &error);
        }
        self.publish_own(fill_sim, market.symbol, market.position);
        if refused_close {
            self.clear_way_and_close(venue, fill_sim, market).await;
        }
    }
}

/// `intent`, cut down to the position if it may only reduce it.
pub(crate) fn clamp_to_position(mut intent: QuoteIntent, position: Decimal) -> QuoteIntent {
    if intent.reduce_only && reducing_side(position) == Some(intent.side) {
        intent.size = Size(intent.size.0.min(position.abs()));
    }
    intent
}

/// Record a non-transient side-quote failure: increment the per-side counter
/// and set `side_fails_last` so `SIDE_FAILS_RESET_AFTER` can clear the lockout.
pub(crate) fn record_side_failure(
    side: Side,
    state: &mut (u32, u32),
    side_fails_last: &mut HashMap<String, Instant>,
    symbol_key: &str,
) {
    match side {
        Side::Bid => state.0 += 1,
        Side::Ask => state.1 += 1,
    }
    side_fails_last.insert(symbol_key.to_string(), Instant::now());
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::held_exit::{
        Cancelled,
        close_at_market,
    };
    use crate::runner::tests::{
        Call,
        MockVenue,
        Op,
        fill_sim,
        make_symbol,
    };
    use crate::unknown::tests::unanswered;
    use tikr_core::{
        Asset,
        Fill,
        Level,
        MarketEvent,
        Notional,
        Position,
        Price,
        QuoteKind,
        SignedSize,
        TimeInForce,
    };
    use tikr_strategy::{
        Strategy,
        StrategyContext,
    };
    use tikr_venue::{
        OpenOrder,
        OrderState,
    };

    /// A runner's live side: one unit long, unless a test says otherwise.
    pub(crate) struct Bench {
        pub(crate) venue: MockVenue,
        pub(crate) sim: FillSim,
        pub(crate) live: LiveDispatch,
        pub(crate) symbol: Symbol,
        book: Snapshot,
        pub(crate) position: Decimal,
        min_notional: Decimal,
        pub(crate) min_qty: Decimal,
    }

    fn book(symbol: &Symbol, bid: i64, ask: i64) -> Snapshot {
        let level = |price: i64| Level {
            price: Price(Decimal::from(price)),
            size: Size(Decimal::from(10)),
        };
        Snapshot {
            symbol: symbol.clone(),
            bids: vec![level(bid)],
            asks: vec![level(ask)],
            ts: Timestamp(0),
        }
    }

    pub(crate) fn network() -> VenueError {
        VenueError::Network(std::io::Error::other("down"))
    }

    pub(crate) fn refused() -> VenueError {
        VenueError::ReduceOnlyRejected {
            reason: "ReduceOnly Order is rejected.".into(),
        }
    }

    fn limited() -> VenueError {
        VenueError::RateLimited {
            retry_after_ms: 5_000,
        }
    }

    fn describe(call: &Call) -> String {
        match call {
            Call::Quote(q) => format!(
                "{} {:?} {}@{} {:?}",
                if q.reduce_only { "exit" } else { "entry" },
                q.side,
                q.size.0,
                q.price.0,
                q.tif
            ),
            Call::Requote(_) => "requote".into(),
            Call::Cancel(_) => "cancel".into(),
            Call::CancelAll => "cancel_all".into(),
            Call::ReduceOnlyLimit => "reduce_only_limit".into(),
            Call::MarketClose(side, qty) => format!("market_close {side:?} {qty}"),
            Call::Lookup(_) => "lookup".into(),
        }
    }

    impl Bench {
        pub(crate) fn long() -> Self {
            let symbol = make_symbol();
            let venue = MockVenue::finite(Vec::new());
            *venue.position.lock().unwrap() = Decimal::ONE;
            let mut sim = fill_sim();
            sim.set_live_mirror(true);
            Self {
                venue,
                sim,
                live: LiveDispatch::new(),
                book: book(&symbol, 100, 101),
                symbol,
                position: Decimal::ONE,
                min_notional: Decimal::ZERO,
                min_qty: Decimal::ZERO,
            }
        }

        pub(crate) fn intent(
            &self,
            side: Side,
            price: i64,
            tif: TimeInForce,
            exit: bool,
        ) -> QuoteIntent {
            QuoteIntent {
                symbol: self.symbol.clone(),
                side,
                price: Price(Decimal::from(price)),
                size: Size(Decimal::ONE),
                tif,
                kind: QuoteKind::Point,
                reduce_only: exit,
            }
        }

        pub(crate) fn stop(&self) -> Action {
            Action::Quote(self.intent(Side::Ask, 100, TimeInForce::IOC, true))
        }

        pub(crate) fn exit(&self, price: i64) -> Action {
            Action::Quote(self.intent(Side::Ask, price, TimeInForce::PostOnly, true))
        }

        pub(crate) fn entry(&self) -> Action {
            Action::Quote(self.intent(Side::Bid, 99, TimeInForce::PostOnly, false))
        }

        /// What `strategy` does with a fill on `side`, or with the book if there
        /// is none.
        pub(crate) fn react(
            &self,
            strategy: &mut impl Strategy,
            side: Option<Side>,
        ) -> Vec<Action> {
            let position = Position {
                symbol: self.symbol.clone(),
                size: SignedSize(self.position),
                avg_entry: Price(Decimal::from(100)),
                realized_pnl: Notional(Decimal::ZERO),
            };
            let ctx = StrategyContext {
                symbol: &self.symbol,
                now: Timestamp(0),
                position: &position,
                recent_fills: &[],
                latest_book: &self.book,
                open_quotes: &[],
                recent_liqs: &[],
            };
            let event = match side {
                Some(side) => MarketEvent::Fill(Fill {
                    quote_id: QuoteId::new(),
                    price: Price(Decimal::from(100)),
                    size: Size(Decimal::ONE),
                    fee_asset: Asset::new("USDC"),
                    fee_amount: Decimal::ZERO,
                    fee_quote: Notional(Decimal::ZERO),
                    side,
                    ts: Timestamp(0),
                    is_full: true,
                    trade_id: None,
                }),
                None => MarketEvent::BookUpdate {
                    snapshot: self.book.clone(),
                },
            };
            strategy.on_event(&ctx, &event)
        }

        /// An ask resting on the venue, and in the mirror.
        pub(crate) fn rest_exit(&mut self) -> QuoteId {
            self.rest(self.intent(Side::Ask, 101, TimeInForce::PostOnly, true))
        }

        /// `intent` resting on the venue, and in the mirror.
        pub(crate) fn rest(&mut self, intent: QuoteIntent) -> QuoteId {
            let id = QuoteId::new();
            self.venue.resting.lock().unwrap().push(OpenOrder {
                id,
                symbol: self.symbol.clone(),
                side: intent.side,
                price: intent.price,
                size: intent.size,
            });
            self.sim.enqueue_place_with_id(intent, Timestamp(0), id);
            id
        }

        /// A book update reaches the mirror, as it does live.
        pub(crate) fn update_mirror(&mut self) {
            let event = MarketEvent::BookUpdate {
                snapshot: self.book.clone(),
            };
            let _ = self.sim.on_market_event(&event, Timestamp(1));
        }

        pub(crate) async fn run(&mut self, actions: Vec<Action>) {
            let market = Market {
                symbol: &self.symbol,
                position: self.position,
                book: &self.book,
                ts: Timestamp(0),
                min_notional: self.min_notional,
                min_qty: self.min_qty,
            };
            self.live
                .dispatch(actions, &self.venue, &mut self.sim, &market)
                .await;
        }

        /// The venue calls since the last look.
        pub(crate) fn sent(&self) -> Vec<String> {
            self.venue
                .log
                .lock()
                .unwrap()
                .drain(..)
                .map(|c| describe(&c))
                .collect()
        }

        pub(crate) async fn after(&mut self, seconds: u64) -> Vec<String> {
            tokio::time::advance(Duration::from_secs(seconds)).await;
            self.run(Vec::new()).await;
            self.sent()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_cancel_all_lets_the_close_out_and_withholds_new_exposure() {
        let mut bench = Bench::long();
        bench.rest_exit();
        bench.venue.fail(Op::CancelAll, network());
        bench
            .run(vec![Action::CancelAll, bench.stop(), bench.entry()])
            .await;
        assert_eq!(bench.sent(), ["cancel_all", "exit Ask 1@100 IOC"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_maker_exit_waits_until_the_cancel_all_succeeds() {
        let mut bench = Bench::long();
        bench.rest_exit();
        bench.venue.fail(Op::CancelAll, network());
        bench
            .run(vec![Action::CancelAll, bench.exit(101), bench.entry()])
            .await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        // Too soon to try anything again.
        bench.run(vec![bench.entry()]).await;
        assert!(bench.sent().is_empty());

        // The book has moved through the held price: it goes to the touch.
        bench.book = book(&bench.symbol, 102, 103);
        assert_eq!(
            bench.after(1).await,
            ["cancel_all", "exit Ask 1@103 PostOnly"]
        );
        bench.run(vec![bench.entry()]).await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_cancel_holds_the_new_exit_until_it_is_confirmed() {
        let mut bench = Bench::long();
        let old = bench.rest_exit();
        bench.venue.fail(Op::Cancel, network());
        bench
            .run(vec![Action::Cancel(old), bench.exit(102), bench.entry()])
            .await;
        assert_eq!(bench.sent(), ["cancel"]);
        assert_eq!(bench.after(1).await, ["cancel", "exit Ask 1@102 PostOnly"]);
        bench.run(vec![bench.entry()]).await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn with_nothing_resting_a_held_exit_goes_out_while_cancel_all_keeps_failing() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::CancelAll, network());
        bench.venue.fail(Op::CancelAll, network());
        bench.run(vec![Action::CancelAll, bench.exit(101)]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        assert_eq!(
            bench.after(1).await,
            ["cancel_all", "exit Ask 1@101 PostOnly"]
        );
        // The cancel that now succeeds removes it, so it is placed once more.
        assert_eq!(
            bench.after(2).await,
            ["cancel_all", "exit Ask 1@101 PostOnly"]
        );
        assert!(bench.after(60).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_dust_close_goes_out_with_its_side_locked() {
        let mut bench = Bench::long();
        bench.position = Decimal::new(1, 3);
        bench.min_notional = Decimal::from(10);
        bench
            .live
            .side_fails
            .insert("BTC".into(), (0, MAX_FAILS_PER_SIDE));
        let mut stop = bench.intent(Side::Ask, 100, TimeInForce::IOC, true);
        stop.size = Size(Decimal::new(1, 3));
        let mut locked = bench.intent(Side::Ask, 101, TimeInForce::PostOnly, false);
        locked.size = Size(Decimal::ONE);
        bench
            .run(vec![Action::Quote(stop), Action::Quote(locked)])
            .await;
        assert_eq!(bench.sent(), ["exit Ask 0.001@100 IOC"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_close_is_retried_at_the_touch_until_the_position_is_flat() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::Quote, network());
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        bench.run(Vec::new()).await;
        assert!(bench.sent().is_empty(), "not before its turn");

        bench.book = book(&bench.symbol, 98, 99);
        assert_eq!(bench.after(1).await, ["exit Ask 1@98 IOC"]);
        bench.position = Decimal::ZERO;
        assert!(bench.after(60).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_close_cancels_the_resting_exit_and_is_sent_again() {
        let mut bench = Bench::long();
        bench.rest_exit();
        bench.venue.fail(Op::CancelAll, network());
        bench.venue.fail(Op::Quote, refused());
        bench
            .run(vec![Action::CancelAll, bench.stop(), bench.entry()])
            .await;
        assert_eq!(
            bench.sent(),
            [
                "cancel_all",
                "exit Ask 1@100 IOC",
                "cancel",
                "exit Ask 1@100 IOC"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_close_on_a_flat_position_sends_nothing_more() {
        let mut bench = Bench::long();
        bench.rest_exit();
        // The venue is flat; the tracker has not heard yet.
        *bench.venue.position.lock().unwrap() = Decimal::ZERO;
        bench.venue.fail(Op::Quote, refused());
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        assert!(bench.after(60).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_close_keeps_trying_when_the_cancel_fails_too() {
        let mut bench = Bench::long();
        bench.rest_exit();
        bench.venue.fail(Op::Quote, refused());
        bench.venue.fail(Op::Quote, refused());
        bench.venue.fail(Op::Cancel, network());
        bench.venue.fail(Op::CancelAll, network());
        bench.run(vec![bench.stop()]).await;
        assert_eq!(
            bench.sent(),
            [
                "exit Ask 1@100 IOC",
                "cancel",
                "cancel_all",
                "exit Ask 1@100 IOC"
            ]
        );
        assert_eq!(bench.after(5).await, ["cancel", "exit Ask 1@100 IOC"]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_accepted_close_that_filled_little_is_retried_promptly() {
        let mut bench = Bench::long();
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        for _ in 0..6 {
            assert_eq!(bench.after(2).await, ["exit Ask 1@100 IOC"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_partly_filled_close_withholds_new_entries_until_an_exit_replaces_it() {
        let mut bench = Bench::long();
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        bench.position = Decimal::new(6, 1);
        bench.run(vec![bench.entry()]).await;
        assert!(bench.sent().is_empty(), "the close has not filled yet");
        assert_eq!(bench.after(1).await, ["exit Ask 0.6@100 IOC"]);

        // The strategy now rests its exit instead: the close is given up.
        bench.run(vec![bench.exit(101)]).await;
        assert_eq!(bench.sent(), ["exit Ask 0.6@101 PostOnly"]);
        assert!(bench.after(60).await.is_empty());
        bench.run(vec![bench.entry()]).await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_repeated_cancel_all_and_exit_does_not_restart_the_exit_wait() {
        let mut bench = Bench::long();
        for _ in 0..5 {
            bench.venue.fail(Op::CancelAll, network());
        }
        for _ in 0..6 {
            bench.run(vec![Action::CancelAll, bench.exit(101)]).await;
            tokio::time::advance(Duration::from_millis(400)).await;
        }
        assert_eq!(
            bench.sent(),
            ["cancel_all", "cancel_all", "exit Ask 1@101 PostOnly"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_exit_waits_for_an_order_the_mirror_missed() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::CancelAll, network());
        bench.venue.fail(Op::CancelAll, network());
        bench.venue.resting.lock().unwrap().push(OpenOrder {
            id: QuoteId::new(),
            symbol: bench.symbol.clone(),
            side: Side::Ask,
            price: Price(Decimal::from(105)),
            size: Size(Decimal::ONE),
        });
        bench.run(vec![Action::CancelAll, bench.exit(101)]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        assert_eq!(bench.after(1).await, ["cancel_all"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_exit_is_not_dropped_for_an_order_only_the_mirror_has() {
        let mut bench = Bench::long();
        let ghost = bench.intent(Side::Ask, 105, TimeInForce::PostOnly, true);
        bench
            .sim
            .enqueue_place_with_id(ghost, Timestamp(0), QuoteId::new());
        bench.venue.fail(Op::Quote, network());
        bench.run(vec![bench.exit(101)]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@101 PostOnly"]);
        assert_eq!(bench.after(1).await, ["exit Ask 1@101 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_repeated_order_waits_for_its_turn_after_a_failure() {
        for close in [true, false] {
            let mut bench = Bench::long();
            let order = |bench: &Bench| {
                if close { bench.stop() } else { bench.exit(101) }
            };
            bench.venue.fail(Op::Quote, network());
            bench.run(vec![order(&bench)]).await;
            assert_eq!(bench.sent().len(), 1, "close: {close}");
            for _ in 0..3 {
                bench.run(vec![order(&bench)]).await;
            }
            assert!(bench.sent().is_empty(), "close: {close}");
            assert_eq!(bench.after(1).await.len(), 1, "close: {close}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_flat_venue_silences_a_repeated_close_until_the_tracker_moves() {
        let mut bench = Bench::long();
        *bench.venue.position.lock().unwrap() = Decimal::ZERO;
        bench.venue.fail(Op::Quote, refused());
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        tokio::time::advance(Duration::from_secs(60)).await;
        bench.run(vec![bench.stop()]).await;
        assert!(bench.sent().is_empty());

        bench.position = Decimal::new(5, 1);
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 0.5@100 IOC"]);
    }

    #[tokio::test(start_paused = true)]
    async fn requotes_that_add_exposure_are_withheld_while_a_cancel_is_owed() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::CancelAll, network());
        bench.run(vec![Action::CancelAll]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        let requote = |exit| {
            let intent = bench.intent(Side::Ask, 101, TimeInForce::PostOnly, exit);
            let id = QuoteId::new();
            (id, Action::Requote { id, intent })
        };
        let (_, entry) = requote(false);
        let (exit_id, exit) = requote(true);
        bench.run(vec![entry, exit]).await;
        let log = bench.venue.log.lock().unwrap();
        assert!(
            matches!(log.as_slice(), [Call::Requote(id)] if *id == exit_id),
            "{log:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_shorter_rate_limit_does_not_cut_a_longer_one() {
        let mut live = LiveDispatch::new();
        for retry_after_ms in [5_000, 1_000] {
            live.note_rate_limit(&VenueError::RateLimited { retry_after_ms });
        }
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(live.cooling());
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limit_holds_the_close_until_it_passes() {
        let mut bench = Bench::long();
        bench.venue.fail(
            Op::CancelAll,
            VenueError::RateLimited {
                retry_after_ms: 5_000,
            },
        );
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        assert!(bench.after(1).await.is_empty());
        assert_eq!(bench.after(5).await, ["exit Ask 1@100 IOC", "cancel_all"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_resting_exit_is_not_resent_blindly() {
        // The venue turns out flat, or with an order already on that side.
        for flat in [true, false] {
            let mut bench = Bench::long();
            bench.venue.fail(Op::Quote, refused());
            bench.run(vec![bench.exit(101)]).await;
            assert_eq!(bench.sent(), ["exit Ask 1@101 PostOnly"]);
            if flat {
                *bench.venue.position.lock().unwrap() = Decimal::ZERO;
            } else {
                bench.venue.resting.lock().unwrap().push(OpenOrder {
                    id: QuoteId::new(),
                    symbol: bench.symbol.clone(),
                    side: Side::Ask,
                    price: Price(Decimal::from(105)),
                    size: Size(Decimal::ONE),
                });
            }
            assert!(bench.after(60).await.is_empty(), "flat: {flat}");
            assert!(bench.after(60).await.is_empty(), "flat: {flat}");
        }
    }

    #[tokio::test]
    async fn a_refused_market_close_clears_resting_orders_and_is_sent_again() {
        let mut bench = Bench::long();
        let resting = bench.rest_exit();
        bench.venue.fail(Op::MarketClose, refused());
        let (cancelled, result) =
            close_at_market(&bench.venue, &bench.symbol, Side::Ask, Size(Decimal::ONE)).await;
        result.unwrap();
        assert_eq!(cancelled, Cancelled::Orders(vec![resting]));
        assert_eq!(
            bench.sent(),
            ["market_close Ask 1", "cancel", "market_close Ask 1"]
        );

        *bench.venue.position.lock().unwrap() = Decimal::ZERO;
        bench.venue.fail(Op::MarketClose, refused());
        let (cancelled, result) =
            close_at_market(&bench.venue, &bench.symbol, Side::Ask, Size(Decimal::ONE)).await;
        result.unwrap();
        assert_eq!(cancelled, Cancelled::Orders(Vec::new()));
        assert_eq!(bench.sent(), ["market_close Ask 1"]);
    }

    #[tokio::test]
    async fn a_cancel_is_recorded_when_the_listing_after_it_fails() {
        let mut bench = Bench::long();
        let resting = bench.rest_exit();
        bench.venue.fail(Op::MarketClose, refused());
        bench.venue.fail(Op::ListAfterCancel, network());
        let (cancelled, result) =
            close_at_market(&bench.venue, &bench.symbol, Side::Ask, Size(Decimal::ONE)).await;
        result.unwrap();
        assert_eq!(cancelled, Cancelled::Orders(vec![resting]));

        // A held close that is refused forgets it too.
        let mut bench = Bench::long();
        let resting = bench.rest_exit();
        bench.update_mirror();
        bench.venue.fail(Op::Quote, refused());
        bench.venue.fail(Op::ListAfterCancel, network());
        bench.run(vec![bench.stop()]).await;
        let mirror = bench.sim.live_quotes_for(&bench.symbol);
        assert!(mirror.iter().all(|(id, _)| *id != resting), "{mirror:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_venue_that_read_flat_is_asked_again_while_the_tracker_disagrees() {
        let mut bench = Bench::long();
        *bench.venue.position.lock().unwrap() = Decimal::ZERO;
        bench.venue.fail(Op::Quote, refused());
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        // The reading was stale: the position is real, and the tracker's size
        // never moves.
        *bench.venue.position.lock().unwrap() = Decimal::ONE;
        assert!(bench.after(29).await.is_empty());
        assert_eq!(bench.after(1).await, ["exit Ask 1@100 IOC"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_close_emitted_while_flat_does_not_sell_the_next_entry() {
        let mut bench = Bench::long();
        bench.position = Decimal::ZERO;
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        // An entry fills in part.
        bench.position = Decimal::new(4, 1);
        assert!(bench.after(60).await.is_empty());
        bench.run(vec![bench.entry()]).await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_position_under_the_smallest_order_holds_nothing_back() {
        let mut bench = Bench::long();
        bench.min_qty = Decimal::new(1, 2);
        bench.run(vec![bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
        // The close leaves dust behind.
        bench.position = Decimal::new(1, 3);
        bench.run(vec![bench.entry()]).await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
        bench.run(vec![bench.stop()]).await;
        assert!(bench.sent().is_empty());
        // Only the first of these has something to cancel: the entry.
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert!(bench.sent().is_empty());
        assert!(bench.after(60).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_post_only_race_does_not_lengthen_the_exit_wait() {
        let mut bench = Bench::long();
        for _ in 0..4 {
            bench.venue.fail(
                Op::Quote,
                VenueError::Rejected {
                    reason: "binance error (code -5022): Post Only order rejected".into(),
                },
            );
        }
        bench.run(vec![bench.exit(101)]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@101 PostOnly"]);
        for _ in 0..4 {
            assert_eq!(bench.after(1).await, ["exit Ask 1@101 PostOnly"]);
        }
        assert!(bench.after(60).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_all_repeated_behind_a_failing_close_is_not_sent_again() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::Quote, network());
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert_eq!(bench.sent(), ["cancel_all", "exit Ask 1@100 IOC"]);
        // The close went out since that one, so there is something to cancel.
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        for _ in 0..3 {
            bench.run(vec![Action::CancelAll, bench.stop()]).await;
        }
        assert!(bench.sent().is_empty());
        // The retried close is taken: cancel-all is no longer skipped.
        assert_eq!(bench.after(1).await, ["exit Ask 1@100 IOC"]);
        bench.run(vec![Action::CancelAll]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_limited_cancel_all_does_not_starve_the_stop() {
        let mut bench = Bench::long();
        for _ in 0..2 {
            bench.venue.fail(
                Op::CancelAll,
                VenueError::RateLimited {
                    retry_after_ms: 5_000,
                },
            );
        }
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert_eq!(bench.sent(), ["cancel_all"]);
        tokio::time::advance(Duration::from_secs(6)).await;
        bench.run(vec![Action::CancelAll, bench.stop()]).await;
        assert_eq!(bench.sent(), ["exit Ask 1@100 IOC", "cancel_all"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limit_ends_a_batch_of_placements() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::Quote, limited());
        bench
            .run(vec![bench.entry(), bench.entry(), bench.entry()])
            .await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limit_ends_a_batch_of_cancels_and_all_are_owed() {
        let mut bench = Bench::long();
        let ids = [bench.rest_exit(), bench.rest_exit(), bench.rest_exit()];
        bench.venue.fail(Op::Cancel, limited());
        bench.run(ids.map(Action::Cancel).to_vec()).await;
        assert_eq!(bench.sent(), ["cancel"]);
        assert!(bench.after(4).await.is_empty());
        assert_eq!(bench.after(1).await, ["cancel", "cancel", "cancel"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limit_ends_a_batch_of_replaces_and_the_orders_stay() {
        let mut bench = Bench::long();
        let ask = bench.rest_exit();
        let bid = bench.rest(bench.intent(Side::Bid, 99, TimeInForce::PostOnly, false));
        bench.update_mirror();
        bench.venue.fail(Op::Requote, limited());
        let replace = |id, side, price, exit| Action::Requote {
            id,
            intent: bench.intent(side, price, TimeInForce::PostOnly, exit),
        };
        let actions = vec![
            replace(ask, Side::Ask, 102, true),
            replace(bid, Side::Bid, 98, false),
        ];
        bench.run(actions).await;
        assert_eq!(bench.sent(), ["requote"]);
        // The exit still rests, so no second one is sent for the held one.
        assert!(bench.after(6).await.is_empty());
        bench.update_mirror();
        let mut prices: Vec<Decimal> = bench
            .sim
            .live_quotes_for(&bench.symbol)
            .iter()
            .map(|(_, quote)| quote.price.0)
            .collect();
        prices.sort();
        assert_eq!(prices, [Decimal::from(99), Decimal::from(101)]);
    }

    /// The close is refused and another order of its batch is rate limited:
    /// the way is cleared once the limit has passed.
    #[tokio::test(start_paused = true)]
    async fn a_refused_close_clears_no_way_in_a_rate_limit_from_its_batch() {
        let mut bench = Bench::long();
        bench.rest_exit();
        bench.venue.fail(Op::Quote, refused());
        bench.venue.fail(Op::Quote, limited());
        bench.run(vec![bench.stop(), bench.exit(102)]).await;
        assert_eq!(
            bench.sent(),
            ["exit Ask 1@100 IOC", "exit Ask 1@102 PostOnly"]
        );
        assert!(bench.after(4).await.is_empty());
        let after = bench.after(1).await;
        assert_eq!(after[..2], ["cancel", "exit Ask 1@100 IOC"], "{after:?}");
    }

    impl Bench {
        /// Replace the order `id` with `tenths` of a unit at `price`, and give
        /// what the venue was told: that size, and what had filled.
        async fn replace(
            &mut self,
            id: QuoteId,
            price: i64,
            tenths: i64,
        ) -> (Decimal, Option<Decimal>) {
            let mut intent = self.intent(Side::Ask, price, TimeInForce::PostOnly, false);
            intent.size = Size(Decimal::new(tenths, 1));
            self.run(vec![Action::Requote { id, intent }]).await;
            self.venue.amends.lock().unwrap().pop().expect("replaced")
        }

        /// The mirrored size of the only order.
        fn mirrored(&mut self) -> Decimal {
            self.sim.live_quotes_for(&self.symbol)[0].1.size.0
        }

        /// A fill of `tenths` of a unit of the order `id` is heard of.
        fn hear_fill(&mut self, id: QuoteId, tenths: i64) {
            let size = Decimal::new(tenths, 1);
            self.sim.fill_resting(id, Size(size));
            self.position -= size;
        }
    }

    /// The venue adds what it is told had filled to the size, so that figure
    /// and the position must count the same fills.
    #[tokio::test(start_paused = true)]
    async fn a_replace_is_told_the_fills_the_position_counts() {
        let tenths = |n| Decimal::new(n, 1);
        let mut bench = Bench::long();
        let ask = bench.rest_exit();
        // 0.4 has filled at the venue and is not heard of yet: the venue takes
        // it off the size.
        let told = bench.replace(ask, 102, 10).await;
        assert_eq!(told, (tenths(10), Some(tenths(0))));
        bench.hear_fill(ask, 4);
        assert_eq!(bench.mirrored(), tenths(6));
        // Heard of, it is counted.
        let told = bench.replace(ask, 103, 6).await;
        assert_eq!(told, (tenths(6), Some(tenths(4))));
        bench.hear_fill(ask, 2);
        let told = bench.replace(ask, 104, 4).await;
        assert_eq!(told, (tenths(4), Some(tenths(6))));
        assert_eq!(bench.mirrored(), tenths(4));
    }

    #[tokio::test(start_paused = true)]
    async fn a_replace_of_an_order_the_mirror_did_not_have_is_told_no_figure() {
        let mut bench = Bench::long();
        let unseen = QuoteId::new();
        for price in [102, 103] {
            let (_, told) = bench.replace(unseen, price, 10).await;
            assert_eq!(told, None, "{price}");
        }
    }

    /// Its fills may have come before the lookup found it.
    #[tokio::test(start_paused = true)]
    async fn an_order_a_lookup_found_is_replaced_with_no_figure() {
        let mut bench = Bench::long();
        let found = QuoteId::new();
        bench.venue.fail(Op::Quote, unanswered());
        bench.run(vec![bench.entry()]).await;
        *bench.venue.status.lock().unwrap() = OrderState::Resting(found);
        bench.after(1).await;
        let (_, told) = bench.replace(found, 102, 10).await;
        assert_eq!(told, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_replace_the_venue_never_got_waits_before_it_is_tried_again() {
        let mut bench = Bench::long();
        let bid = bench.rest(bench.intent(Side::Bid, 99, TimeInForce::PostOnly, false));
        let intent = bench.intent(Side::Bid, 98, TimeInForce::PostOnly, false);
        let replace = || Action::Requote {
            id: bid,
            intent: intent.clone(),
        };
        bench.venue.fail(Op::Requote, network());
        bench.venue.fail(Op::Requote, network());
        // Each try waits twice as long as the one before.
        for wait in [1, 2] {
            bench.run(vec![replace()]).await;
            assert_eq!(bench.sent(), ["requote"], "{wait}");
            tokio::time::advance(Duration::from_secs(wait - 1)).await;
            bench.run(vec![replace()]).await;
            assert!(bench.sent().is_empty(), "{wait}");
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        // Once it is taken, the next one is not held up.
        for _ in 0..2 {
            bench.run(vec![replace()]).await;
            assert_eq!(bench.sent(), ["requote"]);
        }
    }

    #[tokio::test]
    async fn a_replaced_order_is_mirrored_once_at_its_new_price() {
        let mut bench = Bench::long();
        let bid = bench.rest(bench.intent(Side::Bid, 99, TimeInForce::PostOnly, false));
        bench.update_mirror();
        let intent = bench.intent(Side::Bid, 98, TimeInForce::PostOnly, false);
        bench.run(vec![Action::Requote { id: bid, intent }]).await;
        let mirror: Vec<(QuoteId, Decimal)> = bench
            .sim
            .live_quotes_for(&bench.symbol)
            .iter()
            .map(|(id, quote)| (*id, quote.price.0))
            .collect();
        assert_eq!(mirror, [(bid, Decimal::from(98))]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_a_replace_finds_gone_is_forgotten_and_the_position_read() {
        let mut bench = Bench::long();
        let bid = bench.rest(bench.intent(Side::Bid, 99, TimeInForce::PostOnly, false));
        bench.update_mirror();
        bench.venue.fail(Op::Requote, VenueError::UnknownQuote);
        let intent = bench.intent(Side::Bid, 98, TimeInForce::PostOnly, false);
        bench
            .run(vec![Action::Requote { id: bid, intent }, bench.entry()])
            .await;
        assert_eq!(bench.sent(), ["requote"]);
        assert!(!bench.sim.is_tracked(bid));
        // It may have filled: nothing is added until the position is read.
        bench.run(vec![bench.entry()]).await;
        assert!(bench.sent().is_empty());
        bench.live.unknown.reread_done();
        bench.run(vec![bench.entry()]).await;
        assert_eq!(bench.sent(), ["entry Bid 1@99 PostOnly"]);
    }

    /// An exit, with the flag and without, and one that had filled after all.
    #[tokio::test(start_paused = true)]
    async fn a_requoted_exit_whose_order_is_gone_waits_for_the_position() {
        for (flagged, filled) in [(true, false), (false, false), (true, true)] {
            let mut bench = Bench::long();
            let ask = bench.rest_exit();
            bench.update_mirror();
            bench.venue.resting.lock().unwrap().clear();
            bench.venue.fail(Op::Requote, VenueError::UnknownQuote);
            let intent = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, flagged);
            bench.run(vec![Action::Requote { id: ask, intent }]).await;
            assert_eq!(bench.sent(), ["requote"]);
            assert!(!bench.sim.is_tracked(ask));
            assert!(bench.after(60).await.is_empty(), "{flagged} {filled}");

            if filled {
                bench.position = Decimal::ZERO;
            }
            bench.live.unknown.reread_done();
            let sent: &[&str] = if filled {
                &[]
            } else {
                &["exit Ask 1@102 PostOnly"]
            };
            assert_eq!(bench.after(1).await, sent, "{flagged} {filled}");
        }
    }
}
