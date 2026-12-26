//! Placements the venue did not answer for.
//!
//! Such an order may rest, may have filled or may still be on its way. It is
//! looked up by its client id until that is known, and counts as exposure until
//! then: nothing that adds exposure goes out. An order of the strategy, with the
//! reduce-only flag or without, is joined by no exit of its side; the
//! take-profit and the bagger wait only for their own, and a taker flatten for
//! none.
//!
//! - Resting: taken into the mirror, or cancelled if a cancel-all was meant for
//!   it.
//! - Filled or closed: the position may have moved unseen, so exposure stays
//!   held until a reconciliation, which is asked for at once. So it does after
//!   a replace that found its order gone.
//! - Absent: believed only once [`LANDING_WINDOW`] has passed.
//! - A lookup that goes unanswered too (a network error, another unknown, a
//!   rate limit) is made again for as long as it takes, backing off to
//!   `RETRY_MAX`. One backoff serves them all, so that a venue that is down is
//!   not asked once per order.
//! - Lookups the venue answers with an error, `LOOKUP_TRIES` of them, or an
//!   order with no client id to ask for: everything is cancelled, so that
//!   nothing unknown can rest. The resting exit that goes with it is held, and
//!   sent again.
//! - A confirmed cancel-all settles every order that could no longer land when
//!   it was sent.
//!
//! A close is not tracked: it never rests, and being reduce-only it cannot flip
//! the position, so it is sent again at once (see [`crate::held_exit`]). Nor is
//! a cancel: it is owed and sent again until answered. All of it lives in
//! memory: a restart forgets it, and cancels all orders.

use std::time::Duration;

use tikr_backtest::fill_sim::FillSim;
use tikr_core::Side;
use tikr_venue::{
    ClientId,
    OrderState,
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tokio::time::{
    Instant,
    timeout,
};
use tracing::{
    error,
    info,
    warn,
};

use crate::dispatch::{
    Backoff,
    LiveDispatch,
    Market,
};
use crate::held_exit::reducing_side;

/// How long a request may still reach the venue. Binance refuses one that
/// arrives past its `recvWindow` of 5 s, counted from a timestamp that may run
/// up to 1 s ahead of the venue's clock.
pub(crate) const LANDING_WINDOW: Duration = Duration::from_secs(6);

/// Lookups of one order answered with an error before it is given up on: enough
/// that a passing error does not cancel everything. How long that takes is
/// pinned by `lookups_answered_with_errors_end_in_a_cancel_all`.
pub(crate) const LOOKUP_TRIES: u32 = 6;

/// A slower lookup is abandoned, so that a hung venue cannot stall the runner.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);

/// An order waiting longer than this is logged as an error.
const LONG_WAIT: Duration = Duration::from_secs(60);

/// The most lookups one pass makes.
const LOOKUPS_PER_PASS: usize = 5;

/// Which part of the runner placed an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    Strategy,
    TakeProfit,
    Bagger,
}

/// One placement still to be settled.
struct Unanswered {
    /// `None` if the adapter cannot name the order, which then cannot be looked
    /// up.
    client_id: Option<ClientId>,
    intent: QuoteIntent,
    origin: Origin,
    /// When the placement got no answer.
    since: Instant,
    /// Until then the venue may still receive it.
    lands_by: Instant,
    lookup: Backoff,
    /// Lookups the venue answered with an error.
    refused_lookups: u32,
    /// A cancel-all was meant for it: cancel it if it turns up.
    unwanted: bool,
}

/// Whether the position has to be read again before exposure is added.
#[derive(Debug, Clone, Copy, Default)]
enum Reread {
    #[default]
    Done,
    /// To be asked for, once the wait after a failed read is over.
    Wanted(Backoff),
    /// Asked for, and not answered yet.
    Asked(Backoff),
}

/// The unanswered placements of one symbol.
#[derive(Default)]
pub(crate) struct UnknownOrders {
    open: Vec<Unanswered>,
    /// What became of the runner's own orders, until it picks it up.
    settled: Vec<(Origin, OrderState, QuoteIntent)>,
    reread: Reread,
    /// Set while lookups fail: none is made until it is due.
    failing: Option<Backoff>,
    /// A replace got no answer, and the cancel of its order is not confirmed.
    replaced: bool,
}

impl UnknownOrders {
    /// Track the order if `error` leaves open whether it was placed.
    pub(crate) fn track_if_unknown(
        &mut self,
        error: &VenueError,
        intent: &QuoteIntent,
        origin: Origin,
    ) -> bool {
        let VenueError::Unknown { client_id, .. } = error else {
            return false;
        };
        warn!(
            side = ?intent.side, price = %intent.price.0, size = %intent.size.0,
            reduce_only = intent.reduce_only,
            "live: no answer for an order — looking it up"
        );
        let mut lookup = Backoff::now();
        lookup.arm();
        self.open.push(Unanswered {
            client_id: *client_id,
            intent: intent.clone(),
            origin,
            since: Instant::now(),
            lands_by: Instant::now() + LANDING_WINDOW,
            lookup,
            refused_lookups: 0,
            unwanted: false,
        });
        true
    }

    /// Why no order that adds exposure may go out: one may be on the book, or
    /// may have filled unseen.
    pub(crate) fn withholds(&self) -> bool {
        !self.open.is_empty() || self.position_stale()
    }

    /// An order left the book and the position has not been read since.
    pub(crate) fn position_stale(&self) -> bool {
        !matches!(self.reread, Reread::Done)
    }

    /// An order of the strategy on `side` may rest, unseen: on the side that
    /// reduces the position it stands for the exit, with the flag or without.
    /// The take-profit and the bagger trim part of a bag, and do not.
    pub(crate) fn exit_open(&self, side: Side) -> bool {
        self.open
            .iter()
            .any(|order| order.origin == Origin::Strategy && order.intent.side == side)
    }

    /// The placements still unanswered that would add exposure, each with when
    /// it can no longer be on its way.
    pub(crate) fn adding(&self) -> impl Iterator<Item = (Option<ClientId>, Instant, &QuoteIntent)> {
        self.open
            .iter()
            .filter(|order| !order.intent.reduce_only)
            .map(|order| (order.client_id, order.lands_by, &order.intent))
    }

    /// An order of `origin` is still to be settled.
    pub(crate) fn holds(&self, origin: Origin) -> bool {
        self.open.iter().any(|order| order.origin == origin)
    }

    /// Every order of the symbol was to be cancelled.
    pub(crate) fn cancelled_all(&mut self) {
        for order in &mut self.open {
            order.unwanted = true;
        }
    }

    /// A cancel-all sent at `sent` is confirmed. An order that could no longer
    /// land by then is off the book, whatever it did before: it is settled, and
    /// the position read. One still on its way may land behind the cancel, and
    /// is cancelled if it turns up.
    pub(crate) fn cancel_all_confirmed(&mut self, sent: Instant) {
        self.cancelled_all();
        let (gone, open): (Vec<_>, Vec<_>) = std::mem::take(&mut self.open)
            .into_iter()
            .partition(|order| order.lands_by <= sent);
        self.open = open;
        if !gone.is_empty() {
            self.ask_reread();
        }
        // No lookup told the venue's id, and nothing reads it.
        self.settled.extend(
            gone.into_iter()
                .filter(|order| order.origin != Origin::Strategy)
                .map(|order| {
                    let state = OrderState::Closed(QuoteId::nil());
                    (order.origin, state, order.intent)
                }),
        );
    }

    /// What became of the orders of `origin`, once.
    pub(crate) fn take_settled(&mut self, origin: Origin) -> Vec<(OrderState, QuoteIntent)> {
        let (taken, kept) = std::mem::take(&mut self.settled)
            .into_iter()
            .partition::<Vec<_>, _>(|(of, ..)| *of == origin);
        self.settled = kept;
        taken
            .into_iter()
            .map(|(_, state, intent)| (state, intent))
            .collect()
    }

    /// The position may have moved unseen: have it read before exposure is
    /// added. A read that is pending does for this too, and keeps the wait a
    /// failed one set.
    pub(crate) fn ask_reread(&mut self) {
        if matches!(self.reread, Reread::Done) {
            self.reread = Reread::Wanted(Backoff::now());
        }
    }

    /// The order of an unanswered replace is to be cancelled. It may have
    /// filled instead, which a confirmed cancel does not tell.
    pub(crate) fn replace_unanswered(&mut self) {
        self.replaced = true;
    }

    /// Every owed cancel is confirmed.
    pub(crate) fn cancels_confirmed(&mut self) {
        if std::mem::take(&mut self.replaced) {
            self.ask_reread();
        }
    }

    /// True when the position is to be read now.
    pub(crate) fn take_reread(&mut self) -> bool {
        match self.reread {
            Reread::Wanted(backoff) if backoff.due() => {
                self.reread = Reread::Asked(backoff);
                true
            }
            _ => false,
        }
    }

    /// The read failed, however long that took: ask again after a wait, which
    /// doubles.
    pub(crate) fn reread_failed(&mut self) {
        if let Reread::Asked(mut backoff) = self.reread {
            backoff.arm();
            self.reread = Reread::Wanted(backoff);
        }
    }

    /// The position has been read from the venue.
    pub(crate) fn reread_done(&mut self) {
        self.reread = Reread::Done;
    }
}

impl LiveDispatch {
    /// Look up the unanswered orders whose turn has come.
    pub(crate) async fn look_up_unknown<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        let mut asked = 0;
        let mut index = 0;
        while asked < LOOKUPS_PER_PASS && !self.cooling() {
            let held = self.unknown.failing.is_some_and(|failing| !failing.due());
            let Some(order) = self.unknown.open.get_mut(index) else {
                break;
            };
            if !order.lookup.due() || (held && order.client_id.is_some()) {
                index += 1;
                continue;
            }
            order.lookup.arm();
            asked += 1;
            let late = Instant::now() >= order.lands_by;
            let Some(client_id) = order.client_id else {
                if late {
                    self.give_up(index, fill_sim, market);
                } else {
                    index += 1;
                }
                continue;
            };
            let lookup = venue.order_status(market.symbol, client_id);
            let answer = timeout(LOOKUP_TIMEOUT, lookup).await.unwrap_or_else(|_| {
                Err(VenueError::Network(std::io::Error::other(
                    "order lookup timed out",
                )))
            });
            match answer {
                Ok(state) => {
                    self.unknown.failing = None;
                    if state == OrderState::Absent && !late {
                        index += 1;
                    } else {
                        let order = self.unknown.open.remove(index);
                        self.settle(order, state, fill_sim, market);
                    }
                }
                Err(e) => {
                    let order = &self.unknown.open[index];
                    let (side, price) = (order.intent.side, order.intent.price.0);
                    let waited = order.since.elapsed();
                    if waited > LONG_WAIT {
                        error!(
                            error = ?e, side = ?side, price = %price, waited = ?waited,
                            "live: order lookup failed — new orders still held"
                        );
                    } else {
                        warn!(
                            error = ?e, side = ?side, price = %price, waited = ?waited,
                            "live: order lookup failed — new orders held"
                        );
                    }
                    self.note_rate_limit(&e);
                    self.unknown.failing.get_or_insert_with(Backoff::now).arm();
                    let answered = !matches!(
                        e,
                        VenueError::Network(_)
                            | VenueError::Unknown { .. }
                            | VenueError::RateLimited { .. }
                    );
                    if answered {
                        let order = &mut self.unknown.open[index];
                        order.refused_lookups += 1;
                        if late && order.refused_lookups >= LOOKUP_TRIES {
                            self.give_up(index, fill_sim, market);
                        }
                    }
                    // One slow or failing lookup a pass is enough.
                    break;
                }
            }
        }
    }

    fn settle(
        &mut self,
        order: Unanswered,
        state: OrderState,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        info!(state = ?state, side = ?order.intent.side, "live: unanswered order settled");
        // One of the runner's own is marked as soon as its id is known: before
        // a cancel, as a listing may still have it afterwards and it must not
        // pass for an exit, and before its fills are replayed.
        if order.origin != Origin::Strategy
            && let OrderState::Resting(id) | OrderState::Filled(id) | OrderState::Closed(id) = state
        {
            fill_sim.mark_manager(id);
        }
        if let OrderState::Resting(id) = state
            && !order.intent.reduce_only
        {
            self.adding.insert(id, (&order.intent).into());
        }
        let state = match state {
            OrderState::Resting(id) if order.unwanted => {
                self.owe_cancel(id);
                OrderState::Closed(id)
            }
            state => state,
        };
        match state {
            OrderState::Resting(id) => {
                if !fill_sim.is_tracked(id) {
                    fill_sim.enqueue_place_with_id(order.intent.clone(), market.ts, id);
                    // Fills that came before this found nothing to count on.
                    fill_sim.forget_filled(id);
                }
                match order.origin {
                    // The held exit rests after all.
                    Origin::Strategy
                        if reducing_side(market.position) == Some(order.intent.side)
                            && !self.exits.maker.outranks(&order.intent) =>
                    {
                        // A cancel-all still owed will remove it, so keep the
                        // copy.
                        if self.owes_cancel_all() {
                            self.exits.maker.accepted();
                        } else {
                            self.exits.maker.clear();
                        }
                    }
                    Origin::Strategy | Origin::TakeProfit | Origin::Bagger => {}
                }
            }
            OrderState::Filled(_) | OrderState::Closed(_) => self.unknown.ask_reread(),
            OrderState::Absent => {}
        }
        if order.origin != Origin::Strategy {
            self.unknown
                .settled
                .push((order.origin, state, order.intent));
        }
        // Another lookup may follow, and the bot be aborted during it.
        self.publish_own(fill_sim, market.symbol, market.position);
    }

    /// Nothing will say what became of the order: cancel all, so that it
    /// cannot rest unknown, and read the position again. An exit that was
    /// accepted is in no slot and may not be emitted again: the slot takes it
    /// from the mirror, to send it after the cancel. A flagged order there is
    /// that exit, and displaces a held order without the flag. With none, an
    /// empty slot takes any order on the reducing side.
    fn give_up(&mut self, index: usize, fill_sim: &FillSim, market: &Market<'_>) {
        let order = self.unknown.open.remove(index);
        error!(
            side = ?order.intent.side, price = %order.intent.price.0, size = %order.intent.size.0,
            "live: cannot learn what became of an order — cancelling all"
        );
        if !self.exits.maker.holds_flagged()
            && let Some(side) = reducing_side(market.position)
        {
            let resting = fill_sim.live_quotes_for(market.symbol);
            // The first flagged order, else the first one.
            let found = resting
                .iter()
                .map(|(_, quote)| quote)
                .filter(|quote| quote.side == side)
                .min_by_key(|quote| !quote.reduce_only);
            if let Some(exit) = found
                && (exit.reduce_only || self.exits.maker.live(market.position).is_none())
            {
                self.exits.maker.put(exit.clone());
            }
        }
        self.owe_cancel_all();
        self.unknown.ask_reread();
        if order.origin != Origin::Strategy {
            // Not `Absent`: it may have rested, or filled.
            let state = OrderState::Closed(QuoteId::nil());
            self.unknown
                .settled
                .push((order.origin, state, order.intent));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
