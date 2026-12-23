//! Reduce-only exits the runner still owes the venue.
//!
//! The runner never invents an exit: it only sends again one a strategy
//! emitted. There is one [`Slot`] for a close (IOC or FOK) and one for a
//! resting exit, and each is in one [`Standing`]:
//!
//! | State     | Holds an exit | Emitted again      | Left, by time alone |
//! | --------- | ------------- | ------------------ | ------------------- |
//! | `Empty`   | no            | sent at once       | nothing to leave    |
//! | `Clear`   | yes           | sent at once       | sent when due |
//! | `Failed`  | yes           | replaced, not sent | sent when due |
//! | `Refused` | yes           | replaced, not sent | when due: read the position, clear the way, send |
//! | `Flat`    | yes           | replaced, not sent | due after `RETRY_MAX`, then as `Refused` |
//!
//! What each event leaves behind. Where the two differ, a cell reads
//! close / resting exit. A "try" is the runner's own send, when due.
//!
//! | Event                           | `Empty`           | `Clear`           | `Failed`           | `Refused`          | `Flat`            |
//! | ------------------------------- | ----------------- | ----------------- | ------------------ | ------------------ | ----------------- |
//! | emitted, reducing the position  | `Clear` / `Empty` | `Clear` / `Empty` | `Failed`           | `Refused`          | `Flat`            |
//! | a try is taken                  | -                 | `Clear` / `Empty` | `Clear` / `Empty`  | `Clear` / `Empty`  | `Clear` / `Empty` |
//! | a try fails                     | -                 | `Failed`          | `Failed`           | `Failed`           | `Failed`          |
//! | a try is refused reduce-only    | -                 | `Refused`         | `Refused`          | `Refused`          | `Refused`         |
//! | a try gets no answer            | -                 | `Failed`          | `Failed`           | `Failed`           | `Failed`          |
//! | resting: looked up and rests    | `Empty`           | `Empty`           | `Empty`            | `Empty`            | `Empty`           |
//! | resting: rests, cancel-all owed | `Empty`           | `Clear`           | `Clear`            | `Clear`            | `Clear`           |
//! | resting: looked up, gone        | `Empty`           | `Failed`          | `Failed`           | `Failed`           | `Failed`          |
//! | resting: looked up and absent   | `Empty`           | `Failed`          | `Failed`           | `Failed`           | `Failed`          |
//! | resting: lookup given up        | `Empty`           | `Failed`          | `Failed`           | `Failed`           | `Failed`          |
//! | the venue is flat, and says so  | -                 | `Flat` / `Refused`| `Flat` / `Refused` | `Flat`             | `Flat`            |
//! | the tracker moves, same side    | `Empty`           | `Clear`           | `Failed`           | `Refused`          | `Clear` / `Empty` |
//! | the tracker is flat or flips    | `Empty`           | `Empty`           | `Empty`            | `Empty`            | `Empty`           |
//! | the strategy's `CancelAll`      | `Empty`           | `Clear` / `Empty` | `Failed` / `Empty` | `Refused` / `Empty`| `Flat` / `Empty`  |
//! | close only: a resting exit      | `Empty`           | `Empty`           | `Empty`            | `Empty`            | `Empty`           |
//! | close only: under `minQty`      | `Empty`           | `Empty`           | `Empty`            | `Empty`            | `Empty`           |
//! | resting: side taken, none owed  | `Empty`           | `Empty`           | `Empty`            | `Empty`            | `Empty`           |
//!
//! The wait doubles from `RETRY_FIRST` to `RETRY_MAX` on each try the venue
//! does not take. It starts again when the venue takes one, and after a
//! post-only race, which the next book can win.
//!
//! - A close is tried until the position is flat, and no order that adds
//!   exposure goes out while one is held. A resting exit for that side, emitted
//!   instead, empties its slot. So does a position under the venue's smallest
//!   order, which nothing can close.
//! - A resting exit is tried only while the venue lists nothing on its side.
//!   It is emptied once the venue takes it, unless a cancel-all is still owed.
//!   The strategy's `CancelAll` withdraws it: `Empty` to the runner until
//!   emitted again, when its state and wait come back.
//! - A try that gets no answer may have been carried out. A resting exit is
//!   then looked up by its client id ([`crate::unknown`]), and no other is
//!   tried until that is settled, nor until the position has been read again if
//!   the order is gone: filled or closed. The rows about a lookup follow such a
//!   try, whatever the state before it; from `Empty` there is nothing to try.
//!   Giving up cancels all, and an empty slot then takes the mirror's order on
//!   the reducing side, so that it is sent again. A close is not looked up: it
//!   never rests, and a second reduce-only close cannot flip the position, so
//!   waiting would be the worse mistake. It is sent again like after any failed
//!   try.
//! - An exit that would not reduce the position is not held. It is sent, once
//!   per `RETRY_FIRST` at most, and the venue decides.
//!
//! No try is made while the venue's rate limit lasts. Held exits live in
//! memory: a restart forgets them.

use tikr_backtest::fill_sim::FillSim;
use tikr_core::{Decimal, Price, Side, Size, Snapshot, Symbol, TimeInForce};
use tikr_strategy::Action;
use tikr_venue::{QuoteId, QuoteIntent, Venue, VenueError};
use tracing::{debug, error, info, warn};

use crate::dispatch::{Backoff, LiveDispatch, Market, RETRY_MAX, clamp_to_position};
use crate::unknown::Origin;

/// Where a held exit stands with the venue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Standing {
    /// Nothing has failed since it last worked.
    #[default]
    Clear,
    /// The last try failed.
    Failed,
    /// The venue refused it as reduce-only.
    Refused,
    /// The venue had nothing to reduce.
    Flat,
}

/// One held exit and its retry state.
#[derive(Default)]
pub(crate) struct Slot {
    intent: Option<QuoteIntent>,
    /// The strategy cancelled everything after emitting `intent` and has not
    /// emitted it again. The retry state stays.
    withdrawn: bool,
    standing: Standing,
    /// When the next try is due; `None` means at once.
    retry: Option<Backoff>,
    /// The rejection last logged.
    rejection: Option<String>,
}

impl Slot {
    pub(crate) fn standing(&self) -> Standing {
        self.standing
    }

    /// Take `intent` as the strategy's newest version of this exit.
    pub(crate) fn put(&mut self, intent: QuoteIntent) {
        self.intent = Some(intent);
        self.withdrawn = false;
    }

    /// Put an exit that has to wait: the first try comes after one delay.
    pub(crate) fn hold(&mut self, intent: QuoteIntent) {
        self.put(intent);
        if self.retry.is_none() {
            self.arm();
        }
    }

    pub(crate) fn withdraw(&mut self) {
        self.withdrawn = true;
    }

    fn wanted(&self) -> Option<&QuoteIntent> {
        self.intent.as_ref().filter(|_| !self.withdrawn)
    }

    /// The wanted exit, if it would reduce `position`.
    pub(crate) fn live(&self, position: Decimal) -> Option<&QuoteIntent> {
        self.wanted()
            .filter(|intent| reducing_side(position) == Some(intent.side))
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn due(&self) -> bool {
        self.retry.is_none_or(|retry| retry.due())
    }

    /// Count a try.
    fn arm(&mut self) {
        self.retry.get_or_insert_with(Backoff::now).arm();
    }

    /// Wait the first delay again, however long the last wait was.
    pub(crate) fn restart_clock(&mut self) {
        self.retry = None;
        self.arm();
    }

    /// What the exit waited for is done: try it at once.
    pub(crate) fn release(&mut self) {
        self.retry = None;
    }

    /// The venue has nothing to reduce. It is asked again after the longest
    /// wait: the tracker may be right, and then its size never moves.
    fn flat(&mut self) {
        self.standing = Standing::Flat;
        self.retry = Some(Backoff::after(RETRY_MAX));
    }

    /// The venue took a try.
    pub(crate) fn accepted(&mut self) {
        self.standing = Standing::Clear;
        self.rejection = None;
        self.restart_clock();
    }

    /// A try failed. False if it is the same rejection as the last one, which
    /// is not worth logging again: a size under the minimum never changes.
    pub(crate) fn failed(&mut self, error: &VenueError) -> bool {
        self.standing = match error {
            VenueError::ReduceOnlyRejected { .. } => Standing::Refused,
            _ => Standing::Failed,
        };
        let rejection = match error {
            VenueError::Rejected { reason } => Some(reason.clone()),
            _ => None,
        };
        let news = rejection.is_none() || rejection != self.rejection;
        self.rejection = rejection;
        if is_post_only_race(error) {
            self.restart_clock();
        }
        news
    }
}

/// A post-only order the book moved through before it arrived.
fn is_post_only_race(error: &VenueError) -> bool {
    let VenueError::Rejected { reason } = error else {
        return false;
    };
    reason.contains("-5022") || reason.to_ascii_lowercase().contains("post only")
}

/// One held close and one held resting exit.
#[derive(Default)]
pub(crate) struct HeldExits {
    pub(crate) close: Slot,
    pub(crate) maker: Slot,
    /// The tracker's position when last looked at.
    position: Decimal,
    /// That position is under the venue's smallest order.
    dust: bool,
    dust_logged: bool,
}

impl HeldExits {
    /// Follow the tracker: forget exits that no longer reduce its position,
    /// and try again what the venue had called flat.
    pub(crate) fn observe(&mut self, position: Decimal, min_qty: Decimal) {
        if position != self.position {
            let was_flat = self.position == Decimal::ZERO;
            self.position = position;
            self.dust_logged = false;
            let side = reducing_side(position);
            for slot in [&mut self.close, &mut self.maker] {
                if was_flat || slot.intent.as_ref().is_some_and(|i| Some(i.side) != side) {
                    slot.clear();
                } else if slot.standing == Standing::Flat {
                    slot.standing = Standing::Clear;
                    slot.retry = None;
                }
            }
        }
        self.dust = position != Decimal::ZERO && position.abs() < min_qty;
        if self.dust && self.close.intent.is_some() {
            self.drop_dust_close();
        }
    }

    /// The position is too small for any order to close.
    pub(crate) fn dust(&self) -> bool {
        self.dust
    }

    /// Nothing can close this: it leaves with the next exit, and new orders are
    /// not held back for it.
    fn drop_dust_close(&mut self) {
        self.close.clear();
        if !self.dust_logged {
            self.dust_logged = true;
            warn!(position = %self.position, "live: position under the smallest order — not closing it");
        }
    }

    /// Note what `actions` say about the close, before any of them is sent.
    /// True if they hold a close to send.
    pub(crate) fn take_in(&mut self, actions: &[Action]) -> bool {
        let mut closes = false;
        for action in actions {
            if let Action::Quote(intent) = action
                && intent.reduce_only
                && is_close(intent)
                && reducing_side(self.position) == Some(intent.side)
            {
                if self.dust {
                    self.drop_dust_close();
                } else {
                    self.close.put(intent.clone());
                    closes = true;
                }
            }
        }
        if closes {
            return true;
        }
        // A resting exit for that side is the strategy's newer decision.
        let side = self.close.wanted().map(|intent| intent.side);
        let replaced = actions.iter().any(|action| match action {
            Action::Quote(intent) | Action::Requote { intent, .. } => {
                intent.reduce_only && !is_close(intent) && Some(intent.side) == side
            }
            _ => false,
        });
        if replaced {
            self.close.clear();
        }
        false
    }
}

/// A close takes liquidity now; any other exit rests.
pub(crate) fn is_close(intent: &QuoteIntent) -> bool {
    matches!(intent.tif, TimeInForce::IOC | TimeInForce::FOK)
}

/// The side that shrinks a signed `position`, if there is one to shrink.
pub(crate) fn reducing_side(position: Decimal) -> Option<Side> {
    if position > Decimal::ZERO {
        Some(Side::Ask)
    } else if position < Decimal::ZERO {
        Some(Side::Bid)
    } else {
        None
    }
}

fn best(book: &Snapshot, side: Side) -> Option<Price> {
    let levels = match side {
        Side::Bid => &book.bids,
        Side::Ask => &book.asks,
    };
    levels.first().map(|level| level.price)
}

fn opposite(side: Side) -> Side {
    match side {
        Side::Bid => Side::Ask,
        Side::Ask => Side::Bid,
    }
}

/// How much position is left for `side` to reduce, as the venue has it.
async fn position_left<V: Venue>(
    venue: &V,
    symbol: &Symbol,
    side: Side,
) -> Result<Option<Decimal>, VenueError> {
    let size = venue.position(symbol).await?.size.0;
    Ok((reducing_side(size) == Some(side)).then(|| size.abs()))
}

/// The resting orders that were cancelled to make room for a close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cancelled {
    /// These orders, possibly none.
    Orders(Vec<QuoteId>),
    /// Every order of the symbol.
    Everything,
}

impl Cancelled {
    /// Drop them from the mirror.
    pub(crate) fn drop_from(self, fill_sim: &mut FillSim, symbol: &Symbol) {
        match self {
            Self::Orders(ids) => {
                for id in ids {
                    fill_sim.drop_quote(id);
                }
            }
            Self::Everything => fill_sim.drop_quotes_for(symbol),
        }
    }
}

/// Cancel every order resting on `side`, reduce-only or not: together they can
/// leave the venue no room for a close.
async fn cancel_resting<V: Venue>(
    venue: &V,
    symbol: &Symbol,
    side: Side,
) -> Result<Cancelled, VenueError> {
    let ids: Vec<QuoteId> = venue
        .open_orders(symbol)
        .await?
        .iter()
        .filter(|order| order.side == side)
        .map(|order| order.id)
        .collect();
    if ids.is_empty() {
        return Ok(Cancelled::Orders(ids));
    }
    for result in venue.batch_cancel(ids.clone()).await {
        match result {
            Ok(()) | Err(VenueError::UnknownQuote) => {}
            Err(e @ VenueError::RateLimited { .. }) => return Err(e),
            Err(e) => warn!(error = ?e, "live: cancel of a resting order failed"),
        }
    }
    // An adapter can answer Ok for an order this process never placed without
    // sending anything, so look again.
    let left = venue.open_orders(symbol).await?;
    if left.iter().all(|order| order.side != side) {
        return Ok(Cancelled::Orders(ids));
    }
    venue.cancel_all(symbol).await?;
    Ok(Cancelled::Everything)
}

/// [`Venue::market_close`], which is reduce-only. When the venue refuses it
/// while a position is left, cancel the orders resting on `side` and send it
/// once more.
///
/// `side` is the side of the closing order. Returns the orders that were
/// cancelled, so that a caller can forget them, and whether the close was
/// accepted. A venue with no position left to close counts as accepted.
///
/// On an error the position may still be open.
pub async fn close_at_market<V: Venue>(
    venue: &V,
    symbol: &Symbol,
    side: Side,
    qty: Size,
) -> (Cancelled, Result<(), VenueError>) {
    let mut cancelled = Cancelled::Orders(Vec::new());
    let result = close_clearing_the_way(venue, symbol, side, qty, &mut cancelled).await;
    (cancelled, result)
}

async fn close_clearing_the_way<V: Venue>(
    venue: &V,
    symbol: &Symbol,
    side: Side,
    qty: Size,
    cancelled: &mut Cancelled,
) -> Result<(), VenueError> {
    match venue.market_close(symbol, side, qty).await {
        Err(VenueError::ReduceOnlyRejected { .. }) => {}
        other => return other,
    }
    if position_left(venue, symbol, side).await?.is_none() {
        return Ok(());
    }
    match cancel_resting(venue, symbol, side).await {
        Ok(removed) => *cancelled = removed,
        Err(e) => {
            error!(error = ?e, "live: cannot cancel the orders resting against a refused market close");
            if matches!(e, VenueError::RateLimited { .. }) {
                return Err(e);
            }
        }
    }
    let Some(left) = position_left(venue, symbol, side).await? else {
        return Ok(());
    };
    venue
        .market_close(symbol, side, Size(qty.0.min(left)))
        .await
}

impl LiveDispatch {
    /// Send the held close if its turn has come.
    pub(crate) async fn retry_close<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        if self.cooling() {
            return;
        }
        let slot = &mut self.exits.close;
        if slot.live(market.position).is_none() || !slot.due() {
            return;
        }
        slot.arm();
        // The first refusal is acted on at once, later ones when due. A venue
        // that read flat is asked again before anything is sent.
        if matches!(slot.standing, Standing::Refused | Standing::Flat)
            || self
                .send_close(venue, fill_sim, market, market.position.abs())
                .await
        {
            self.clear_way_and_close(venue, fill_sim, market).await;
        }
    }

    /// Cancel what rests against the held close, then send it, if the venue
    /// still has a position for it.
    pub(crate) async fn clear_way_and_close<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        let Some(side) = self.exits.close.wanted().map(|intent| intent.side) else {
            return;
        };
        if self
            .still_to_close(venue, market.symbol, side)
            .await
            .is_none()
        {
            return;
        }
        match cancel_resting(venue, market.symbol, side).await {
            Ok(cancelled) => cancelled.drop_from(fill_sim, market.symbol),
            Err(e) => {
                error!(error = ?e, "live: cannot cancel the orders resting against a refused close — retrying both");
                self.note_rate_limit(&e);
                if self.cooling() {
                    return;
                }
            }
        }
        // An order that was already gone may have been the exit, filled.
        if let Some(left) = self.still_to_close(venue, market.symbol, side).await {
            self.send_close(venue, fill_sim, market, left).await;
        }
    }

    /// The venue's position left for the held close, if any.
    async fn still_to_close<V: Venue>(
        &mut self,
        venue: &V,
        symbol: &Symbol,
        side: Side,
    ) -> Option<Decimal> {
        match position_left(venue, symbol, side).await {
            Ok(Some(left)) => Some(left),
            Ok(None) => {
                self.exits.close.flat();
                None
            }
            Err(e) => {
                error!(error = ?e, "live: cannot read the position to retry a refused close");
                self.note_rate_limit(&e);
                None
            }
        }
    }

    /// Send the held close at the current touch. True if the venue refused it
    /// as reduce-only.
    async fn send_close<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
        position: Decimal,
    ) -> bool {
        let Some(mut intent) = self.exits.close.wanted().cloned() else {
            return false;
        };
        if let Some(touch) = best(market.book, opposite(intent.side)) {
            intent.price = touch;
        }
        intent.size = Size(intent.size.0.min(position));
        self.sent_since_cancel_all = true;
        match venue.quote(intent.clone()).await {
            Ok(id) => {
                info!(side = ?intent.side, price = %intent.price.0, size = %intent.size.0, "live: close sent again");
                self.exits.close.accepted();
                fill_sim.enqueue_place_with_id(intent, market.ts, id);
                false
            }
            Err(e) => {
                if self.exits.close.failed(&e) {
                    error!(error = ?e, side = ?intent.side, "live: close not accepted — position still open");
                } else {
                    debug!(error = ?e, "live: close rejected again");
                }
                self.note_rate_limit(&e);
                matches!(e, VenueError::ReduceOnlyRejected { .. })
            }
        }
    }

    /// Send the held resting exit if the venue lists nothing on its side and
    /// its turn has come.
    pub(crate) async fn retry_maker_exit<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        if self.cooling() {
            return;
        }
        let slot = &mut self.exits.maker;
        let Some(mut intent) = slot.live(market.position).cloned() else {
            return;
        };
        // An exit that got no answer may rest, and one that left the book may
        // have filled: no other goes out until that is known.
        if !slot.due() || self.unknown.exit_open(intent.side) || self.unknown.position_stale() {
            return;
        }
        slot.arm();
        let read_first = matches!(slot.standing, Standing::Refused | Standing::Flat);
        let side = intent.side;
        // The venue says what rests, not the mirror, which can miss an order
        // or keep one that is gone.
        match venue.open_orders(market.symbol).await {
            Ok(orders) if orders.iter().any(|order| order.side == side) => {
                // An order that is owed a cancel is not one to rely on.
                if !self.owes_cancel() {
                    self.exits.maker.clear();
                }
                return;
            }
            Ok(_) => {}
            Err(e) => {
                warn!(error = ?e, "live: cannot list orders to retry an exit");
                self.note_rate_limit(&e);
                return;
            }
        }
        intent = clamp_to_position(intent, market.position);
        if read_first {
            match position_left(venue, market.symbol, side).await {
                Ok(Some(left)) => intent.size = Size(intent.size.0.min(left)),
                Ok(None) => {
                    self.exits.maker.flat();
                    return;
                }
                Err(e) => {
                    warn!(error = ?e, "live: cannot read the position to retry an exit");
                    self.note_rate_limit(&e);
                    return;
                }
            }
        }
        // The book may have moved through the price since it was held.
        if intent.tif == TimeInForce::PostOnly
            && let Some(cross) = best(market.book, opposite(side))
            && let Some(touch) = best(market.book, side)
        {
            let crosses = match side {
                Side::Bid => intent.price.0 >= cross.0,
                Side::Ask => intent.price.0 <= cross.0,
            };
            if crosses {
                intent.price = touch;
            }
        }
        self.sent_since_cancel_all = true;
        match venue.quote(intent.clone()).await {
            Ok(id) => {
                info!(side = ?side, price = %intent.price.0, size = %intent.size.0, "live: held exit placed");
                fill_sim.enqueue_place_with_id(intent, market.ts, id);
                // A cancel-all still owed will remove it, so keep the copy.
                if self.owes_cancel_all() {
                    self.exits.maker.accepted();
                } else {
                    self.exits.maker.clear();
                }
            }
            Err(e) => {
                warn!(error = ?e, side = ?side, "live: held exit not accepted");
                self.note_rate_limit(&e);
                self.unknown.track_if_unknown(&e, &intent, Origin::Strategy);
                self.exits.maker.failed(&e);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::tests::{Bench, network, refused};
    use crate::runner::tests::Op;
    use crate::unknown::tests::unanswered;
    use crate::unknown::{LANDING_WINDOW, LOOKUP_TRIES};
    use tikr_venue::OrderState;

    /// `None` is `Empty`: nothing the runner would send.
    type State = Option<Standing>;

    const EMPTY: State = None;
    const CLEAR: State = Some(Standing::Clear);
    const FAILED: State = Some(Standing::Failed);
    const REFUSED: State = Some(Standing::Refused);
    const FLAT: State = Some(Standing::Flat);

    #[derive(Debug, Clone, Copy)]
    enum Event {
        Emitted,
        Taken,
        Fails,
        Refuses,
        VenueFlat,
        Moves,
        GoesFlat,
        Flips,
        CancelAll,
        RestingExit,
        TooSmall,
        ListsOrder,
        NoAnswer,
        LookedUpResting,
        RestsCancelOwed,
        LookedUpGone,
        GivenUp,
        LookedUpAbsent,
    }

    /// The state after an event, for each state before it, in this order.
    const FROM: [State; 5] = [EMPTY, CLEAR, FAILED, REFUSED, FLAT];
    type Row = (Event, [State; 5]);

    const CLOSE: &[Row] = &[
        (Event::Emitted, [CLEAR, CLEAR, FAILED, REFUSED, FLAT]),
        (Event::Taken, [EMPTY, CLEAR, CLEAR, CLEAR, CLEAR]),
        (Event::Fails, [EMPTY, FAILED, FAILED, FAILED, FAILED]),
        (Event::Refuses, [EMPTY, REFUSED, REFUSED, REFUSED, REFUSED]),
        (Event::NoAnswer, [EMPTY, FAILED, FAILED, FAILED, FAILED]),
        (Event::VenueFlat, [EMPTY, FLAT, FLAT, FLAT, FLAT]),
        (Event::Moves, [EMPTY, CLEAR, FAILED, REFUSED, CLEAR]),
        (Event::GoesFlat, [EMPTY; 5]),
        (Event::Flips, [EMPTY; 5]),
        (Event::CancelAll, [EMPTY, CLEAR, FAILED, REFUSED, FLAT]),
        (Event::RestingExit, [EMPTY; 5]),
        (Event::TooSmall, [EMPTY; 5]),
    ];

    const RESTING: &[Row] = &[
        (Event::Emitted, [EMPTY, EMPTY, FAILED, REFUSED, FLAT]),
        (Event::Taken, [EMPTY; 5]),
        (Event::Fails, [EMPTY, FAILED, FAILED, FAILED, FAILED]),
        (Event::Refuses, [EMPTY, REFUSED, REFUSED, REFUSED, REFUSED]),
        (Event::VenueFlat, [EMPTY, REFUSED, REFUSED, FLAT, FLAT]),
        (Event::Moves, [EMPTY, CLEAR, FAILED, REFUSED, EMPTY]),
        (Event::GoesFlat, [EMPTY; 5]),
        (Event::Flips, [EMPTY; 5]),
        (Event::CancelAll, [EMPTY; 5]),
        (Event::ListsOrder, [EMPTY; 5]),
        (Event::NoAnswer, [EMPTY, FAILED, FAILED, FAILED, FAILED]),
        (Event::LookedUpResting, [EMPTY; 5]),
        (Event::RestsCancelOwed, [EMPTY, CLEAR, CLEAR, CLEAR, CLEAR]),
        (Event::LookedUpGone, [EMPTY, FAILED, FAILED, FAILED, FAILED]),
        (
            Event::LookedUpAbsent,
            [EMPTY, FAILED, FAILED, FAILED, FAILED],
        ),
        (Event::GivenUp, [EMPTY, FAILED, FAILED, FAILED, FAILED]),
    ];

    fn slot(exits: &mut HeldExits, close: bool) -> &mut Slot {
        if close {
            &mut exits.close
        } else {
            &mut exits.maker
        }
    }

    /// Put the bench's slot in `state`, its next try not yet due.
    async fn holding(close: bool, state: State) -> Bench {
        let mut bench = Bench::long();
        bench.run(Vec::new()).await;
        let intent = if close {
            bench.intent(Side::Ask, 100, TimeInForce::IOC, true)
        } else {
            bench.intent(Side::Ask, 101, TimeInForce::PostOnly, true)
        };
        if let Some(standing) = state {
            let slot = slot(&mut bench.live.exits, close);
            slot.put(intent);
            slot.restart_clock();
            match standing {
                Standing::Clear => {}
                Standing::Failed => {
                    slot.failed(&network());
                }
                Standing::Refused => {
                    slot.failed(&refused());
                }
                Standing::Flat => slot.flat(),
            }
        }
        bench
    }

    /// Let the longest wait pass, then give the runner its turn.
    async fn when_due(bench: &mut Bench) {
        tokio::time::advance(RETRY_MAX).await;
        bench.run(Vec::new()).await;
    }

    async fn apply(event: Event, close: bool, bench: &mut Bench) {
        match event {
            Event::Emitted => {
                let action = if close { bench.stop() } else { bench.exit(101) };
                bench.run(vec![action]).await;
            }
            Event::Taken => when_due(bench).await,
            Event::Fails => {
                bench.venue.fail(Op::Quote, network());
                when_due(bench).await;
            }
            Event::Refuses => {
                // A close is sent once more as soon as it is first refused.
                bench.venue.fail(Op::Quote, refused());
                bench.venue.fail(Op::Quote, refused());
                when_due(bench).await;
            }
            Event::VenueFlat => {
                *bench.venue.position.lock().unwrap() = Decimal::ZERO;
                bench.venue.fail(Op::Quote, refused());
                when_due(bench).await;
            }
            Event::Moves => {
                bench.position = Decimal::new(5, 1);
                *bench.venue.position.lock().unwrap() = bench.position;
                bench.run(Vec::new()).await;
            }
            Event::GoesFlat => {
                bench.position = Decimal::ZERO;
                bench.run(Vec::new()).await;
            }
            Event::Flips => {
                bench.position = -Decimal::ONE;
                bench.run(Vec::new()).await;
            }
            Event::CancelAll => bench.run(vec![Action::CancelAll]).await,
            Event::RestingExit => {
                let action = bench.exit(101);
                bench.run(vec![action]).await;
            }
            Event::TooSmall => {
                bench.min_qty = Decimal::from(2);
                bench.run(Vec::new()).await;
            }
            Event::ListsOrder => {
                bench.rest_exit();
                when_due(bench).await;
            }
            Event::NoAnswer => {
                bench.venue.fail(Op::Quote, unanswered());
                when_due(bench).await;
            }
            Event::LookedUpResting => {
                bench.venue.fail(Op::Quote, unanswered());
                when_due(bench).await;
                *bench.venue.status.lock().unwrap() = OrderState::Resting(QuoteId::new());
                tokio::time::advance(LANDING_WINDOW).await;
                bench.run(Vec::new()).await;
            }
            Event::RestsCancelOwed => {
                for _ in 0..4 {
                    bench.venue.fail(Op::CancelAll, network());
                }
                bench.live.owe_cancel_all();
                bench.venue.fail(Op::Quote, unanswered());
                when_due(bench).await;
                *bench.venue.status.lock().unwrap() = OrderState::Resting(QuoteId::new());
                tokio::time::advance(LANDING_WINDOW).await;
                bench.run(Vec::new()).await;
            }
            Event::LookedUpGone => {
                bench.venue.fail(Op::Quote, unanswered());
                when_due(bench).await;
                *bench.venue.status.lock().unwrap() = OrderState::Closed(QuoteId::new());
                tokio::time::advance(LANDING_WINDOW).await;
                bench.run(Vec::new()).await;
            }
            Event::GivenUp => {
                bench.venue.fail(Op::Quote, unanswered());
                when_due(bench).await;
                for _ in 0..LOOKUP_TRIES {
                    bench.venue.fail(
                        Op::Status,
                        VenueError::Rejected {
                            reason: "bad request".into(),
                        },
                    );
                }
                for _ in 0..LOOKUP_TRIES {
                    when_due(bench).await;
                }
            }
            Event::LookedUpAbsent => {
                bench.venue.fail(Op::Quote, unanswered());
                when_due(bench).await;
                tokio::time::advance(LANDING_WINDOW).await;
                bench.run(Vec::new()).await;
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn every_cell_of_the_state_table_holds() {
        for (close, table) in [(true, CLOSE), (false, RESTING)] {
            for &(event, after) in table {
                for (before, expected) in FROM.into_iter().zip(after) {
                    let mut bench = holding(close, before).await;
                    bench.sent();
                    apply(event, close, &mut bench).await;
                    let slot = slot(&mut bench.live.exits, close);
                    let state = slot.wanted().map(|_| slot.standing);
                    assert_eq!(state, expected, "close {close}, {event:?} on {before:?}");
                    // No held state lasts for ever: time alone gets it sent.
                    if matches!(event, Event::Taken) {
                        assert_eq!(
                            !bench.sent().is_empty(),
                            before.is_some(),
                            "close {close}, {before:?}"
                        );
                    }
                }
            }
        }
    }
}
