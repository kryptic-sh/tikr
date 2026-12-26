//! Reduce-only exits the runner still owes the venue.
//!
//! The runner never invents an exit: it only sends one a strategy emitted, or
//! priced when asked after its orders were cancelled ([`crate::exit_due`]).
//! There is one [`Slot`] for a close (IOC or FOK) and one for a resting exit,
//! and each is in one [`Standing`]:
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
//! | Event                            | `Empty`            | `Clear`            | `Failed`           | `Refused`           | `Flat`            |
//! | -------------------------------- | ------------------ | ------------------ | ------------------ | ------------------- | ----------------- |
//! | emitted, reducing the position   | `Clear` / `Empty`  | `Clear` / `Empty`  | `Failed`           | `Refused`           | `Flat`            |
//! | emitted in a rate-limit cooldown | `Clear`            | `Clear`            | `Failed`           | `Refused`           | `Flat`            |
//! | emitted, and rejected            | `Failed`           | `Failed`           | `Failed`           | `Refused`           | `Flat`            |
//! | a try is taken                   | -                  | `Clear` / `Empty`  | `Clear` / `Empty`  | `Clear` / `Empty`   | `Clear` / `Empty` |
//! | a try fails                      | -                  | `Failed`           | `Failed`           | `Failed`            | `Failed`          |
//! | a try is refused reduce-only     | -                  | `Refused`          | `Refused`          | `Refused`           | `Refused`         |
//! | a try gets no answer             | -                  | `Failed`           | `Failed`           | `Failed`            | `Failed`          |
//! | resting: priced when asked       | `Clear`            | `Clear`            | `Failed`           | `Refused`           | `Flat`            |
//! | resting: looked up and rests     | `Empty`            | `Empty`            | `Empty`            | `Empty`             | `Empty`           |
//! | resting: rests, cancel-all owed  | `Empty`            | `Clear`            | `Clear`            | `Clear`             | `Clear`           |
//! | resting: looked up, gone         | `Empty`            | `Failed`           | `Failed`           | `Failed`            | `Failed`          |
//! | resting: looked up and absent    | `Empty`            | `Failed`           | `Failed`           | `Failed`            | `Failed`          |
//! | resting: lookup given up         | `Empty`            | `Failed`           | `Failed`           | `Failed`            | `Failed`          |
//! | the venue is flat, and says so   | -                  | `Flat` / `Refused` | `Flat` / `Refused` | `Flat`              | `Flat`            |
//! | the tracker moves, same side     | `Empty`            | `Clear`            | `Failed`           | `Refused`           | `Clear` / `Empty` |
//! | the tracker is flat or flips     | `Empty`            | `Empty`            | `Empty`            | `Empty`             | `Empty`           |
//! | the strategy's `CancelAll`       | `Empty`            | `Clear` / `Empty`  | `Failed` / `Empty` | `Refused` / `Empty` | `Flat` / `Empty`  |
//! | close only: a resting exit       | `Empty`            | `Empty`            | `Empty`            | `Empty`             | `Empty`           |
//! | close only: under `minQty`       | `Empty`            | `Empty`            | `Empty`            | `Empty`             | `Empty`           |
//! | resting: side taken, none owed   | `Empty`            | `Empty`            | `Empty`            | `Empty`             | `Empty`           |
//! | no flag: taken                   | `Empty`            | `Clear` / `Empty`  | `Failed` / `Empty` | `Refused` / `Empty` | `Flat` / `Empty`  |
//! | no flag: rejected                | `Empty` / `Failed` | `Clear` / `Failed` | `Failed`           | `Refused`           | `Flat`            |
//! | no flag: kept back               | `Empty` / `Clear`  | `Clear`            | `Failed`           | `Refused`           | `Flat`            |
//! | no flag, over a flagged exit     | -                  | `Clear`            | `Failed`           | `Refused`           | `Flat`            |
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
//! - The runner's orders, the take-profit and a bagger order, are not orders on
//!   the exit's side: they give way. While nothing else is listed there, or
//!   while one of them has had no answer, those listed are cancelled and the
//!   exit waits, at the first delay. No take-profit is placed while a resting
//!   exit waits here, and one that rests is cancelled. It comes back once no
//!   exit waits, also where the exit was given up.
//! - While the bagger empties the bag ([`crate::bagger_order`]) no resting exit
//!   goes out or is asked for, and no order without the flag is held. A full
//!   flatten takes the exit's place, and gives way to none.
//! - An exit priced when asked ([`crate::exit_due`]) is flagged and does not
//!   replace a flagged one. None is asked for while a close is held, or for
//!   dust.
//! - A try that gets no answer may have been carried out. A resting exit is
//!   then looked up by its client id ([`crate::unknown`]), and no other is
//!   tried until that is settled, nor until the position has been read again if
//!   the order is gone: filled or closed. The rows about a lookup follow such a
//!   try, whatever the state before it; from `Empty` there is nothing to try.
//!   Giving up cancels all, and the slot then takes the mirror's order on the
//!   reducing side, so that it is sent again: a flagged one unless the slot
//!   holds one already, else any if the slot is empty. A close is not looked
//!   up: it never rests, and a second reduce-only close cannot flip the
//!   position, so waiting would be the worse mistake. It is sent again like
//!   after any failed try.
//! - A requoted exit whose order is gone is held like a rejected one. No try is
//!   made until the position has been read, as it may have been filled.
//! - An order without the reduce-only flag that would rest on the reducing side
//!   is an exit too ("no flag"). It goes out under the rules for new orders.
//!   When it is rejected or kept back (a cooldown, its side locked out, a cancel
//!   owed, an order unanswered) it is held reduce-only, and tries cut it to the
//!   position. Of several in one batch the one nearest the market is held, and
//!   no other. None is held while a close is, or for dust.
//! - A flagged held exit is for the position, an order without the flag may be
//!   one entry of it: that order does not replace it in the slot, whether
//!   rejected, kept back or taken. The exit is still given up once such an order
//!   is found resting on its side, as for any order there. The other "no flag"
//!   rows are about an exit held without the flag, or none.
//! - An exit that would not reduce the position is not held. It is sent, once
//!   per `RETRY_FIRST` at most, and the venue decides.
//!
//! No try is made while the venue's rate limit lasts. Held exits live in
//! memory: a restart forgets them.

use tikr_backtest::fill_sim::FillSim;
use tikr_core::{
    Decimal,
    Price,
    Side,
    Size,
    Snapshot,
    Symbol,
    TimeInForce,
};
use tikr_strategy::Action;
use tikr_venue::{
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tracing::{
    debug,
    error,
    info,
    warn,
};

use crate::dispatch::{
    Backoff,
    LiveDispatch,
    Market,
    RETRY_MAX,
    clamp_to_position,
};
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
    /// Held reduce-only, whoever flagged it.
    intent: Option<QuoteIntent>,
    /// `intent` came flagged: from the strategy, or from the mirror as an order
    /// that rests reduce-only.
    flagged: bool,
    /// The strategy cancelled everything after emitting `intent` and has not
    /// emitted it again. The retry state stays.
    withdrawn: bool,
    standing: Standing,
    /// When the next try is due; `None` means at once.
    retry: Option<Backoff>,
    /// The rejection last logged.
    rejection: Option<String>,
    /// That the wait has grown to its longest has been logged.
    stuck_logged: bool,
}

impl Slot {
    pub(crate) fn standing(&self) -> Standing {
        self.standing
    }

    /// Take `intent` as the strategy's newest version of this exit.
    pub(crate) fn put(&mut self, intent: QuoteIntent) {
        self.flagged = intent.reduce_only;
        self.intent = Some(QuoteIntent {
            reduce_only: true,
            ..intent
        });
        self.withdrawn = false;
    }

    /// Whether the exit wanted here came flagged.
    pub(crate) fn holds_flagged(&self) -> bool {
        self.flagged && self.wanted().is_some()
    }

    /// Whether the exit wanted here outranks `intent`, which then does not
    /// replace it: the one is flagged and the other not. A flagged exit is for
    /// the position, an order without the flag may be one entry of it.
    pub(crate) fn outranks(&self, intent: &QuoteIntent) -> bool {
        !intent.reduce_only && self.holds_flagged()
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
        self.stuck_logged = false;
        self.restart_clock();
    }

    /// True once, when the next wait is the longest there is.
    fn newly_stuck(&mut self) -> bool {
        let stuck = self.retry.is_some_and(|retry| retry.longest());
        stuck && !std::mem::replace(&mut self.stuck_logged, true)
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
pub(crate) fn is_post_only_race(error: &VenueError) -> bool {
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

/// Whether `intent` would rest on the side that reduces `position`.
pub(crate) fn rests_against(intent: &QuoteIntent, position: Decimal) -> bool {
    !is_close(intent) && reducing_side(position) == Some(intent.side)
}

/// Keep in `nearest` the one of two exits on a side that is nearer the market.
pub(crate) fn keep_nearest<T>(nearest: &mut Option<(QuoteIntent, T)>, exit: QuoteIntent, with: T) {
    let nearer = nearest.as_ref().is_none_or(|(held, _)| match exit.side {
        Side::Ask => exit.price.0 < held.price.0,
        Side::Bid => exit.price.0 > held.price.0,
    });
    if nearer {
        *nearest = Some((exit, with));
    }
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
/// leave the venue no room for a close. `cancelled` says what was cancelled,
/// also when a later step fails.
async fn cancel_resting<V: Venue>(
    venue: &V,
    symbol: &Symbol,
    side: Side,
    cancelled: &mut Cancelled,
) -> Result<(), VenueError> {
    let ids: Vec<QuoteId> = venue
        .open_orders(symbol)
        .await?
        .iter()
        .filter(|order| order.side == side)
        .map(|order| order.id)
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let results = venue.batch_cancel(ids.clone()).await;
    let gone = ids
        .iter()
        .zip(&results)
        .filter(|(_, result)| matches!(result, Ok(()) | Err(VenueError::UnknownQuote)))
        .map(|(id, _)| *id)
        .collect();
    *cancelled = Cancelled::Orders(gone);
    for result in results {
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
        *cancelled = Cancelled::Orders(ids);
        return Ok(());
    }
    venue.cancel_all(symbol).await?;
    *cancelled = Cancelled::Everything;
    Ok(())
}

/// [`Venue::market_close`], which is reduce-only. When the venue refuses it
/// while a position is left, cancel the orders resting on `side` and send it
/// once more.
///
/// `side` is the side of the closing order. Returns the orders that were
/// cancelled, so that a caller can forget them, and whether the close was
/// accepted, with the id its fills carry. A venue with no position left to
/// close counts as accepted, with no id.
///
/// On an error the position may still be open.
pub async fn close_at_market<V: Venue>(
    venue: &V,
    symbol: &Symbol,
    side: Side,
    qty: Size,
) -> (Cancelled, Result<Option<QuoteId>, VenueError>) {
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
) -> Result<Option<QuoteId>, VenueError> {
    match venue.market_close(symbol, side, qty).await {
        Err(VenueError::ReduceOnlyRejected { .. }) => {}
        other => return other.map(Some),
    }
    if position_left(venue, symbol, side).await?.is_none() {
        return Ok(None);
    }
    if let Err(e) = cancel_resting(venue, symbol, side, cancelled).await {
        error!(error = ?e, "live: cannot cancel the orders resting against a refused market close");
        if matches!(e, VenueError::RateLimited { .. }) {
            return Err(e);
        }
    }
    let Some(left) = position_left(venue, symbol, side).await? else {
        return Ok(None);
    };
    venue
        .market_close(symbol, side, Size(qty.0.min(left)))
        .await
        .map(Some)
}

impl LiveDispatch {
    /// The exit to hold for an order without the flag that did not go out: that
    /// order, if it would rest on the side that reduces the position. The slot
    /// makes it reduce-only, and each try cuts it to the position. None while a
    /// close or a flagged exit is held, which it does not replace, or for dust.
    pub(crate) fn unflagged_exit(
        &self,
        intent: &QuoteIntent,
        market: &Market<'_>,
    ) -> Option<QuoteIntent> {
        let wanted = !intent.reduce_only
            && rests_against(intent, market.position)
            && !self.exits.dust()
            && self.exits.close.live(market.position).is_none()
            && !self.exits.maker.outranks(intent);
        wanted.then(|| intent.clone())
    }

    /// Hold the exit among orders that a cooldown or a withheld state keeps from
    /// going out.
    pub(crate) fn hold_skipped(
        &mut self,
        intents: impl IntoIterator<Item = QuoteIntent>,
        market: &Market<'_>,
    ) {
        let mut nearest = None;
        for intent in intents {
            if intent.reduce_only {
                if rests_against(&intent, market.position) {
                    self.exits.maker.put(intent);
                }
            } else if !self.flattening
                && let Some(exit) = self.unflagged_exit(&intent, market)
            {
                // Not while the bagger empties the bag: it would be no more
                // than an order of a grid that was cancelled.
                keep_nearest(&mut nearest, exit, ());
            }
        }
        // A flagged exit may have been held since this one was picked.
        if let Some((exit, ())) = nearest
            && !self.exits.maker.outranks(&exit)
        {
            // A cooldown only delays the first try.
            if self.cooling() {
                self.exits.maker.put(exit);
            } else {
                self.exits.maker.hold(exit);
            }
        }
    }

    /// Hold an exit the venue did not take, unless a flagged one outranks it.
    pub(crate) fn hold_rejected(&mut self, exit: QuoteIntent, error: &VenueError) {
        let slot = &mut self.exits.maker;
        if slot.outranks(&exit) {
            return;
        }
        slot.put(exit);
        // Only the first rejection starts a wait: a strategy that repeats the
        // order must not push the try back for ever.
        if slot.standing == Standing::Clear {
            warn!(error = ?error, "live: exit not accepted — holding it to try again");
            slot.failed(error);
            slot.restart_clock();
        }
    }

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
    /// still has a position for it. Nothing is asked in a rate limit, which
    /// another order of the close's batch may have met.
    pub(crate) async fn clear_way_and_close<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        market: &Market<'_>,
    ) {
        let Some(side) = self.exits.close.wanted().map(|intent| intent.side) else {
            return;
        };
        if self.cooling() {
            return;
        }
        if self
            .still_to_close(venue, market.symbol, side)
            .await
            .is_none()
        {
            return;
        }
        let mut cancelled = Cancelled::Orders(Vec::new());
        let result = cancel_resting(venue, market.symbol, side, &mut cancelled).await;
        cancelled.drop_from(fill_sim, market.symbol);
        if let Err(e) = result {
            error!(error = ?e, "live: cannot cancel the orders resting against a refused close — retrying both");
            self.note_rate_limit(&e);
            if self.cooling() {
                return;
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
        if self.cooling() || self.flattening {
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
                // The runner's orders are no exit of the strategy's: they give
                // way, and the exit goes out once they are off the book. One
                // with no answer may be what is listed, under an id nothing
                // names yet.
                let on_side: Vec<QuoteId> = orders
                    .iter()
                    .filter(|order| order.side == side)
                    .map(|order| order.id)
                    .collect();
                let of_runner: Vec<QuoteId> = on_side
                    .iter()
                    .copied()
                    .filter(|id| fill_sim.is_manager(*id))
                    .collect();
                if self.unknown.holds(Origin::TakeProfit)
                    || self.unknown.holds(Origin::Bagger)
                    || of_runner.len() == on_side.len()
                {
                    self.cancel(of_runner, venue, fill_sim).await;
                    self.exits.maker.restart_clock();
                    return;
                }
                // An order that is owed a cancel is not one to rely on.
                if !self.owes_cancel() {
                    let listed: Decimal = orders
                        .iter()
                        .filter(|order| order.side == side)
                        .map(|order| order.size.0)
                        .sum();
                    if listed < market.position.abs() {
                        warn!(side = ?side, listed = %listed, position = %market.position, "live: the orders on the exit side are under the position — held exit given up");
                    }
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
                self.note_rate_limit(&e);
                self.unknown.track_if_unknown(&e, &intent, Origin::Strategy);
                if self.exits.maker.failed(&e) {
                    warn!(error = ?e, side = ?side, "live: held exit not accepted");
                } else {
                    debug!(error = ?e, "live: held exit rejected again");
                }
                if self.exits.maker.newly_stuck() {
                    error!(error = ?e, side = ?side, "live: held exit still not accepted — the position has no exit, and no take-profit");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::MAX_FAILS_PER_SIDE;
    use crate::dispatch::tests::{
        Bench,
        network,
        refused,
    };
    use crate::runner::tests::{
        Call,
        Op,
    };
    use crate::unknown::tests::unanswered;
    use crate::unknown::{
        LANDING_WINDOW,
        LOOKUP_TRIES,
    };
    use std::time::Duration;
    use tikr_strategy::{
        LadderReentry,
        LadderReentryConfig,
        MicroMeanReversion,
        MicroMeanReversionConfig,
        SimpleGap,
        SimpleGapConfig,
        Strategy,
    };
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
        EmittedCooling,
        EmittedRejected,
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
        UnflaggedTaken,
        UnflaggedRejected,
        UnflaggedKeptBack,
        OverFlaggedTaken,
        OverFlaggedRejected,
        OverFlaggedKeptBack,
    }

    /// The state after an event, for each state before it, in this order.
    const FROM: [State; 5] = [EMPTY, CLEAR, FAILED, REFUSED, FLAT];
    type Row = (Event, [State; 5]);

    const CLOSE: &[Row] = &[
        (Event::Emitted, [CLEAR, CLEAR, FAILED, REFUSED, FLAT]),
        (Event::EmittedCooling, [CLEAR, CLEAR, FAILED, REFUSED, FLAT]),
        (
            Event::EmittedRejected,
            [FAILED, FAILED, FAILED, REFUSED, FLAT],
        ),
        (Event::UnflaggedTaken, [EMPTY, CLEAR, FAILED, REFUSED, FLAT]),
        (
            Event::UnflaggedRejected,
            [EMPTY, CLEAR, FAILED, REFUSED, FLAT],
        ),
        (
            Event::UnflaggedKeptBack,
            [EMPTY, CLEAR, FAILED, REFUSED, FLAT],
        ),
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
        (Event::EmittedCooling, [CLEAR, CLEAR, FAILED, REFUSED, FLAT]),
        (
            Event::EmittedRejected,
            [FAILED, FAILED, FAILED, REFUSED, FLAT],
        ),
        (Event::UnflaggedTaken, [EMPTY; 5]),
        (
            Event::UnflaggedRejected,
            [FAILED, FAILED, FAILED, REFUSED, FLAT],
        ),
        (
            Event::UnflaggedKeptBack,
            [CLEAR, CLEAR, FAILED, REFUSED, FLAT],
        ),
        (
            Event::OverFlaggedTaken,
            [EMPTY, CLEAR, FAILED, REFUSED, FLAT],
        ),
        (
            Event::OverFlaggedRejected,
            [FAILED, CLEAR, FAILED, REFUSED, FLAT],
        ),
        (
            Event::OverFlaggedKeptBack,
            [CLEAR, CLEAR, FAILED, REFUSED, FLAT],
        ),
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

    /// Put the bench's slot in `state`, its next try not yet due. A resting
    /// exit is held as the strategy sent it: flagged, or not.
    async fn holding(close: bool, state: State, flagged: bool) -> Bench {
        let mut bench = Bench::long();
        bench.run(Vec::new()).await;
        let intent = if close {
            bench.intent(Side::Ask, 100, TimeInForce::IOC, true)
        } else {
            bench.intent(Side::Ask, 101, TimeInForce::PostOnly, flagged)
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
        let emitted = |bench: &Bench| if close { bench.stop() } else { bench.exit(101) };
        match event {
            Event::Emitted => {
                let action = emitted(bench);
                bench.run(vec![action]).await;
            }
            Event::EmittedCooling => {
                bench.live.note_rate_limit(&limited());
                let action = emitted(bench);
                bench.run(vec![action]).await;
            }
            Event::EmittedRejected => {
                bench.venue.fail(Op::Quote, rejected());
                let action = emitted(bench);
                bench.run(vec![action]).await;
            }
            Event::UnflaggedTaken | Event::OverFlaggedTaken => {
                let action = unflagged(bench, 101);
                bench.run(vec![action]).await;
            }
            Event::UnflaggedRejected | Event::OverFlaggedRejected => {
                bench.venue.fail(Op::Quote, rejected());
                let action = unflagged(bench, 101);
                bench.run(vec![action]).await;
            }
            Event::UnflaggedKeptBack | Event::OverFlaggedKeptBack => {
                bench.live.note_rate_limit(&limited());
                let action = unflagged(bench, 101);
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
                    let without_flag = matches!(
                        event,
                        Event::UnflaggedTaken | Event::UnflaggedRejected | Event::UnflaggedKeptBack
                    );
                    let mut bench = holding(close, before, !without_flag).await;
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

    fn rejected() -> VenueError {
        VenueError::Rejected {
            reason: "binance error (code -2019): Margin is insufficient.".into(),
        }
    }

    fn limited() -> VenueError {
        VenueError::RateLimited {
            retry_after_ms: 5_000,
        }
    }

    /// A resting ask without the reduce-only flag.
    fn unflagged(bench: &Bench, price: i64) -> Action {
        Action::Quote(bench.intent(Side::Ask, price, TimeInForce::PostOnly, false))
    }

    /// A resting order: reduce-only, price and size.
    type Ask = (bool, Decimal, Decimal);

    /// The asks sent since the last look.
    fn asks(bench: &Bench) -> Vec<Ask> {
        bench
            .venue
            .log
            .lock()
            .unwrap()
            .drain(..)
            .filter_map(|call| match call {
                Call::Quote(q) if q.side == Side::Ask => Some((q.reduce_only, q.price.0, q.size.0)),
                _ => None,
            })
            .collect()
    }

    async fn asks_after(bench: &mut Bench, seconds: u64) -> Vec<Ask> {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        bench.run(Vec::new()).await;
        asks(bench)
    }

    fn simple_gap() -> SimpleGap {
        SimpleGap::new(SimpleGapConfig {
            notional_per_order: Decimal::from(50),
            gap_bps: 100,
        })
    }

    fn micro_mean_reversion() -> MicroMeanReversion {
        MicroMeanReversion::new(MicroMeanReversionConfig {
            notional_per_order: Decimal::from(50),
            trigger_bps: 10,
            entry_bps: 10,
            exit_bps: 100,
            max_open_entries: 1,
            confirm_touch: false,
            tp_relax_trigger_bps: 0,
            tp_relax_floor_bps: 0,
            add_block_bps: 0,
            entry_cooldown_ms: 0,
            entry_from_touch: false,
        })
    }

    /// What a strategy that posts an exit on a fill does with one, and the price
    /// and size of the ask in it: with the flag, or without.
    fn on_a_fill(bench: &Bench, flagged: bool) -> (Vec<Action>, Decimal, Decimal) {
        let actions = if flagged {
            bench.react(&mut micro_mean_reversion(), Some(Side::Bid))
        } else {
            bench.react(&mut simple_gap(), Some(Side::Bid))
        };
        let (price, size) = actions
            .iter()
            .find_map(|action| match action {
                Action::Quote(q) if q.side == Side::Ask => {
                    assert_eq!(q.reduce_only, flagged);
                    Some((q.price.0, q.size.0))
                }
                _ => None,
            })
            .expect("an ask on a fill");
        (actions, price, size)
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_exit_is_tried_again_at_the_bounded_rate() {
        for flagged in [true, false] {
            let mut bench = Bench::long();
            let (actions, price, size) = on_a_fill(&bench, flagged);
            // Every order of the fill: the exit, and the entry beside it if any.
            for action in &actions {
                if matches!(action, Action::Quote(_)) {
                    bench.venue.fail(Op::Quote, rejected());
                }
            }
            bench.run(actions).await;
            assert_eq!(asks(&bench), [(flagged, price, size)]);
            bench.run(Vec::new()).await;
            assert!(asks(&bench).is_empty(), "not before its turn: {flagged}");

            let exit = [(true, price, size)];
            bench.venue.fail(Op::Quote, network());
            assert_eq!(asks_after(&mut bench, 1).await, exit, "{flagged}");
            assert!(
                asks_after(&mut bench, 1).await.is_empty(),
                "the wait doubles"
            );
            assert_eq!(asks_after(&mut bench, 1).await, exit, "{flagged}");
            assert!(asks_after(&mut bench, 60).await.is_empty(), "{flagged}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_exit_is_not_tried_while_one_rests() {
        for flagged in [true, false] {
            let mut bench = Bench::long();
            let (actions, ..) = on_a_fill(&bench, flagged);
            for action in &actions {
                if matches!(action, Action::Quote(_)) {
                    bench.venue.fail(Op::Quote, rejected());
                }
            }
            bench.run(actions).await;
            asks(&bench);
            let standing = bench.live.exits.maker.standing();
            assert_eq!(standing, Standing::Failed, "held: {flagged}");
            bench.rest_exit();
            assert!(asks_after(&mut bench, 60).await.is_empty(), "{flagged}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_exit_emitted_during_a_rate_limit_goes_out_when_it_passes() {
        for flagged in [true, false] {
            let mut bench = Bench::long();
            // The reply to an entry starts the cooldown.
            bench.venue.fail(Op::Quote, limited());
            bench.run(vec![bench.entry()]).await;
            bench.sent();
            // A flagged exit with no cancel before it, which would hold it.
            let (actions, price, size) = if flagged {
                (vec![bench.exit(101)], Decimal::from(101), Decimal::ONE)
            } else {
                on_a_fill(&bench, false)
            };
            bench.run(actions).await;
            assert!(asks(&bench).is_empty(), "{flagged}");
            assert!(asks_after(&mut bench, 4).await.is_empty(), "{flagged}");
            assert_eq!(asks_after(&mut bench, 1).await, [(true, price, size)]);
            assert!(asks_after(&mut bench, 60).await.is_empty(), "{flagged}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_exit_answered_with_a_rate_limit_waits_it_out() {
        for flagged in [true, false] {
            let mut bench = Bench::long();
            let (actions, price, size) = on_a_fill(&bench, flagged);
            for action in &actions {
                if matches!(action, Action::Quote(_)) {
                    bench.venue.fail(Op::Quote, limited());
                }
            }
            bench.run(actions).await;
            asks(&bench);
            assert!(asks_after(&mut bench, 4).await.is_empty(), "{flagged}");
            assert_eq!(asks_after(&mut bench, 1).await, [(true, price, size)]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_exit_without_the_flag_is_not_locked_out_with_its_side() {
        let mut bench = Bench::long();
        bench
            .live
            .side_fails
            .insert("BTC".into(), (0, MAX_FAILS_PER_SIDE));
        let (actions, price, size) = on_a_fill(&bench, false);
        bench.run(actions).await;
        assert!(asks(&bench).is_empty(), "locked as a new order");
        assert_eq!(asks_after(&mut bench, 1).await, [(true, price, size)]);
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_exit_part_of_a_larger_order_is_tried_again() {
        let mut bench = Bench::long();
        let position = Decimal::new(2, 1);
        bench.position = position;
        *bench.venue.position.lock().unwrap() = position;
        let (actions, price, size) = on_a_fill(&bench, false);
        assert!(size > position);
        bench.venue.fail(Op::Quote, rejected());
        bench.venue.fail(Op::Quote, rejected());
        bench.run(actions).await;
        assert_eq!(asks(&bench), [(false, price, size)]);
        assert_eq!(asks_after(&mut bench, 1).await, [(true, price, position)]);
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_ladder_of_exits_the_one_nearest_the_market_is_held() {
        let mut bench = Bench::long();
        let mut ladder = LadderReentry::new(LadderReentryConfig {
            notional_per_order: Decimal::from(50),
            levels_per_side: 2,
            inner_bps: 100,
            step_bps: 100,
            reentry_bps: 100,
            continuation_bps: 100,
        });
        let actions = bench.react(&mut ladder, None);
        for _ in &actions {
            bench.venue.fail(Op::Quote, rejected());
        }
        bench.run(actions).await;
        let sent = asks(&bench);
        let [(_, near, size), (_, far, _)] = sent[..] else {
            panic!("expected two asks, got {sent:?}");
        };
        assert!(near < far);
        assert_eq!(asks_after(&mut bench, 1).await, [(true, near, size)]);
        assert!(asks_after(&mut bench, 60).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn the_held_exit_follows_the_newest_one() {
        let one = Decimal::ONE;
        let mut bench = Bench::long();
        for price in [103, 102] {
            bench.venue.fail(Op::Quote, rejected());
            let action = unflagged(&bench, price);
            bench.run(vec![action]).await;
        }
        asks(&bench);
        assert_eq!(
            asks_after(&mut bench, 1).await,
            [(true, Decimal::from(102), one)]
        );

        // A newer one the venue takes leaves nothing to try, by placement or by
        // requote.
        for (requote, flagged) in [(false, false), (true, false), (true, true)] {
            let mut bench = Bench::long();
            bench.venue.fail(Op::Quote, rejected());
            let older = bench.intent(Side::Ask, 103, TimeInForce::PostOnly, flagged);
            bench.run(vec![Action::Quote(older)]).await;
            let newer = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, flagged);
            let action = if requote {
                Action::Requote {
                    id: QuoteId::new(),
                    intent: newer,
                }
            } else {
                Action::Quote(newer)
            };
            bench.run(vec![action]).await;
            asks(&bench);
            let left = asks_after(&mut bench, 60).await;
            assert!(left.is_empty(), "{requote}, {flagged}: {left:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejection_no_try_cures_is_repeated_at_the_bounded_rate() {
        let mut bench = Bench::long();
        for _ in 0..20 {
            bench.venue.fail(Op::Quote, rejected());
        }
        let action = unflagged(&bench, 101);
        bench.run(vec![action]).await;
        asks(&bench);
        let mut tries = Vec::new();
        for second in 1..=91 {
            if !asks_after(&mut bench, 1).await.is_empty() {
                tries.push(second);
            }
        }
        assert_eq!(tries, [1, 3, 7, 15, 31, 61, 91]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_exit_kept_back_for_an_unanswered_order_goes_out() {
        let mut bench = Bench::long();
        bench.venue.fail(Op::Quote, unanswered());
        bench.run(vec![bench.entry()]).await;
        bench.sent();
        let action = unflagged(&bench, 101);
        bench.run(vec![action]).await;
        assert!(bench.sent().is_empty(), "withheld as a new order");
        assert_eq!(bench.after(1).await, ["exit Ask 1@101 PostOnly", "lookup"]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_exit_without_the_flag_is_not_joined() {
        for arrived in [true, false] {
            let mut bench = Bench::long();
            bench.venue.fail(Op::Quote, unanswered());
            let action = unflagged(&bench, 101);
            bench.run(vec![action]).await;
            assert_eq!(bench.sent(), ["entry Ask 1@101 PostOnly"]);
            if arrived {
                *bench.venue.status.lock().unwrap() = OrderState::Resting(QuoteId::new());
            }
            tokio::time::advance(LANDING_WINDOW).await;
            bench.run(Vec::new()).await;
            assert_eq!(bench.sent(), ["lookup"], "{arrived}");
            let then = bench.after(1).await;
            if arrived {
                assert!(then.is_empty(), "{then:?}");
            } else {
                assert_eq!(then, ["exit Ask 1@101 PostOnly"]);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_requote_kept_back_by_a_rate_limit_is_held() {
        for flagged in [true, false] {
            let mut bench = Bench::long();
            bench.live.note_rate_limit(&limited());
            let intent = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, flagged);
            let id = QuoteId::new();
            bench.run(vec![Action::Requote { id, intent }]).await;
            assert!(bench.sent().is_empty(), "{flagged}");
            assert_eq!(bench.after(5).await, ["exit Ask 1@102 PostOnly"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_requote_is_tried_again_after_a_wait() {
        for (flagged, error, wait) in [
            (true, rejected(), 1),
            (false, rejected(), 1),
            (true, refused(), 1),
            (true, limited(), 5),
        ] {
            let mut bench = Bench::long();
            bench.venue.fail(Op::Requote, error);
            let intent = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, flagged);
            let id = QuoteId::new();
            bench.run(vec![Action::Requote { id, intent }]).await;
            assert_eq!(bench.sent(), ["requote"], "{flagged}, {wait}");
            assert_eq!(bench.after(wait).await, ["exit Ask 1@102 PostOnly"]);
        }
    }

    /// A resting bagger order is no exit of the strategy's: it gives way.
    #[tokio::test(start_paused = true)]
    async fn a_held_exit_has_a_resting_bagger_order_cancelled() {
        let mut bench = Bench::long();
        let bagger = bench.rest_exit();
        bench.sim.mark_manager(bagger);
        bench.venue.fail(Op::Quote, network());
        bench.run(vec![bench.exit(101)]).await;
        bench.sent();
        let mut sent = Vec::new();
        for _ in 0..40 {
            sent.extend(bench.after(1).await);
        }
        assert_eq!(sent, ["cancel", "exit Ask 1@101 PostOnly"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_exit_waits_for_a_bagger_order_whose_cancel_failed() {
        fn limited() -> VenueError {
            VenueError::RateLimited {
                retry_after_ms: 5_000,
            }
        }
        for error in [network, limited] {
            let mut bench = Bench::long();
            let bagger = bench.rest_exit();
            bench.sim.mark_manager(bagger);
            bench.venue.fail(Op::Quote, network());
            bench.run(vec![bench.exit(101)]).await;
            bench.sent();
            bench.venue.fail(Op::Cancel, error());
            bench.venue.fail(Op::Cancel, error());
            let mut sent = Vec::new();
            for _ in 0..40 {
                sent.extend(bench.after(1).await);
            }
            // It stays listed through both failures, and no exit goes out.
            assert_eq!(
                sent,
                ["cancel", "cancel", "cancel", "exit Ask 1@101 PostOnly"]
            );
        }
    }

    /// The listed order may be the bagger's that got no answer.
    #[tokio::test(start_paused = true)]
    async fn a_held_exit_is_not_given_up_for_an_unanswered_bagger_order() {
        let mut bench = Bench::long();
        let bagger = bench.rest_exit();
        *bench.venue.status.lock().unwrap() = OrderState::Resting(bagger);
        let order = bench.intent(Side::Ask, 101, TimeInForce::PostOnly, true);
        bench
            .live
            .unknown
            .track_if_unknown(&unanswered(), &order, Origin::Bagger);
        bench.venue.fail(Op::Quote, network());
        bench.run(vec![bench.exit(101)]).await;
        bench.sent();
        let mut sent = Vec::new();
        for _ in 0..40 {
            sent.extend(bench.after(1).await);
        }
        sent.retain(|call| call != "lookup");
        assert_eq!(sent, ["cancel", "exit Ask 1@101 PostOnly"]);
    }

    /// What becomes of an order without the flag, on the side of a held exit.
    #[derive(Debug, Clone, Copy)]
    enum Other {
        Rejected,
        RejectedBeside,
        KeptBack,
        Taken,
        Requoted,
        FoundResting,
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_without_the_flag_does_not_replace_a_flagged_exit() {
        for other in [
            Other::Rejected,
            Other::RejectedBeside,
            Other::KeptBack,
            Other::Taken,
            Other::Requoted,
            Other::FoundResting,
        ] {
            let mut bench = Bench::long();
            let exit = bench.exit(101);
            let order = unflagged(&bench, 102);
            bench.venue.fail(Op::Quote, rejected());
            if matches!(other, Other::RejectedBeside) {
                // Ahead of the exit in one batch.
                bench.venue.fail(Op::Quote, rejected());
                bench.run(vec![order, exit]).await;
            } else {
                bench.run(vec![exit]).await;
                match other {
                    Other::Rejected => {
                        bench.venue.fail(Op::Quote, rejected());
                        bench.run(vec![order]).await;
                    }
                    Other::KeptBack => {
                        bench.live.note_rate_limit(&limited());
                        bench.run(vec![order]).await;
                    }
                    Other::Requoted => {
                        let intent = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, false);
                        let id = QuoteId::new();
                        bench.run(vec![Action::Requote { id, intent }]).await;
                    }
                    Other::FoundResting => {
                        bench.venue.fail(Op::Quote, unanswered());
                        bench.run(vec![order]).await;
                        *bench.venue.status.lock().unwrap() = OrderState::Resting(QuoteId::new());
                    }
                    Other::Taken | Other::RejectedBeside => bench.run(vec![order]).await,
                }
            }
            asks(&bench);
            // The mock venue lists none of them, as if each were gone again.
            let mut tried = Vec::new();
            for _ in 0..8 {
                tried.extend(asks_after(&mut bench, 1).await);
            }
            let held = [(true, Decimal::from(101), Decimal::ONE)];
            assert_eq!(tried, held, "{other:?}");
        }
    }
}
