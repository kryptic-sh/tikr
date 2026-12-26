//! The orders of one live bot that add exposure, kept where whoever stops the
//! bot can cancel them.
//!
//! The runner writes what it knows here as it goes
//! ([`crate::RunnerConfig::own_orders`]), so that a bot which ended, panicked or
//! was aborted can still be cleared up after. Reduce-only orders are exits: they
//! are not kept here, and stay on the book. Nor are orders the runner did not
//! place or replace itself, such as ones made by hand.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{
    Arc,
    Mutex,
    MutexGuard,
    PoisonError,
};
use std::time::Duration;

use tikr_backtest::fill_sim::FillSim;
use tikr_core::{
    Decimal,
    Side,
    Symbol,
};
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
    sleep_until,
    timeout_at,
};
use tracing::{
    info,
    warn,
};

use crate::dispatch::{
    LiveDispatch,
    RETRY_FIRST,
};
use crate::held_exit::reducing_side;
use crate::unknown::LANDING_WINDOW;

/// The longest [`OwnOrders::cancel`] takes.
pub const CANCEL_BUDGET: Duration = Duration::from_secs(10);

// An unanswered placement is looked up within the budget.
const _: () = assert!(LANDING_WINDOW.as_secs() < CANCEL_BUDGET.as_secs());

/// How long one request of a stop may take before it is given up, to be sent
/// again within the budget.
const TRY_WAIT: Duration = Duration::from_secs(4);

/// How many ids are cancelled in one try: what the venue with a batch cancel
/// takes in one request.
const CANCEL_BATCH: usize = 10;

/// How many orders gone from the mirror are remembered: one listing may lack an
/// order that the next has again.
const DROPPED_KEPT: usize = 256;

/// The orders gone from the mirror, the latest last.
#[derive(Debug, Default)]
pub(crate) struct Dropped(VecDeque<(QuoteId, Order)>);

/// An order that may rest.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Order {
    side: Side,
    price: Decimal,
    size: Decimal,
}

impl From<&QuoteIntent> for Order {
    fn from(intent: &QuoteIntent) -> Self {
        Self {
            side: intent.side,
            price: intent.price.0,
            size: intent.size.0,
        }
    }
}

impl fmt::Display for Order {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let side = match self.side {
            Side::Bid => "buy",
            Side::Ask => "sell",
        };
        let (size, price) = (self.size.normalize(), self.price.normalize());
        write!(f, "{side} {size} @ {price}")
    }
}

/// A placement the venue did not answer.
#[derive(Debug, Clone, Copy)]
struct Unanswered {
    /// `None` if the order cannot be looked up.
    client_id: Option<ClientId>,
    /// Until then the venue may still receive it.
    lands_by: Instant,
    order: Order,
}

#[derive(Debug, Default)]
struct Record {
    resting: Vec<(QuoteId, Order)>,
    unanswered: Vec<Unanswered>,
    /// Sent, and not answered yet.
    sending: Vec<Order>,
    /// A cancel of every order was never confirmed.
    unswept: bool,
    /// Signed position size.
    position: Decimal,
    /// Size of the reduce-only orders resting against the position.
    exit_size: Decimal,
}

/// What one live bot may have on the book that adds exposure. Clones share it.
#[derive(Debug, Clone, Default)]
pub struct OwnOrders(Arc<Mutex<Record>>);

impl OwnOrders {
    fn lock(&self) -> MutexGuard<'_, Record> {
        // Each write leaves the record whole, so a panic elsewhere spoils
        // nothing.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Note orders about to be sent, until the runner has their answers.
    pub(crate) fn sending(&self, orders: Vec<Order>) {
        self.lock().sending = orders;
    }

    /// Cancel, by id, the orders that add exposure. Call it once the bot has
    /// stopped. A failed cancel is tried again, and an unanswered placement is
    /// looked up once it can no longer be on its way, for [`CANCEL_BUDGET`] at
    /// the most. [`Self::left_open`] tells what is left.
    ///
    /// `venue` must be able to cancel what the bot placed: the bot's own venue,
    /// or a clone of it.
    pub async fn cancel<V: Venue>(&self, venue: &V, symbol: &Symbol) {
        let deadline = Instant::now() + CANCEL_BUDGET;
        let mut retry = RETRY_FIRST;
        loop {
            // The longest wait the venue asked for.
            let mut limit = Duration::ZERO;
            let ids: Vec<QuoteId> = self.lock().resting.iter().map(|(id, _)| *id).collect();
            if !ids.is_empty() {
                info!(
                    count = ids.len(),
                    "stop: cancelling the orders that add exposure"
                );
            }
            for batch in ids.chunks(CANCEL_BATCH) {
                // Nothing more is sent into a rate limit, or past the budget.
                if limit > Duration::ZERO || Instant::now() >= deadline {
                    break;
                }
                let cancelled = venue.batch_cancel(batch.to_vec());
                let Ok(results) = timeout_at(try_by(deadline), cancelled).await else {
                    warn!("stop: a cancel got no answer in time");
                    continue;
                };
                for (&id, result) in batch.iter().zip(results) {
                    match result {
                        Ok(()) | Err(VenueError::UnknownQuote) => {
                            self.lock().resting.retain(|(kept, _)| *kept != id);
                        }
                        Err(e) => {
                            warn!(error = ?e, "stop: cancel failed");
                            limit = limit.max(asked_wait(&e));
                        }
                    }
                }
            }
            let now = Instant::now();
            let due: Vec<ClientId> = self
                .lock()
                .unanswered
                .iter()
                .filter(|placement| placement.lands_by <= now)
                .filter_map(|placement| placement.client_id)
                .collect();
            let mut found = false;
            for client_id in due {
                if Instant::now() >= deadline {
                    break;
                }
                let status = venue.order_status(symbol, client_id);
                let looked_up = timeout_at(try_by(deadline), status).await;
                match looked_up {
                    Ok(Ok(state)) => found |= self.settle(client_id, state),
                    Ok(Err(e)) => {
                        warn!(error = ?e, "stop: order lookup failed");
                        limit = limit.max(asked_wait(&e));
                    }
                    Err(_) => warn!("stop: an order lookup got no answer in time"),
                }
            }
            if found {
                continue;
            }
            let now = Instant::now();
            let (pending, lands_by) = {
                let record = self.lock();
                let lands_by = record
                    .unanswered
                    .iter()
                    .filter(|placement| placement.client_id.is_some())
                    .map(|placement| placement.lands_by)
                    .min();
                (!record.resting.is_empty(), lands_by)
            };
            // What has been tried and is left waits; what may still land is
            // waited for.
            let at = if pending || lands_by.is_some_and(|at| at <= now) {
                let at = now + retry;
                retry *= 2;
                at
            } else if let Some(at) = lands_by {
                at
            } else {
                break;
            };
            let at = at.max(now + limit);
            if at >= deadline {
                break;
            }
            sleep_until(at).await;
        }
    }

    /// Take in what a lookup told. True if the order rests, to be cancelled.
    fn settle(&self, client_id: ClientId, state: OrderState) -> bool {
        let mut record = self.lock();
        let Some(at) = record
            .unanswered
            .iter()
            .position(|placement| placement.client_id == Some(client_id))
        else {
            return false;
        };
        let order = record.unanswered.remove(at).order;
        let OrderState::Resting(id) = state else {
            return false;
        };
        record.resting.push((id, order));
        true
    }

    /// One line for each order that adds exposure and may still be on the book.
    #[must_use]
    pub fn left_open(&self) -> Vec<String> {
        let record = self.lock();
        let resting = record
            .resting
            .iter()
            .map(|(_, order)| format!("{order} may still be open: its cancel was not confirmed"));
        let unanswered = record.unanswered.iter().map(|placement| {
            let order = placement.order;
            format!("{order} may still be open: the venue did not answer for its placement")
        });
        let sending = record.sending.iter().map(|order| {
            format!("{order} may still be open: the bot was stopped while placing it")
        });
        let unswept = record.unswept.then(|| {
            "older orders may still be open: a cancel of all orders was never confirmed".to_string()
        });
        resting
            .chain(unanswered)
            .chain(sending)
            .chain(unswept)
            .collect()
    }

    /// What of the position has no reduce-only order resting against it.
    #[must_use]
    pub fn unprotected(&self) -> Option<String> {
        let record = self.lock();
        let held = record.position.abs();
        if held <= record.exit_size {
            return None;
        }
        let side = if record.position > Decimal::ZERO {
            "long"
        } else {
            "short"
        };
        let held = held.normalize();
        Some(if record.exit_size.is_zero() {
            format!("the {side} position of {held} is left with no exit order resting")
        } else {
            let exits = record.exit_size.normalize();
            format!("the {side} position of {held} is left with exit orders for only {exits}")
        })
    }
}

/// When a try that starts now is given up.
fn try_by(deadline: Instant) -> Instant {
    deadline.min(Instant::now() + TRY_WAIT)
}

/// How long `error` asks to wait before the next request.
fn asked_wait(error: &VenueError) -> Duration {
    match error {
        VenueError::RateLimited { retry_after_ms } => Duration::from_millis(*retry_after_ms),
        _ => Duration::ZERO,
    }
}

impl LiveDispatch {
    /// Write what may rest and add exposure to [`Self::own`], the position's
    /// size being `position`.
    pub(crate) fn publish_own(&mut self, fill_sim: &FillSim, symbol: &Symbol, position: Decimal) {
        let reducing = reducing_side(position);
        let mut exit_size = Decimal::ZERO;
        for (id, quote) in fill_sim.all_live_quotes_for(symbol) {
            if let Some(order) = self.adding.get_mut(&id) {
                *order = Order::from(&quote);
            } else if let Some(at) = self.dropped.0.iter().position(|(gone, _)| *gone == id) {
                // Listed again: still the runner's.
                self.dropped.0.remove(at);
                self.adding.insert(id, Order::from(&quote));
            } else if quote.reduce_only && Some(quote.side) == reducing {
                exit_size += quote.size.0;
            }
        }
        // One whose cancel is owed may be off the mirror, and still rest.
        let owed = self.owed_ids().to_vec();
        self.adding.retain(|id, order| {
            let kept = fill_sim.is_tracked(*id) || owed.contains(id);
            if !kept {
                if self.dropped.0.len() == DROPPED_KEPT {
                    self.dropped.0.pop_front();
                }
                self.dropped.0.push_back((*id, *order));
            }
            kept
        });
        let unswept = self.owes_cancel_all();
        let mut record = self.own.lock();
        record.resting = self
            .adding
            .iter()
            .map(|(&id, &order)| (id, order))
            .collect();
        record.unanswered = self
            .unknown
            .adding()
            .map(|(client_id, lands_by, intent)| Unanswered {
                client_id,
                lands_by,
                order: intent.into(),
            })
            .collect();
        record.sending.clear();
        record.unswept = unswept;
        record.position = position;
        record.exit_size = exit_size;
    }
}

#[cfg(test)]
mod tests;
