//! What became of the runner's take-profit.
//!
//! The take-profit can leave the order mirror because it filled, because a
//! cancel-all or a close took it, or because the venue dropped it. Its absence
//! does not tell these apart, so its fills and the position do: once the venue's
//! position is the one the runner's fills add up to, the next one is placed for
//! what the earlier ones of this bag did not sell.
//!
//! It gives way to a resting exit of the strategy that waits to be sent
//! ([`crate::held_exit`]), and to the bagger's order: the two offer no more
//! than the position ([`crate::bagger_order`]).
//!
//! A bag is a position until it goes flat or changes side. All of this lives in
//! memory: a restart forgets it.

use std::collections::VecDeque;

use tikr_backtest::fill_sim::FillSim;
use tikr_core::Decimal;
use tikr_venue::{
    OrderState,
    QuoteId,
};
use tracing::warn;

use crate::dispatch::Backoff;
use crate::runner_order::RunnerOrder;

/// How many earlier orders of a bag are remembered, for fills that come late.
const EARLIER_KEPT: usize = 64;

/// The order last sent, until it is judged.
struct Order {
    sent: RunnerOrder,
    /// The bag it was sent for is over: what it sold counts for nothing.
    over: bool,
}

/// The take-profit of one symbol's bag.
#[derive(Default)]
pub(crate) struct TakeProfit {
    /// Side of the bag: 1 long, -1 short, 0 flat.
    sign: i8,
    order: Option<Order>,
    /// Ids of the earlier orders of this bag.
    earlier: VecDeque<QuoteId>,
    /// What the take-profits of this bag have sold of it.
    filled: Decimal,
    /// One of them filled: no other is placed for this bag.
    taken: bool,
    /// The resting order was sized without a fill that came after it.
    outdated: bool,
    /// The wait after the venue refused one as reduce-only.
    refused: Option<Backoff>,
}

impl TakeProfit {
    /// Take in the position: a new bag may take profit again.
    pub(crate) fn observe(&mut self, position: Decimal) {
        let sign = if position > Decimal::ZERO {
            1
        } else if position < Decimal::ZERO {
            -1
        } else {
            0
        };
        if sign != self.sign {
            self.sign = sign;
            self.earlier.clear();
            self.filled = Decimal::ZERO;
            self.taken = false;
            self.refused = None;
            if let Some(order) = &mut self.order {
                order.over = true;
            }
        }
    }

    /// An order was sent for a bag of `bag`. Without an `id` it got no answer.
    pub(crate) fn sent(
        &mut self,
        id: Option<QuoteId>,
        price: Decimal,
        size: Decimal,
        bag: Decimal,
    ) {
        self.outdated = false;
        if id.is_some() {
            self.refused = None;
        }
        self.order = Some(Order {
            sent: RunnerOrder::new(id, price, size, bag),
            over: false,
        });
    }

    /// The venue refused one as reduce-only: it goes on doing so while other
    /// orders take the room, so the next waits, longer each time.
    pub(crate) fn refused(&mut self) {
        self.refused.get_or_insert_with(Backoff::now).arm();
    }

    /// An order that got no answer has been looked up, the bag now being `bag`.
    pub(crate) fn settled(&mut self, state: OrderState, bag: Decimal) {
        let Some(order) = self.order.as_mut() else {
            return;
        };
        let id = match state {
            OrderState::Resting(id) | OrderState::Closed(id) => id,
            OrderState::Filled(id) => {
                self.taken |= !order.over;
                id
            }
            // It never reached the venue.
            OrderState::Absent => {
                self.order = None;
                return;
            }
        };
        order.sent.found(id, bag);
    }

    /// The order out for this bag.
    fn current(&mut self) -> Option<&mut RunnerOrder> {
        self.order
            .as_mut()
            .filter(|order| !order.over)
            .map(|order| &mut order.sent)
    }

    /// A fill of `size` of the order `id`, to be passed once.
    pub(crate) fn filled(&mut self, id: QuoteId, size: Decimal) {
        if let Some(order) = self.current().filter(|order| order.id == Some(id)) {
            order.heard(size);
            let whole = order.is_whole(order.filled);
            self.taken |= whole;
        } else if self.earlier.contains(&id) {
            self.outdated = true;
            if let Some(order) = self.current() {
                order.explained(size);
            }
        } else {
            return;
        }
        self.filled += size;
    }

    /// The stream says the order `id` is filled whole.
    pub(crate) fn filled_whole(&mut self, id: QuoteId) {
        let current = self.current().and_then(|order| order.id) == Some(id);
        self.taken |= current || self.earlier.contains(&id);
    }

    /// The position was set from the venue's, from `before` to `after`, for
    /// want of the fills.
    pub(crate) fn drifted(&mut self, before: Decimal, after: Decimal) {
        if let Some(order) = self.current() {
            order.drifted(before, after);
        }
    }

    /// The order on the book, as the mirror has it: its id and price.
    pub(crate) fn resting(&self, fill_sim: &FillSim) -> Option<(QuoteId, Decimal)> {
        let order = &self.order.as_ref()?.sent;
        Some((order.resting(fill_sim)?, order.price))
    }

    /// What is on offer for it.
    pub(crate) fn offered(&self, fill_sim: &FillSim) -> Decimal {
        self.order
            .as_ref()
            .map_or(Decimal::ZERO, |order| order.sent.offered(fill_sim))
    }

    /// Whether the resting order is to be replaced: for a fill of an earlier
    /// one, or as the bag it was sent for is over.
    pub(crate) fn outdated(&self) -> bool {
        self.outdated || self.order.as_ref().is_some_and(|order| order.over)
    }

    /// Whether an order is to be judged: it was sent, and the mirror does not
    /// have it.
    pub(crate) fn gone(&self, fill_sim: &FillSim) -> bool {
        self.order.is_some() && self.resting(fill_sim).is_none()
    }

    /// The venue's position is not the runner's: see [`RunnerOrder::disagrees`].
    pub(crate) fn disagrees(&mut self) -> bool {
        self.order
            .as_mut()
            .is_some_and(|order| order.sent.disagrees())
    }

    /// The venue's position is the runner's: count what the order that is gone
    /// sold, and forget it.
    pub(crate) fn judge(&mut self) {
        let Some(order) = self.order.take() else {
            return;
        };
        if order.over {
            return;
        }
        let order = order.sent;
        let unheard = order.unheard();
        self.filled += unheard;
        let whole = order.is_whole(order.filled + unheard);
        if whole && !self.taken && unheard > Decimal::ZERO {
            warn!(
                lost = %unheard,
                "take-profit: the bag lost this with no fill told, counted as sold — no more take-profits for this bag"
            );
        }
        self.taken |= whole;
        if let Some(id) = order.id {
            if self.earlier.len() == EARLIER_KEPT {
                self.earlier.pop_front();
            }
            self.earlier.push_back(id);
        }
    }

    /// The size to rest for a bag of `bag`: half of it, less what was sold for
    /// it already. `None` while an order is out, once one has filled, or while
    /// a refused one waits.
    pub(crate) fn next_size(&self, bag: Decimal) -> Option<Decimal> {
        let waiting = self.refused.is_some_and(|wait| !wait.due());
        if self.order.is_some() || self.taken || waiting {
            return None;
        }
        let size = (bag - self.filled) / Decimal::from(2);
        (size > Decimal::ZERO).then_some(size)
    }
}

#[cfg(test)]
pub(crate) mod tests;
