//! One order of the runner's own, and what became of it.
//!
//! The take-profit and the bagger each have one out at a time. It can leave the
//! order mirror because it filled, because it was cancelled, or because the
//! venue dropped it. Its absence does not tell these apart, so its fills and the
//! position do.

use tikr_backtest::fill_sim::FillSim;
use tikr_core::Decimal;
use tikr_venue::QuoteId;

/// The order last sent, until it is judged.
pub(crate) struct RunnerOrder {
    /// `None` while the placement is unanswered, or if no lookup told the id.
    pub(crate) id: Option<QuoteId>,
    pub(crate) price: Decimal,
    pub(crate) size: Decimal,
    /// Summed size of its fills.
    pub(crate) filled: Decimal,
    /// Size of the position when it was sent.
    position: Decimal,
    /// What the position has lost that no fill was told for.
    unexplained: Decimal,
    /// The venue's position has differed from the runner's since it left the
    /// book.
    disagreed: bool,
}

impl RunnerOrder {
    pub(crate) fn new(
        id: Option<QuoteId>,
        price: Decimal,
        size: Decimal,
        position: Decimal,
    ) -> Self {
        Self {
            id,
            price,
            size,
            filled: Decimal::ZERO,
            position,
            unexplained: Decimal::ZERO,
            disagreed: false,
        }
    }

    /// A lookup told its id, the position's size now being `position`. Its
    /// fills before now went by under an id the runner did not know: what the
    /// position has lost since it was sent counts.
    pub(crate) fn found(&mut self, id: QuoteId, position: Decimal) {
        self.id = Some(id);
        self.unexplained = self.unexplained.max(self.position - position);
    }

    /// A fill of `size` of this order, to be passed once.
    pub(crate) fn heard(&mut self, size: Decimal) {
        self.filled += size;
        self.explained(size);
    }

    /// A fill has told of `size` that a position read from the venue may have
    /// had already.
    pub(crate) fn explained(&mut self, size: Decimal) {
        self.unexplained = (self.unexplained - size).max(Decimal::ZERO);
    }

    /// The position was set from the venue's, from `before` to `after`, for
    /// want of the fills.
    pub(crate) fn drifted(&mut self, before: Decimal, after: Decimal) {
        let same_side = after.is_zero() || after.is_sign_positive() == before.is_sign_positive();
        if same_side {
            self.unexplained += (before.abs() - after.abs()).max(Decimal::ZERO);
        }
    }

    /// What it has sold that no fill told of, as far as its size goes.
    pub(crate) fn unheard(&self) -> Decimal {
        self.unexplained.min(self.unfilled()).max(Decimal::ZERO)
    }

    pub(crate) fn unfilled(&self) -> Decimal {
        (self.size - self.filled).max(Decimal::ZERO)
    }

    /// Whether `sold` is all of it.
    pub(crate) fn is_whole(&self, sold: Decimal) -> bool {
        FillSim::is_filled_whole(self.size, sold)
    }

    /// Its id, while the mirror has it on the book.
    pub(crate) fn resting(&self, fill_sim: &FillSim) -> Option<QuoteId> {
        self.id.filter(|id| fill_sim.is_tracked(*id))
    }

    /// What it still offers: nothing once it has left the book. An unanswered
    /// one may rest.
    pub(crate) fn offered(&self, fill_sim: &FillSim) -> Decimal {
        if self.id.is_none() || self.resting(fill_sim).is_some() {
            self.unfilled()
        } else {
            Decimal::ZERO
        }
    }

    /// The venue's position is not the runner's. True from the second time on:
    /// the stream gets until then to deliver the fill.
    pub(crate) fn disagrees(&mut self) -> bool {
        std::mem::replace(&mut self.disagreed, true)
    }
}
