//! The exit the runner asks the strategy for after cancelling orders.
//!
//! The runner cancels orders at its start, in its order sweep and to make way
//! for a flatten, the resting exit among them, and a strategy that places exits
//! only on a fill would leave the position with none. So live trading asks it
//! to price one ([`Strategy::resting_exit`]), which then goes the way of any
//! held exit: sent reduce-only, once the venue lists nothing on its side
//! ([`crate::held_exit`]). Paper and backtest runs never make it due.

use tikr_backtest::fill_sim::FillSim;
use tikr_core::{
    Decimal,
    Symbol,
};
use tikr_strategy::{
    Strategy,
    StrategyContext,
};
use tikr_venue::QuoteIntent;
use tracing::info;

use crate::dispatch::LiveDispatch;
use crate::held_exit::{
    Cancelled,
    rests_against,
};

/// Whether the strategy still has to be asked for a resting exit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ExitDue {
    /// No order was cancelled behind the strategy's back.
    #[default]
    No,
    /// Ask it.
    Ask,
    /// It named no exit, which has been logged. It is still asked.
    Unanswered,
}

impl LiveDispatch {
    /// Orders were cancelled, or are owed a cancel: a resting exit may be one.
    pub(crate) fn orders_cancelled(&mut self) {
        self.exit_due = ExitDue::Ask;
    }

    /// The venue says there is no position: no exit is due.
    pub(crate) fn venue_flat(&mut self) {
        self.exit_due = ExitDue::No;
    }

    /// Forget the orders cancelled to make way for a close.
    pub(crate) fn forget_cancelled(
        &mut self,
        cancelled: Cancelled,
        fill_sim: &mut FillSim,
        symbol: &Symbol,
    ) {
        if cancelled != Cancelled::Orders(Vec::new()) {
            self.orders_cancelled();
        }
        cancelled.drop_from(fill_sim, symbol);
    }

    /// Ask, if due, and hold the answer to be sent by the next dispatch. Call
    /// it before the strategy reacts to an event, so that it has taken the
    /// position in by then.
    ///
    /// It stays due until an exit is held. Asking again on every event costs no
    /// venue call, and ends with the position.
    pub(crate) fn ask_for_exit<S: Strategy>(
        &mut self,
        strategy: &mut S,
        ctx: &StrategyContext<'_>,
        min_qty: Decimal,
    ) {
        let position = ctx.position.size.0;
        if self.exit_due == ExitDue::No
            || position.is_zero()
            // No order can close dust: a strategy that took it in would only
            // try to.
            || position.abs() < min_qty
            // The bagger is emptying the bag.
            || self.flattening
            // There is nothing to price an exit from yet.
            || ctx.latest_book.bids.is_empty()
            || ctx.latest_book.asks.is_empty()
            // A held close is sent until flat, and no exit rests beside it.
            || self.exits.close.live(position).is_some()
        {
            return;
        }
        let Some(exit) = strategy.resting_exit(ctx) else {
            if self.exit_due == ExitDue::Ask {
                info!(
                    strategy = strategy.name(),
                    position = %position,
                    "live: the strategy names no resting exit for the position"
                );
                self.exit_due = ExitDue::Unanswered;
            }
            return;
        };
        if self.hold_strategy_exit(exit, position, min_qty) {
            self.exit_due = ExitDue::No;
        }
    }

    /// Hold `exit` to be sent when nothing rests on its side. A flagged exit
    /// already held stays: the strategy emitted it. True if an exit is held.
    fn hold_strategy_exit(
        &mut self,
        exit: QuoteIntent,
        position: Decimal,
        min_qty: Decimal,
    ) -> bool {
        // Before the slot is filled: the first look at a position empties it.
        self.exits.observe(position, min_qty);
        if self.exits.maker.holds_flagged() {
            return true;
        }
        let wanted = rests_against(&exit, position);
        if wanted {
            self.exits.maker.put(exit);
        }
        wanted
    }
}

#[cfg(test)]
mod tests;
