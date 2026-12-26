//! The bagger's order in live trading: one at a time.
//!
//! The next goes out once the last is off the book and the position read from
//! the venue is the one the fills add up to, so that no fill of it is missed.
//! What a decision stamps ([`FlattenCommit`]) is stamped once the size sent for
//! it has filled: a cancelled, refused or unanswered order stamps nothing, what
//! it left unfilled is offered again, and after one the runner did not cancel
//! only once a wait is over.
//!
//! - It and the take-profit together offer no more than the position: the
//!   take-profit is cancelled to make room.
//! - A trim gives way to a resting exit of the strategy that waits to be sent,
//!   as the take-profit does. Nothing goes out beside a held close.
//! - A full flatten first cancels every order, as a paper run drops them, and
//!   holds the strategy's new orders and resting exits until the position is
//!   flat or the trigger is gone. A try that fails lets them go until the next
//!   one, so that the position is not left without an exit.
//! - A taker order is urgent: it waits neither for a cancel nor behind a maker
//!   order, being reduce-only. It goes out also where a cancel made for it has
//!   met a rate limit. A maker order waits for both.
//! - A failed order makes only its own trigger wait. A post-only race makes
//!   none.
//! - A trim cancelled to give way has sold nothing and stamps nothing. None
//!   goes out while the exit waits; once it rests, a trim may rest beside it.
//!
//! All of this lives in memory: a restart cancels all orders and forgets it.

use tikr_backtest::fill_sim::FillSim;
use tikr_core::{
    Decimal,
    Price,
    QuoteKind,
    Side,
    Size,
    TimeInForce,
};
use tikr_venue::{
    OrderState,
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tracing::{
    error,
    info,
    warn,
};

use crate::bagger::{
    BaggerConfig,
    BaggerState,
    FlattenCommit,
    FlattenDecision,
    GuardInput,
};
use crate::dispatch::{
    Backoff,
    LiveDispatch,
    Market,
    RETRY_FIRST,
};
use crate::held_exit::{
    close_at_market,
    is_post_only_race,
    reducing_side,
};
use crate::runner::POSITION_NOISE;
use crate::runner_order::RunnerOrder;
use crate::take_profit::TakeProfit;
use crate::unknown::Origin;

/// Least event time between two bagger orders, in paper runs too, so that the
/// two behave alike: a reducer that leaves a bag would fire again on every
/// event.
pub(crate) const BAGGER_FLATTEN_COOLDOWN_NS: u64 = 10_000_000_000;

struct Trim {
    sent: RunnerOrder,
    decision: FlattenDecision,
    /// It was sent for the whole position.
    full: bool,
    /// The position has gone flat or changed side since: it counts for nothing.
    over: bool,
    /// The runner cancelled it, so its going is no failure.
    cancelled: bool,
}

/// The wait after an order of one trigger that did not fill.
struct Retry {
    reason: &'static str,
    wait: Backoff,
    /// That the wait has grown to its longest has been logged.
    logged: bool,
}

/// The bagger's order for one symbol.
#[derive(Default)]
pub(crate) struct BaggerOrder {
    /// The side that reduces the position, when last looked at.
    side: Option<Side>,
    order: Option<Trim>,
    /// The trigger whose order ended part filled, and what it left unfilled.
    left: Option<(&'static str, Decimal)>,
    /// The wait after a position read that settled nothing: an order off the
    /// book is looked at on every event otherwise.
    read_wait: Option<Backoff>,
    retry: Option<Retry>,
    /// Event time of the last order sent or tried, `0` if none.
    sent_ns: u64,
    /// What a filled order stamps, until the runner takes it.
    done: Option<FlattenCommit>,
    /// The position disagrees with the fills: reconcile now.
    pub(crate) reconcile: bool,
}

/// The decision to act on. One that stamps something stays due until its order
/// fills, and a maker order may rest for long, hiding every later trigger, the
/// stop-loss among them: so what comes after a maker one is looked at too, and
/// wins if it is larger.
pub(crate) fn pick(
    mut state: BaggerState,
    cfg: &BaggerConfig,
    input: GuardInput,
    first: Option<FlattenDecision>,
) -> Option<FlattenDecision> {
    let first = first?;
    if first.taker || first.commit == FlattenCommit::None {
        return Some(first);
    }
    state.commit(first.commit);
    match state.evaluate(cfg, input) {
        Some(next) if next.qty > first.qty => Some(next),
        _ => Some(first),
    }
}

/// The size to send for `decision`: the whole position, or what it asks for, up
/// to what the last order of the same trigger left unfilled.
fn size_for(
    decision: &FlattenDecision,
    position: Decimal,
    left: Option<(&'static str, Decimal)>,
) -> Decimal {
    let position = position.abs();
    if decision.qty >= position {
        return position;
    }
    match left {
        Some((reason, left)) if reason == decision.reason => decision.qty.min(left),
        _ => decision.qty,
    }
}

/// No full flatten is on its way for now: the strategy gets its orders again.
fn release(live: &mut LiveDispatch) {
    if std::mem::take(&mut live.flattening) {
        live.orders_cancelled();
    }
}

impl BaggerOrder {
    /// What has filled since this was last asked, to be stamped.
    pub(crate) fn take_done(&mut self) -> Option<FlattenCommit> {
        self.done.take()
    }

    fn stamp(&mut self, commit: FlattenCommit) {
        self.done = Some(commit);
        self.left = None;
        self.retry = None;
    }

    /// An order of the trigger `reason` did not fill: wait before its next.
    fn failed(&mut self, reason: &'static str, live: &mut LiveDispatch) {
        let mut retry = self
            .retry
            .take()
            .filter(|retry| retry.reason == reason)
            .unwrap_or_else(|| Retry {
                reason,
                wait: Backoff::now(),
                logged: false,
            });
        retry.wait.arm();
        if retry.wait.longest() && !std::mem::replace(&mut retry.logged, true) {
            error!(
                reason,
                "bagger: orders still do not fill — trying on at the longest wait"
            );
        }
        self.retry = Some(retry);
        release(live);
    }

    /// Take in the position. Flat or on the other side, the bag is over, and
    /// the strategy is free again.
    pub(crate) fn observe(&mut self, position: Decimal, live: &mut LiveDispatch) {
        let side = reducing_side(position);
        if side == self.side {
            return;
        }
        self.side = side;
        if let Some(trim) = self.order.as_mut().filter(|trim| !trim.over) {
            trim.over = true;
            // A flatten of the whole bag is done, whatever closed it. A trim's
            // fill may show in the position alone.
            if trim.full || trim.sent.is_whole(trim.sent.filled + trim.sent.unheard()) {
                self.done = Some(trim.decision.commit);
            }
        }
        self.left = None;
        self.retry = None;
        release(live);
    }

    /// A fill of `size` of the order `id`, to be passed once.
    pub(crate) fn filled(&mut self, id: QuoteId, size: Decimal) {
        let Some(trim) = self.order.as_mut().filter(|trim| trim.sent.id == Some(id)) else {
            return;
        };
        trim.sent.heard(size);
        if trim.sent.is_whole(trim.sent.filled) {
            self.filled_whole(id);
        }
    }

    /// The order `id` is filled whole.
    pub(crate) fn filled_whole(&mut self, id: QuoteId) {
        if let Some(trim) = self.order.take_if(|trim| trim.sent.id == Some(id))
            && !trim.over
        {
            self.stamp(trim.decision.commit);
        }
    }

    /// The position was set from the venue's, from `before` to `after`, for
    /// want of the fills.
    pub(crate) fn drifted(&mut self, before: Decimal, after: Decimal) {
        if let Some(trim) = self.order.as_mut() {
            trim.sent.drifted(before, after);
        }
    }

    /// The order on the book, as the mirror has it.
    pub(crate) fn resting(&self, fill_sim: &FillSim) -> Option<QuoteId> {
        self.order.as_ref()?.sent.resting(fill_sim)
    }

    /// What is on offer for it: a taker order until its fill is heard.
    pub(crate) fn offered(&self, fill_sim: &FillSim) -> Decimal {
        self.order.as_ref().map_or(Decimal::ZERO, |trim| {
            if trim.decision.taker {
                trim.sent.unfilled()
            } else {
                trim.sent.offered(fill_sim)
            }
        })
    }

    /// Act on `want`, the decision of this event and its price. Call it on
    /// every event, with a position or without.
    pub(crate) async fn step<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        live: &mut LiveDispatch,
        market: &Market<'_>,
        want: Option<(FlattenDecision, Decimal)>,
        take_profit: &TakeProfit,
    ) {
        self.observe(market.position, live);
        self.settle(venue, fill_sim, live, market.position).await;
        if live.cooling() {
            return;
        }
        let due = market.ts.0.saturating_sub(self.sent_ns) >= BAGGER_FLATTEN_COOLDOWN_NS;
        self.cancel_unwanted(venue, fill_sim, live, market, want, due)
            .await;
        self.judge(venue, fill_sim, live, market, due).await;
        if !due {
            return;
        }
        // No order can close dust, so nothing is held back for it.
        let position = market.position.abs();
        let full = position >= market.min_qty
            && want.is_some_and(|(decision, _)| decision.qty >= position);
        if self.order.is_none() && !full {
            release(live);
        }
        // One that has just filled is stamped before another is decided on.
        if let Some(want) = want
            && self.done.is_none()
        {
            self.send(venue, fill_sim, live, market, want, take_profit)
                .await;
        }
    }

    /// Take in what became of the orders that got no answer.
    async fn settle<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        live: &mut LiveDispatch,
        position: Decimal,
    ) {
        for (state, _) in live.unknown.take_settled(Origin::Bagger) {
            let Some(trim) = self.order.as_mut().filter(|trim| trim.sent.id.is_none()) else {
                // A taker order went ahead of it: it is not to rest beside
                // that.
                if let OrderState::Resting(id) = state {
                    live.cancel(vec![id], venue, fill_sim).await;
                }
                continue;
            };
            match state {
                OrderState::Resting(id) | OrderState::Closed(id) => {
                    trim.sent.found(id, position.abs());
                }
                OrderState::Filled(id) => {
                    trim.sent.found(id, position.abs());
                    self.filled_whole(id);
                }
                OrderState::Absent => {
                    let reason = trim.decision.reason;
                    self.order = None;
                    self.failed(reason, live);
                }
            }
        }
    }

    /// Cancel the resting order if it is not to stay. Its id is kept until it
    /// is judged.
    async fn cancel_unwanted<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        live: &mut LiveDispatch,
        market: &Market<'_>,
        want: Option<(FlattenDecision, Decimal)>,
        due: bool,
    ) {
        let Some(trim) = self.order.as_mut() else {
            return;
        };
        // What fills is stamped as of the latest look at its trigger.
        if let Some((decision, _)) = want
            && decision.reason == trim.decision.reason
        {
            trim.decision.commit = decision.commit;
        }
        let Some(id) = trim.sent.resting(fill_sim) else {
            return;
        };
        let position = market.position;
        let gives_way = if trim.full {
            // Its trigger is gone.
            due && want.is_none_or(|(decision, _)| decision.qty < position.abs())
        } else {
            live.exits.maker.live(position).is_some()
        };
        let replaced = due
            && want.is_some_and(|(decision, price)| {
                let unfilled = trim.sent.unfilled();
                let left = Some((trim.decision.reason, unfilled));
                decision.taker
                    || price != trim.sent.price
                    || size_for(&decision, position, left) != unfilled
            });
        if trim.over || live.exits.close.live(position).is_some() || gives_way || replaced {
            trim.cancelled = true;
            live.cancel(vec![id], venue, fill_sim).await;
        }
    }

    /// Once the order is off the book and the venue's position is the runner's,
    /// count what it sold and forget it.
    async fn judge<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &FillSim,
        live: &mut LiveDispatch,
        market: &Market<'_>,
        due: bool,
    ) {
        let Some(trim) = self.order.as_mut() else {
            return;
        };
        // An unanswered one waits for its lookup, and a taker order's fill gets
        // the cooldown to arrive. A maker order's id is kept while a cancel is
        // unconfirmed. A taker one never rests, and waits for none.
        let waits = if trim.decision.taker {
            !due
        } else {
            live.owes_cancel()
        };
        if trim.sent.id.is_none() || trim.sent.resting(fill_sim).is_some() || waits {
            return;
        }
        if trim.over {
            self.order = None;
            return;
        }
        if self.read_wait.is_some_and(|wait| !wait.due()) {
            return;
        }
        match venue.position(market.symbol).await {
            Ok(venue_pos) if (venue_pos.size.0 - market.position).abs() <= POSITION_NOISE => {
                self.read_wait = None;
                self.end(live);
                return;
            }
            // The reconciliation replays the fills, or sets the position from
            // the venue's.
            Ok(_) => self.reconcile |= trim.sent.disagrees(),
            Err(e) => {
                warn!(error = ?e, "bagger: cannot read the position");
                live.note_rate_limit(&e);
            }
        }
        self.read_wait = Some(Backoff::after(RETRY_FIRST));
    }

    /// Forget the order, which is off the book with every fill of it heard or
    /// seen in the position.
    fn end(&mut self, live: &mut LiveDispatch) {
        let Some(trim) = self.order.take() else {
            return;
        };
        let sold = trim.sent.filled + trim.sent.unheard();
        if trim.sent.is_whole(sold) {
            self.stamp(trim.decision.commit);
            return;
        }
        if sold > Decimal::ZERO {
            self.left = Some((trim.decision.reason, trim.sent.size - sold));
        }
        if !trim.cancelled {
            self.failed(trim.decision.reason, live);
        }
    }

    async fn send<V: Venue>(
        &mut self,
        venue: &V,
        fill_sim: &mut FillSim,
        live: &mut LiveDispatch,
        market: &Market<'_>,
        (decision, price): (FlattenDecision, Decimal),
        take_profit: &TakeProfit,
    ) {
        let position = market.position.abs();
        // One at a time. A taker order goes ahead of a maker one, which has
        // been told to cancel or has had no answer.
        let behind = self
            .order
            .as_ref()
            .is_some_and(|trim| !decision.taker || trim.decision.taker);
        let full = decision.qty >= position;
        let gives_way =
            !decision.taker && !full && live.exits.maker.live(market.position).is_some();
        let unanswered = !decision.taker && live.unknown.holds(Origin::Bagger);
        if behind
            || gives_way
            || unanswered
            || live.exits.close.live(market.position).is_some()
            || self
                .retry
                .as_ref()
                .is_some_and(|retry| retry.reason == decision.reason && !retry.wait.due())
        {
            return;
        }
        let size = size_for(&decision, market.position, self.left);
        if size <= Decimal::ZERO || size < market.min_qty {
            // Too little is left of a part filled trim to send: it is done.
            if self
                .left
                .is_some_and(|(reason, _)| reason == decision.reason)
            {
                self.stamp(decision.commit);
            }
            return;
        }
        if full && !live.flattening {
            live.cancel_all(venue, fill_sim, market).await;
            live.orders_cancelled();
            live.flattening = true;
        }
        if size + take_profit.offered(fill_sim) > position {
            if let Some((id, _)) = take_profit.resting(fill_sim) {
                live.cancel(vec![id], venue, fill_sim).await;
            }
            if !decision.taker && live.unknown.holds(Origin::TakeProfit) {
                return;
            }
        }
        // A maker order waits for every cancel: one owed may leave a grid that
        // fills the bag again. A taker close goes out all the same, also where
        // a cancel above was rate limited: the loss does not wait.
        if !decision.taker && (live.cooling() || live.owes_cancel()) {
            return;
        }
        self.sent_ns = market.ts.0;
        live.sent_since_cancel_all = true;
        let side = decision.side;
        let sent = if decision.taker {
            let (cancelled, result) = close_at_market(venue, market.symbol, side, Size(size)).await;
            live.forget_cancelled(cancelled, fill_sim, market.symbol);
            result
        } else {
            venue
                .reduce_only_limit(market.symbol, side, Price(price), Size(size))
                .await
                .map(Some)
        };
        let intent = QuoteIntent {
            symbol: market.symbol.clone(),
            side,
            price: Price(price),
            size: Size(size),
            tif: TimeInForce::PostOnly,
            kind: QuoteKind::Point,
            reduce_only: true,
        };
        let id = match sent {
            Ok(Some(id)) => {
                // Its fills are not the strategy's.
                fill_sim.mark_manager(id);
                if !decision.taker {
                    fill_sim.enqueue_place_with_id(intent, market.ts, id);
                }
                info!(
                    reason = decision.reason,
                    side = ?side,
                    qty = %size,
                    taker = decision.taker,
                    "bagger flatten (live)"
                );
                Some(id)
            }
            // The venue had nothing left to close: the position moved unseen.
            Ok(None) => {
                live.unknown.ask_reread();
                self.failed(decision.reason, live);
                return;
            }
            Err(e) => {
                warn!(
                    reason = decision.reason,
                    side = ?side,
                    qty = %size,
                    taker = decision.taker,
                    error = ?e,
                    "bagger flatten (live) FAILED"
                );
                live.note_rate_limit(&e);
                if decision.taker || !live.unknown.track_if_unknown(&e, &intent, Origin::Bagger) {
                    // A market order that got no answer may have filled: read
                    // the position before trimming again.
                    if matches!(e, VenueError::Unknown { .. }) {
                        live.unknown.ask_reread();
                    }
                    // The next book can win a post-only race: the cooldown
                    // is wait enough.
                    if is_post_only_race(&e) {
                        release(live);
                    } else {
                        self.failed(decision.reason, live);
                    }
                    return;
                }
                None
            }
        };
        self.order = Some(Trim {
            sent: RunnerOrder::new(id, price, size, position),
            decision,
            full,
            over: false,
            cancelled: false,
        });
    }
}

#[cfg(test)]
mod tests;
