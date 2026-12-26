use std::time::Duration;

use tikr_core::{
    Decimal,
    MarketEvent,
    Price,
    Side,
    Size,
};
use tikr_strategy::{
    Action,
    Strategy,
    StrategyContext,
};
use tikr_venue::QuoteIntent;
use tokio::sync::watch;

use super::PositionCap;
use crate::runner::tests::{
    Bidder,
    Call,
    MockVenue,
    book_event,
    long_two,
    quiet_venue,
    run_live_for,
};

/// A venue with a book update in each of the first four seconds.
fn four_updates() -> MockVenue {
    let mut venue = quiet_venue((1..=4).map(|n| book_event(n * 1_000)).collect());
    venue.gap = Duration::from_secs(1);
    venue
}

fn quotes(log: &[Call]) -> usize {
    log.iter()
        .filter(|call| matches!(call, Call::Quote(_)))
        .count()
}

/// Run a bidder from `first`, send `then` after two updates, and count the bids
/// sent before that and in all.
async fn bids_around(first: PositionCap, then: PositionCap) -> (usize, usize) {
    let venue = four_updates();
    let log = venue.log.clone();
    let (cap, cap_rx) = watch::channel(first);
    let change = async {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        let before = quotes(&log.lock().unwrap());
        cap.send(then).unwrap();
        before
    };
    let tune = |config: &mut crate::RunnerConfig| config.max_position_rx = Some(cap_rx);
    let (all, before) = tokio::join!(run_live_for(venue, Bidder(true), tune, 6), change);
    (before, quotes(&all))
}

#[tokio::test(start_paused = true)]
async fn no_order_goes_out_before_the_account_is_read() {
    let read = PositionCap::Limit(Decimal::from(1_000));
    assert_eq!(bids_around(PositionCap::Unread, read).await, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn a_wallet_emptied_while_running_stops_the_adding_orders() {
    let funded = PositionCap::Limit(Decimal::from(1_000));
    let empty = PositionCap::Limit(Decimal::ZERO);
    assert_eq!(bids_around(funded, empty).await, (2, 2));
}

/// Bids on the first book update, and closes a long of two on the second.
struct BidThenClose(u32);

impl Strategy for BidThenClose {
    type Config = ();

    fn new((): ()) -> Self {
        Self(0)
    }

    fn name(&self) -> &str {
        "bid-then-close"
    }

    fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<Action> {
        Vec::new()
    }

    fn on_event(&mut self, ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        if !matches!(event, MarketEvent::BookUpdate { .. }) {
            return Vec::new();
        }
        self.0 += 1;
        let (side, size, tif, reduce_only) = match self.0 {
            1 => (Side::Bid, 1, tikr_core::TimeInForce::PostOnly, false),
            2 => (Side::Ask, 2, tikr_core::TimeInForce::IOC, true),
            _ => return Vec::new(),
        };
        vec![Action::Quote(QuoteIntent {
            symbol: ctx.symbol.clone(),
            side,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::from(size)),
            tif,
            kind: tikr_core::QuoteKind::Point,
            reduce_only,
        })]
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_close_goes_out_before_the_account_is_read() {
    let venue = four_updates();
    *venue.position.lock().unwrap() = Decimal::from(2);
    let (_cap, cap_rx) = watch::channel(PositionCap::Unread);
    let tune = |config: &mut crate::RunnerConfig| {
        config.seed_position = Some(long_two(50));
        config.max_position_rx = Some(cap_rx);
    };
    let log = run_live_for(venue, BidThenClose(0), tune, 6).await;
    let sent: Vec<bool> = log
        .iter()
        .filter_map(|call| match call {
            Call::Quote(quote) => Some(quote.reduce_only),
            _ => None,
        })
        .collect();
    // The close, tried again for as long as no fill comes, and nothing else.
    assert!(
        !sent.is_empty() && sent.iter().all(|close| *close),
        "{log:?}"
    );
}
