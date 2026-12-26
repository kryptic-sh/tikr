use std::sync::atomic::Ordering;

use rust_decimal::Decimal;
use tikr_core::{
    MarketEvent,
    Price,
    QuoteKind,
    Side,
    Size,
    TimeInForce,
};
use tikr_strategy::{
    Action,
    Strategy,
    StrategyContext,
};
use tikr_venue::{
    OpenOrder,
    OrderState,
    QuoteId,
    QuoteIntent,
    VenueError,
};
use tokio::sync::{
    mpsc,
    watch,
};

use super::*;
use crate::dispatch::tests::{
    Bench,
    network,
};
use crate::runner::run_with_resume;
use crate::runner::tests::{
    Call,
    MockVenue,
    Op,
    book_event,
    fill_sim,
    long_two,
    make_symbol,
    quiet_venue,
    run_live_for,
    test_config,
};
use crate::unknown::tests::unanswered;

fn cancelled(log: &[Call]) -> Vec<QuoteId> {
    log.iter()
        .filter_map(|call| match call {
            Call::Cancel(id) => Some(*id),
            _ => None,
        })
        .collect()
}

/// Cancel as whoever stops the bot does, and tell which ids the venue was asked
/// to cancel.
async fn stop(bench: &Bench) -> Vec<QuoteId> {
    bench.venue.log.lock().unwrap().clear();
    bench.live.own.cancel(&bench.venue, &bench.symbol).await;
    cancelled(&bench.venue.log.lock().unwrap())
}

#[tokio::test(start_paused = true)]
async fn a_stop_cancels_the_orders_that_add_exposure_and_no_other() {
    let mut bench = Bench::long();
    // Resting, but not placed by the runner: made by hand.
    bench.rest(bench.intent(Side::Bid, 98, TimeInForce::PostOnly, false));
    bench.run(vec![bench.entry(), bench.exit(101)]).await;
    let placed = bench.venue.placed.lock().unwrap().clone();
    let entry = placed
        .iter()
        .find(|(_, side)| *side == Side::Bid)
        .unwrap()
        .0;
    assert_eq!(placed.len(), 2, "the entry and the exit were placed");
    assert_eq!(stop(&bench).await, [entry]);
    assert!(bench.live.own.left_open().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_replaced_order_is_cancelled_at_a_stop() {
    let mut bench = Bench::long();
    let id = bench.rest(bench.intent(Side::Bid, 98, TimeInForce::PostOnly, false));
    let intent = bench.intent(Side::Bid, 97, TimeInForce::PostOnly, false);
    bench.run(vec![Action::Requote { id, intent }]).await;
    assert_eq!(stop(&bench).await, [id]);
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_placement_is_looked_up_and_cancelled_at_a_stop() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.entry()]).await;
    let id = QuoteId::new();
    *bench.venue.status.lock().unwrap() = OrderState::Resting(id);
    assert_eq!(stop(&bench).await, [id]);
    assert!(bench.live.own.left_open().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_order_the_runner_found_by_lookup_is_cancelled_at_a_stop() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.entry()]).await;
    let id = QuoteId::new();
    *bench.venue.status.lock().unwrap() = OrderState::Resting(id);
    bench.after(2).await;
    assert_eq!(stop(&bench).await, [id]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_cancel_at_a_stop_is_tried_again() {
    let mut bench = Bench::long();
    bench.run(vec![bench.entry()]).await;
    bench.venue.fail(Op::Cancel, network());
    assert_eq!(stop(&bench).await.len(), 2);
    assert!(bench.live.own.left_open().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_cancel_rate_limited_past_the_budget_names_the_order() {
    let mut bench = Bench::long();
    bench.run(vec![bench.entry()]).await;
    let limited = VenueError::RateLimited {
        retry_after_ms: 60_000,
    };
    bench.venue.fail(Op::Cancel, limited);
    let started = Instant::now();
    // Not sent again into the limit.
    assert_eq!(stop(&bench).await.len(), 1);
    assert!(started.elapsed() < CANCEL_BUDGET);
    assert_eq!(
        bench.live.own.left_open(),
        ["buy 1 @ 99 may still be open: its cancel was not confirmed"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_position_left_without_an_exit_is_told() {
    let mut bench = Bench::long();
    bench.run(vec![bench.entry()]).await;
    assert_eq!(
        bench.live.own.unprotected().as_deref(),
        Some("the long position of 1 is left with no exit order resting")
    );
    bench.run(vec![bench.exit(101)]).await;
    assert_eq!(bench.live.own.unprotected(), None);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_of_all_never_confirmed_is_told() {
    let mut bench = Bench::long();
    bench.live.owe_cancel_all();
    bench.run(Vec::new()).await;
    assert_eq!(
        bench.live.own.left_open(),
        ["older orders may still be open: a cancel of all orders was never confirmed"]
    );
}

/// Bids 1 at 99 on every book update.
struct Bidding;

impl Strategy for Bidding {
    type Config = ();

    fn new((): ()) -> Self {
        Self
    }

    fn name(&self) -> &str {
        "bidding"
    }

    fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<Action> {
        Vec::new()
    }

    fn on_event(&mut self, ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        if !matches!(event, MarketEvent::BookUpdate { .. }) {
            return Vec::new();
        }
        vec![Action::Quote(QuoteIntent {
            symbol: ctx.symbol.clone(),
            side: Side::Bid,
            price: Price(Decimal::from(99)),
            size: Size(Decimal::ONE),
            tif: TimeInForce::PostOnly,
            kind: QuoteKind::Point,
            reduce_only: false,
        })]
    }
}

#[tokio::test(start_paused = true)]
async fn a_stopped_runner_tells_the_position_it_leaves() {
    let own = OwnOrders::default();
    let tap = own.clone();
    run_live_for(
        quiet_venue(Vec::new()),
        Bidding,
        |config| {
            config.own_orders = tap;
            config.seed_position = Some(long_two(100));
        },
        1,
    )
    .await;
    assert_eq!(
        own.unprotected().as_deref(),
        Some("the long position of 2 is left with no exit order resting")
    );
}

#[tokio::test(start_paused = true)]
async fn an_aborted_bot_leaves_its_orders_to_be_cancelled() {
    let own = OwnOrders::default();
    let temp = tempfile::TempDir::new().unwrap();
    let mut config = test_config(temp.path().into());
    config.own_orders = own.clone();
    let mut venue = quiet_venue(vec![book_event(1_000), book_event(2_000)]);
    // The second placement gets no answer while the bot lives.
    venue.quotes_answered = 1;
    let placed = venue.placed.clone();
    let (_fill_tx, fill_rx) = mpsc::unbounded_channel();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let bot = tokio::spawn(run_with_resume(
        venue,
        Bidding,
        fill_sim(),
        make_symbol(),
        shutdown_rx,
        config,
        None,
        None,
        None,
        Some(fill_rx),
        None,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    bot.abort();
    assert!(bot.await.unwrap_err().is_cancelled());

    let stopper = MockVenue::finite(Vec::new());
    own.cancel(&stopper, &make_symbol()).await;
    let id = placed.lock().unwrap()[0].0;
    assert_eq!(cancelled(&stopper.log.lock().unwrap()), [id]);
    assert_eq!(
        own.left_open(),
        ["buy 1 @ 99 may still be open: the bot was stopped while placing it"]
    );
}

#[tokio::test(start_paused = true)]
async fn an_order_one_listing_lacked_is_cancelled_once_listed_again() {
    let mut bench = Bench::long();
    bench.run(vec![bench.entry()]).await;
    bench.update_mirror();
    let id = bench.venue.placed.lock().unwrap()[0].0;
    let listed = OpenOrder {
        id,
        symbol: bench.symbol.clone(),
        side: Side::Bid,
        price: Price(Decimal::from(99)),
        size: Size(Decimal::ONE),
    };
    // Long enough for a listing to have to name it.
    bench.after(60).await;
    bench
        .sim
        .reconcile_quotes_for(&bench.symbol, &[], Instant::now());
    bench.run(Vec::new()).await;
    assert!(!bench.sim.is_tracked(id), "the listing dropped it");
    bench
        .sim
        .reconcile_quotes_for(&bench.symbol, &[listed], Instant::now());
    bench.run(Vec::new()).await;
    assert_eq!(stop(&bench).await, [id]);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_that_gets_no_answer_is_tried_again_within_the_budget() {
    let mut bench = Bench::long();
    bench.run(vec![bench.entry()]).await;
    bench.venue.silent_cancels.store(1, Ordering::Relaxed);
    assert_eq!(stop(&bench).await.len(), 2);
    assert!(bench.live.own.left_open().is_empty());
}
