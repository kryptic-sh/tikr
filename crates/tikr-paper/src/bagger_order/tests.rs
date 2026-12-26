//! A live runner with a long of two that the bagger reduces, while its order
//! rests, fills, is cancelled or gets no answer.

use std::sync::{
    Arc,
    Mutex,
};
use std::time::Duration;

use tikr_core::{
    Decimal,
    Level,
    MarketEvent,
    Position,
    Price,
    Side,
    SignedSize,
    Size,
    Snapshot,
    TimeInForce,
    Timestamp,
};
use tikr_strategy::{
    Action,
    Strategy,
    StrategyContext,
};
use tikr_venue::{
    OrderState,
    QuoteId,
    QuoteIntent,
    VenueError,
};
use tokio::sync::watch;
use tokio::time::{
    Instant,
    sleep_until,
};

use crate::dispatch::tests::{
    network,
    refused,
};
use crate::runner::tests::{
    Bidder,
    Call,
    MockVenue,
    Op,
    fill_sim,
    long_two,
    make_symbol,
    quiet_venue,
    test_config,
};
use crate::runner::{
    RunnerConfig,
    run_with_resume,
};
use crate::take_profit::tests::{
    Canceller,
    Desk,
    Exiter,
    Stopper,
    one,
    run,
    sold,
    tenths,
};
use crate::unknown::tests::unanswered;

/// A book update `secs` of event time in, bid at `bid` and asked a point above.
fn book(secs: u64, bid: i64) -> MarketEvent {
    let level = |price: i64| Level {
        price: Price(Decimal::from(price)),
        size: Size(Decimal::ONE),
    };
    MarketEvent::BookUpdate {
        snapshot: Snapshot {
            symbol: make_symbol(),
            bids: vec![level(bid)],
            asks: vec![level(bid + 1)],
            ts: Timestamp(secs * 1_000_000_000),
        },
    }
}

/// A venue holding the long of two, with one of `books` every 400 ms.
fn bagging(books: &[(u64, i64)]) -> MockVenue {
    let events = books.iter().map(|&(secs, bid)| book(secs, bid)).collect();
    let mut venue = quiet_venue(events);
    venue.gap = Duration::from_millis(400);
    *venue.position.lock().unwrap() = Decimal::from(2);
    venue
}

/// Books that are each past the bagger's cooldown after the one before, all at
/// the same price.
fn steady(updates: u64) -> Vec<(u64, i64)> {
    (1..=updates).map(|n| (n * 11, 100)).collect()
}

/// A maker trim of half the bag, due a second after the first book, and no
/// take-profit.
fn maker_trim(config: &mut RunnerConfig) {
    config.take_profit_pct = Decimal::ZERO;
    config.bagger.periodic_flatten_secs = 1;
    config.bagger.exit_taker = false;
}

/// The same for the whole bag.
fn maker_flatten(config: &mut RunnerConfig) {
    maker_trim(config);
    config.bagger.periodic_flatten_frac = Decimal::ONE;
}

/// An avg take-profit for `frac` of the bag, 10 bps past its entry, and no
/// take-profit of the runner's.
fn avg_tp(config: &mut RunnerConfig, frac: Decimal) {
    config.take_profit_pct = Decimal::ZERO;
    config.bagger.avg_tp_bps = Decimal::from(10);
    config.bagger.avg_tp_frac = frac;
}

/// What rests on the venue, as `(side, price, size)`.
fn rests(desk: &Desk) -> Vec<(Side, Decimal, Decimal)> {
    let resting = desk.resting.lock().unwrap();
    resting
        .iter()
        .map(|order| (order.side, order.price.0, order.size.0))
        .collect()
}

fn quotes(log: &[Call]) -> usize {
    log.iter()
        .filter(|call| matches!(call, Call::Quote(_)))
        .count()
}

#[tokio::test(start_paused = true)]
async fn one_bagger_order_rests_at_a_time() {
    let ran = run(
        bagging(&steady(6)),
        Canceller(Vec::new()),
        maker_trim,
        4,
        async |_| {},
    )
    .await;
    assert_eq!(ran.sizes(), [one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_bagger_order_is_cancelled_before_it_is_replaced() {
    let ran = run(
        bagging(&[(11, 100), (22, 100), (33, 110)]),
        Canceller(Vec::new()),
        maker_trim,
        4,
        async |_| {},
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [Call::ReduceOnlyLimit, Call::Cancel(id), Call::ReduceOnlyLimit]
                if *id == ran.limits[0].0
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_partly_filled_trim_is_replaced_for_what_it_left() {
    let ran = run(
        bagging(&[(11, 100), (22, 100), (33, 100), (44, 110), (55, 110)]),
        Canceller(Vec::new()),
        maker_trim,
        3,
        async |desk| {
            desk.at(1_000).await;
            desk.holds(tenths(16));
            // The first reduce-only limit, here the bagger's.
            let fill = sold(desk.take_profit(0), tenths(4), false);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), tenths(6)], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_trim_filled_whole_is_not_due_again_until_the_next_interval() {
    let ran = run(
        bagging(&[(1, 100), (101, 100), (112, 100), (123, 100), (134, 100)]),
        Canceller(Vec::new()),
        |config| {
            maker_trim(config);
            config.bagger.periodic_flatten_secs = 100;
        },
        4,
        async |desk| {
            desk.at(1_000).await;
            desk.holds(one());
            let fill = sold(desk.take_profit(0), one(), true);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_bagger_order_a_cancel_all_took_is_placed_again() {
    let books = [1, 101, 112, 123, 134, 145, 156, 167].map(|secs| (secs, 100));
    let ran = run(
        bagging(&books),
        Canceller(vec![112_000_000_000]),
        |config| {
            maker_trim(config);
            // Due once in the run, unless it is not counted as made.
            config.bagger.periodic_flatten_secs = 100;
        },
        5,
        async |_| {},
    )
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_refused_bagger_order_is_tried_again_after_a_wait() {
    let venue = bagging(&steady(8));
    venue.fail(Op::ReduceOnlyLimit, refused());
    let ran = run(venue, Canceller(Vec::new()), maker_trim, 5, async |desk| {
        // Two books after the refusal, and within the wait.
        desk.at(1_700).await;
        assert_eq!(desk.limits.lock().unwrap().len(), 1);
    })
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_full_flatten_cancels_the_grid_and_holds_it_until_flat() {
    let ran = run(
        bagging(&steady(12)),
        Bidder(true),
        maker_flatten,
        5,
        async |desk| {
            desk.at(3_000).await;
            let log = desk.log.lock().unwrap().clone();
            assert!(
                matches!(
                    log.as_slice(),
                    [Call::Quote(_), Call::CancelAll, Call::ReduceOnlyLimit]
                ),
                "{log:?}"
            );
            desk.holds(Decimal::ZERO);
            let fill = sold(desk.take_profit(0), Decimal::from(2), true);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    assert!(quotes(&ran.log) > 1, "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_taker_flatten_does_not_wait_for_an_owed_cancel() {
    let venue = bagging(&steady(3));
    for _ in 0..3 {
        venue.fail(Op::CancelAll, network());
    }
    let ran = run(
        venue,
        Bidder(true),
        |config| {
            maker_flatten(config);
            config.bagger.exit_taker = true;
        },
        2,
        async |_| {},
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [Call::Quote(_), Call::CancelAll, Call::MarketClose(Side::Ask, size), ..]
                if *size == Decimal::from(2)
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_maker_flatten_waits_for_the_cancel_of_the_grid() {
    let venue = bagging(&steady(10));
    venue.fail(Op::CancelAll, network());
    let ran = run(venue, Bidder(true), maker_flatten, 5, async |_| {}).await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [
                Call::Quote(_),
                Call::CancelAll,
                Call::CancelAll,
                Call::ReduceOnlyLimit
            ]
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_strategy_cancel_all_leaves_a_full_flatten_resting() {
    let ran = run(
        bagging(&steady(6)),
        Canceller(vec![33_000_000_000, 44_000_000_000]),
        maker_flatten,
        4,
        async |_| {},
    )
    .await;
    assert!(
        matches!(ran.log.as_slice(), [Call::CancelAll, Call::ReduceOnlyLimit]),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_flatten_whose_trigger_is_gone_is_withdrawn() {
    // The bag is worth 201 at the first mid and 181 at the second, against a
    // cap of 200.
    let ran = run(
        bagging(&[(11, 100), (22, 100), (33, 90), (44, 90), (55, 90)]),
        Bidder(true),
        |config| {
            config.take_profit_pct = Decimal::ZERO;
            config.bagger.inv_flat_wallet_pct = Decimal::from(2_000);
            config.bagger.exit_taker = false;
        },
        4,
        async |_| {},
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [Call::CancelAll, Call::ReduceOnlyLimit, Call::Cancel(id), Call::Quote(_), ..]
                if *id == ran.limits[0].0
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn the_take_profit_gives_room_to_a_bagger_order() {
    let books = [1, 2, 3, 200, 211, 222, 233, 244].map(|secs| (secs, 100));
    let ran = run(
        bagging(&books),
        Canceller(Vec::new()),
        |config| {
            config.bagger.periodic_flatten_secs = 100;
            config.bagger.periodic_flatten_frac = Decimal::new(75, 2);
            config.bagger.exit_taker = false;
        },
        5,
        async |_| {},
    )
    .await;
    // The take-profit for one, then the trim for one and a half.
    assert_eq!(ran.sizes(), [one(), tenths(15)], "{:?}", ran.log);
    assert!(
        matches!(
            ran.log.as_slice(),
            [Call::ReduceOnlyLimit, Call::Cancel(id), Call::ReduceOnlyLimit]
                if *id == ran.limits[0].0
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn no_bagger_order_goes_out_beside_a_held_close() {
    let venue = bagging(&steady(5));
    for _ in 0..5 {
        venue.fail(Op::Quote, network());
    }
    let ran = run(venue, Stopper(false), maker_trim, 3, async |_| {}).await;
    assert!(ran.limits.is_empty(), "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn no_trim_goes_out_while_an_exit_waits() {
    let venue = bagging(&steady(5));
    for _ in 0..5 {
        venue.fail(Op::Quote, network());
    }
    let strategy = Exiter {
        at: 11_000_000_000,
        cancel_first: false,
    };
    let ran = run(venue, strategy, maker_trim, 3, async |_| {}).await;
    assert!(ran.limits.is_empty(), "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_bag_closed_by_something_else_takes_the_bagger_order_off() {
    let ran = run(
        bagging(&steady(6)),
        Canceller(Vec::new()),
        maker_trim,
        4,
        async |desk| {
            desk.at(1_000).await;
            desk.holds(Decimal::ZERO);
            let fill = sold(QuoteId::new(), Decimal::from(2), true);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    let first = ran.limits[0].0;
    assert!(
        ran.log
            .iter()
            .any(|call| matches!(call, Call::Cancel(id) if *id == first)),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_resting_trim_does_not_hide_the_stop_loss() {
    // The periodic trim stays due while it rests, and the bag then loses 19.
    let ran = run(
        bagging(&[(1, 100), (12, 100), (23, 40), (34, 40)]),
        Canceller(Vec::new()),
        |config| {
            maker_trim(config);
            config.bagger.size_gate_pct = Decimal::ONE;
            config.bagger.sl_pct = Decimal::from(10);
        },
        3,
        async |_| {},
    )
    .await;
    assert_eq!(ran.sizes(), [one(), Decimal::from(2)], "{:?}", ran.log);
    assert!(
        matches!(
            ran.log.as_slice(),
            [
                Call::ReduceOnlyLimit,
                Call::Cancel(_),
                Call::CancelAll,
                Call::ReduceOnlyLimit
            ]
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_maker_order_a_taker_one_went_ahead_of_is_cancelled() {
    let venue = bagging(&[
        (10, 100),
        (30, 100),
        (41, 100),
        (52, 100),
        (63, 100),
        (74, 100),
    ]);
    let id = QuoteId::new();
    venue.fail(Op::ReduceOnlyLimit, unanswered());
    *venue.status.lock().unwrap() = OrderState::Resting(id);
    let ran = run(
        venue,
        Canceller(Vec::new()),
        |config| {
            config.take_profit_pct = Decimal::ZERO;
            config.bagger.avg_tp_bps = Decimal::from(10);
            config.bagger.periodic_flatten_secs = 15;
        },
        4,
        async |_| {},
    )
    .await;
    assert!(
        ran.log
            .iter()
            .any(|call| matches!(call, Call::MarketClose(..))),
        "{:?}",
        ran.log
    );
    assert!(
        ran.log
            .iter()
            .any(|call| matches!(call, Call::Cancel(cancelled) if *cancelled == id)),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_full_flatten_gives_the_strategy_its_orders_until_the_next_try() {
    let venue = bagging(&steady(7));
    for _ in 0..3 {
        venue.fail(
            Op::ReduceOnlyLimit,
            VenueError::Rejected {
                reason: "-5022 Post Only".into(),
            },
        );
    }
    let ran = run(venue, Bidder(true), maker_flatten, 4, async |_| {}).await;
    // Each try after a post-only race comes with the next book past the
    // cooldown, and the fourth rests.
    let tries: Vec<&Call> = ran.log.iter().skip(1).collect();
    assert_eq!(tries.len(), 3 * 4 - 1, "{:?}", ran.log);
    for (n, call) in tries.iter().enumerate() {
        let expected = match n % 3 {
            0 => matches!(call, Call::CancelAll),
            1 => matches!(call, Call::ReduceOnlyLimit),
            _ => matches!(call, Call::Quote(_)),
        };
        assert!(expected, "{:?}", ran.log);
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_flatten_refused_otherwise_gives_the_strategy_its_orders_too() {
    let venue = bagging(&steady(2));
    venue.fail(Op::ReduceOnlyLimit, refused());
    let ran = run(venue, Bidder(true), maker_flatten, 2, async |_| {}).await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [
                Call::Quote(_),
                Call::CancelAll,
                Call::ReduceOnlyLimit,
                Call::Quote(_)
            ]
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_rate_limited_cancel_of_the_grid_does_not_keep_a_taker_flatten_back() {
    let venue = bagging(&steady(3));
    venue.fail(
        Op::CancelAll,
        VenueError::RateLimited {
            retry_after_ms: 60_000,
        },
    );
    let ran = run(
        venue,
        Bidder(true),
        |config| {
            maker_flatten(config);
            config.bagger.exit_taker = true;
        },
        2,
        async |_| {},
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [Call::Quote(_), Call::CancelAll, Call::MarketClose(Side::Ask, size), ..]
                if *size == Decimal::from(2)
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_resting_maker_flatten_does_not_starve_a_due_taker_trim() {
    // The average take-profit for the whole bag rests at the ask when the
    // periodic trim, a taker one, comes due.
    let ran = run(
        bagging(&[(10, 100), (30, 100)]),
        Canceller(Vec::new()),
        |config| {
            avg_tp(config, Decimal::ONE);
            config.bagger.periodic_flatten_secs = 15;
        },
        2,
        async |_| {},
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [
                Call::CancelAll,
                Call::ReduceOnlyLimit,
                Call::Cancel(_),
                Call::MarketClose(Side::Ask, size)
            ] if *size == one()
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn the_wait_of_one_trigger_does_not_hold_another_back() {
    let venue = bagging(&[(1, 100), (12, 100), (23, 40)]);
    venue.fail(Op::ReduceOnlyLimit, refused());
    let ran = run(
        venue,
        Canceller(Vec::new()),
        |config| {
            maker_trim(config);
            config.bagger.size_gate_pct = Decimal::ONE;
            config.bagger.sl_pct = Decimal::from(10);
        },
        2,
        async |_| {},
    )
    .await;
    // The trim that was refused, then the stop-loss within its wait.
    assert_eq!(ran.sizes(), [one(), Decimal::from(2)], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_full_flatten_is_done_also_when_something_else_closes_the_bag() {
    let ran = run(
        bagging(&[(11, 100), (22, 90), (33, 90), (44, 90), (55, 90), (66, 90)]),
        Canceller(Vec::new()),
        |config| {
            config.take_profit_pct = Decimal::ZERO;
            config.bagger.loss_lock_pct = Decimal::from(10);
            config.bagger.exit_taker = false;
        },
        4,
        async |desk| {
            desk.at(1_000).await;
            desk.holds(Decimal::ZERO);
            let fill = sold(QuoteId::new(), Decimal::from(2), true);
            desk.fills.send(fill).unwrap();
            // The next bag, at the price of the first.
            desk.at(1_400).await;
            desk.holds(Decimal::from(2));
            let mut fill = sold(QuoteId::new(), Decimal::from(2), true);
            fill.side = Side::Bid;
            fill.price = Price(Decimal::from(50));
            fill.trade_id = Some(8);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [Decimal::from(2)], "{:?}", ran.log);
}

/// The position and the count of resting orders a strategy saw at each book.
type Seen = Arc<Mutex<Vec<(Decimal, usize)>>>;

/// Bids far under the market and buys one at it, on the books with these times.
struct Regrid {
    at: Vec<u64>,
    seen: Seen,
}

impl Strategy for Regrid {
    type Config = ();

    fn new((): ()) -> Self {
        Self {
            at: Vec::new(),
            seen: Seen::default(),
        }
    }

    fn name(&self) -> &str {
        "regrid"
    }

    fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<Action> {
        Vec::new()
    }

    fn on_event(&mut self, ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        let MarketEvent::BookUpdate { snapshot } = event else {
            return Vec::new();
        };
        self.seen
            .lock()
            .unwrap()
            .push((ctx.position.size.0, ctx.open_quotes.len()));
        if !self.at.contains(&(snapshot.ts.0 / 1_000_000_000)) {
            return Vec::new();
        }
        [(90, TimeInForce::PostOnly), (101, TimeInForce::IOC)]
            .map(|(price, tif)| {
                Action::Quote(QuoteIntent {
                    symbol: ctx.symbol.clone(),
                    side: Side::Bid,
                    price: Price(Decimal::from(price)),
                    size: Size(one()),
                    tif,
                    kind: tikr_core::QuoteKind::Point,
                    reduce_only: false,
                })
            })
            .into()
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_paper_flatten_drops_the_grid_and_keeps_its_window() {
    let temp = tempfile::TempDir::new().unwrap();
    let (stop, shutdown) = watch::channel(false);
    let mut config = test_config(temp.path().into());
    config.bagger.periodic_flatten_secs = 1;
    config.bagger.periodic_flatten_frac = Decimal::ONE;
    let books = [10, 11, 12, 14, 15, 17, 25];
    let venue = quiet_venue(books.map(|secs| book(secs, 100)).into());
    let seen = Seen::default();
    let strategy = Regrid {
        at: vec![10, 14],
        seen: seen.clone(),
    };
    let runner = run_with_resume(
        venue,
        strategy,
        fill_sim(),
        make_symbol(),
        shutdown,
        config,
        None,
        None,
        None,
        None,
        None,
    );
    let end = async {
        sleep_until(Instant::now() + Duration::from_secs(1)).await;
        stop.send(true).unwrap();
    };
    tokio::join!(runner, end);
    // Flattened at 14 s, not again within the window at 17 s, and at 25 s. The
    // two orders are on their way at 11 s and 15 s.
    let flat = (Decimal::ZERO, 0);
    let sent = (Decimal::ZERO, 2);
    let long = (one(), 1);
    assert_eq!(
        *seen.lock().unwrap(),
        [flat, sent, long, flat, sent, long, flat]
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_avg_take_profit_the_market_has_passed_rests_at_the_ask_and_follows_it() {
    // The entry is 50. The second book comes within the pace of the first order.
    let ran = run(
        bagging(&[(11, 100), (12, 95), (22, 90)]),
        Canceller(Vec::new()),
        |config| avg_tp(config, Decimal::ONE),
        2,
        async |desk| {
            let two = Decimal::from(2);
            desk.at(1_000).await;
            assert_eq!(rests(&desk), [(Side::Ask, Decimal::from(101), two)]);
            desk.at(1_400).await;
            assert_eq!(rests(&desk), [(Side::Ask, Decimal::from(91), two)]);
        },
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [
                Call::CancelAll,
                Call::ReduceOnlyLimit,
                Call::Cancel(_),
                Call::ReduceOnlyLimit
            ]
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_half_avg_take_profit_the_market_has_passed_rests_at_the_ask_and_follows_it() {
    let ran = run(
        bagging(&[(11, 100), (12, 95), (22, 90)]),
        Canceller(Vec::new()),
        |config| avg_tp(config, Decimal::new(5, 1)),
        2,
        async |desk| {
            desk.at(1_000).await;
            assert_eq!(rests(&desk), [(Side::Ask, Decimal::from(101), one())]);
            desk.at(1_400).await;
            assert_eq!(rests(&desk), [(Side::Ask, Decimal::from(91), one())]);
        },
    )
    .await;
    assert!(
        matches!(
            ran.log.as_slice(),
            [
                Call::ReduceOnlyLimit,
                Call::Cancel(_),
                Call::ReduceOnlyLimit
            ]
        ),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn a_short_avg_take_profit_the_market_has_passed_rests_at_the_bid_and_follows_it() {
    let venue = bagging(&[(11, 100), (12, 105), (22, 110)]);
    *venue.position.lock().unwrap() = Decimal::from(-2);
    run(
        venue,
        Canceller(Vec::new()),
        |config| {
            avg_tp(config, Decimal::ONE);
            // Sold at 200, far above the market.
            config.seed_position = Some(Position {
                size: SignedSize(Decimal::from(-2)),
                ..long_two(200)
            });
        },
        2,
        async |desk| {
            let two = Decimal::from(2);
            desk.at(1_000).await;
            assert_eq!(rests(&desk), [(Side::Bid, Decimal::from(100), two)]);
            desk.at(1_400).await;
            assert_eq!(rests(&desk), [(Side::Bid, Decimal::from(110), two)]);
        },
    )
    .await;
}
