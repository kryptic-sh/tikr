//! A live runner with a long of two, and a take-profit for half of it, while
//! the order is cancelled, filled or lost.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tikr_core::{
    Asset, Decimal, Fill, MarketEvent, Notional, Price, Side, Size, TimeInForce, Timestamp,
};
use tikr_strategy::{Action, Strategy, StrategyContext};
use tikr_venue::{OpenOrder, OrderState, QuoteId, QuoteIntent, VenueError};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep_until};

use crate::dispatch::tests::{Bench, network, refused};
use crate::runner::tests::{
    Call, MockVenue, Op, book_event, fill_sim, long_two, make_symbol, quiet_venue, test_config,
};
use crate::runner::{RunnerConfig, run_with_resume};
use crate::unknown::tests::unanswered;
use crate::unknown::{LOOKUP_TRIES, Origin};

/// Cancels everything on the book updates with these numbers.
struct Canceller(Vec<u64>);

impl Strategy for Canceller {
    type Config = ();

    fn new((): ()) -> Self {
        Self(Vec::new())
    }

    fn name(&self) -> &str {
        "canceller"
    }

    fn on_event(&mut self, _: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        match event {
            MarketEvent::BookUpdate { snapshot } if self.0.contains(&snapshot.ts.0) => {
                vec![Action::CancelAll]
            }
            _ => Vec::new(),
        }
    }
}

/// Sends one stop for the whole bag, on the first book update.
struct Stopper(bool);

impl Strategy for Stopper {
    type Config = ();

    fn new((): ()) -> Self {
        Self(false)
    }

    fn name(&self) -> &str {
        "stopper"
    }

    fn on_event(&mut self, ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        if !matches!(event, MarketEvent::BookUpdate { .. }) || std::mem::replace(&mut self.0, true)
        {
            return Vec::new();
        }
        vec![Action::Quote(QuoteIntent {
            symbol: ctx.symbol.clone(),
            side: Side::Ask,
            price: Price(Decimal::from(100)),
            size: Size(Decimal::from(2)),
            tif: TimeInForce::IOC,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: true,
        })]
    }
}

/// A venue holding the long of two, with book update `n` at `n` times 400 ms.
/// The take-profit goes out at the first status tick, at 1 s.
fn holding(updates: u64) -> MockVenue {
    let mut venue = quiet_venue((1..=updates).map(book_event).collect());
    venue.gap = Duration::from_millis(400);
    *venue.position.lock().unwrap() = Decimal::from(2);
    venue
}

/// What a test reaches on the venue and the stream while the runner trades.
struct Desk {
    start: Instant,
    position: Arc<Mutex<Decimal>>,
    resting: Arc<Mutex<Vec<OpenOrder>>>,
    trades: Arc<Mutex<Vec<Fill>>>,
    limits: Arc<Mutex<Vec<(QuoteId, Decimal)>>>,
    fills: mpsc::UnboundedSender<Fill>,
}

impl Desk {
    async fn at(&self, millis: u64) {
        sleep_until(self.start + Duration::from_millis(millis)).await;
    }

    /// The id of the take-profit sent `nth`, from 0.
    fn take_profit(&self, nth: usize) -> QuoteId {
        self.limits.lock().unwrap()[nth].0
    }

    /// The venue's position is now `size`.
    fn holds(&self, size: Decimal) {
        *self.position.lock().unwrap() = size;
    }
}

/// What the runner did.
struct Ran {
    log: Vec<Call>,
    limits: Vec<(QuoteId, Decimal)>,
    reconciles: u32,
}

impl Ran {
    /// The size of each take-profit sent.
    fn sizes(&self) -> Vec<Decimal> {
        self.limits.iter().map(|(_, size)| *size).collect()
    }
}

/// Run `strategy` for `seconds`, while `acts` changes the venue.
async fn run(
    venue: MockVenue,
    strategy: impl Strategy,
    tune: impl FnOnce(&mut RunnerConfig),
    seconds: u64,
    acts: impl AsyncFnOnce(Desk),
) -> Ran {
    let temp = tempfile::TempDir::new().unwrap();
    let (log, limits, reconciles) = (
        venue.log.clone(),
        venue.limits.clone(),
        venue.reconciles.clone(),
    );
    let (fills, fill_rx) = mpsc::unbounded_channel::<Fill>();
    let desk = Desk {
        start: Instant::now(),
        position: venue.position.clone(),
        resting: venue.resting.clone(),
        trades: venue.trades.clone(),
        limits: limits.clone(),
        fills: fills.clone(),
    };
    let (_wallet, wallet_rx) = watch::channel(Decimal::from(10));
    let (stop, shutdown) = watch::channel(false);
    let mut config = test_config(temp.path().into());
    config.seed_position = Some(long_two(50));
    config.wallet_rx = Some(wallet_rx);
    config.take_profit_pct = Decimal::ONE;
    tune(&mut config);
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
        Some(fill_rx),
        None,
    );
    let script = async {
        let end = desk.start + Duration::from_secs(seconds);
        acts(desk).await;
        sleep_until(end).await;
        stop.send(true).unwrap();
    };
    tokio::join!(runner, script);
    drop(fills);
    let log = log.lock().unwrap().clone();
    let limits = limits.lock().unwrap().clone();
    let reconciles = *reconciles.lock().unwrap();
    Ran {
        log,
        limits,
        reconciles,
    }
}

/// A sale of `size` by the order `id`, as trade 7.
fn sold(id: QuoteId, size: Decimal, is_full: bool) -> Fill {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    Fill {
        quote_id: id,
        price: Price(Decimal::from(101)),
        size: Size(size),
        fee_asset: Asset::new("USDC"),
        fee_amount: Decimal::ZERO,
        fee_quote: Notional(Decimal::ZERO),
        side: Side::Ask,
        ts: Timestamp(u64::try_from(now.as_nanos()).unwrap()),
        is_full,
        trade_id: Some(7),
    }
}

fn one() -> Decimal {
    Decimal::ONE
}

fn tenths(n: i64) -> Decimal {
    Decimal::new(n, 1)
}

#[tokio::test(start_paused = true)]
async fn a_cancel_all_brings_the_take_profit_back() {
    let ran = run(holding(15), Canceller(vec![4, 9]), |_| {}, 6, async |_| {}).await;
    assert_eq!(ran.sizes(), [one(), one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_all_owed_then_confirmed_brings_the_take_profit_back() {
    let venue = holding(15);
    venue.fail(
        Op::CancelAll,
        VenueError::RateLimited {
            retry_after_ms: 2_000,
        },
    );
    let ran = run(venue, Canceller(vec![4]), |_| {}, 6, async |_| {}).await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn the_sweep_brings_the_take_profit_back() {
    let ran = run(
        holding(3),
        Canceller(Vec::new()),
        |_| {},
        33,
        async |desk| {
            desk.at(5_000).await;
            for price in [90, 91, 92, 93] {
                desk.resting.lock().unwrap().push(OpenOrder {
                    id: QuoteId::new(),
                    symbol: make_symbol(),
                    side: Side::Bid,
                    price: Price(Decimal::from(price)),
                    size: Size(Decimal::ONE),
                });
            }
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_take_profit_the_venue_dropped_is_placed_again() {
    // The listing at 30 s lacks it, and nothing sold it.
    let ran = run(
        holding(3),
        Canceller(Vec::new()),
        |_| {},
        33,
        async |desk| {
            desk.at(5_000).await;
            desk.resting.lock().unwrap().clear();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_close_that_clears_its_side_brings_the_take_profit_back() {
    let mut venue = quiet_venue(vec![book_event(10_000_000_000), book_event(12_000_000_000)]);
    venue.gap = Duration::from_millis(1_400);
    *venue.position.lock().unwrap() = Decimal::from(2);
    venue.fail(Op::MarketClose, refused());
    venue.fail(Op::MarketClose, network());
    let tune = |config: &mut RunnerConfig| config.bagger.periodic_flatten_secs = 1;
    let ran = run(venue, Canceller(Vec::new()), tune, 5, async |_| {}).await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

/// The fill comes twice by the stream, then the cancel-all.
#[tokio::test(start_paused = true)]
async fn a_partly_filled_take_profit_is_placed_again_for_the_rest() {
    let ran = run(
        holding(15),
        Canceller(vec![4]),
        |_| {},
        6,
        async |desk| {
            desk.at(1_200).await;
            desk.holds(tenths(16));
            for _ in 0..2 {
                let fill = sold(desk.take_profit(0), tenths(4), false);
                desk.fills.send(fill).unwrap();
            }
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), tenths(6)], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_fill_only_the_reconciliation_has_counts_against_the_take_profit() {
    let ran = run(
        holding(15),
        Canceller(vec![4]),
        |_| {},
        6,
        async |desk| {
            desk.at(1_200).await;
            desk.holds(tenths(16));
            let fill = sold(desk.take_profit(0), tenths(4), false);
            desk.trades.lock().unwrap().push(fill);
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), tenths(6)], "{:?}", ran.log);
}

/// Neither the stream nor the trades tell of it.
#[tokio::test(start_paused = true)]
async fn a_fill_only_the_position_shows_counts_against_the_take_profit() {
    for (position, sizes) in [(tenths(16), vec![one(), tenths(6)]), (one(), vec![one()])] {
        let ran = run(
            holding(15),
            Canceller(vec![4]),
            |_| {},
            8,
            async |desk| {
                desk.at(1_200).await;
                desk.holds(position);
            },
        )
        .await;
        assert_eq!(ran.sizes(), sizes, "{position}: {:?}", ran.log);
    }
}

#[tokio::test(start_paused = true)]
async fn a_fill_that_comes_after_the_cancel_is_waited_for() {
    let ran = run(
        holding(15),
        Canceller(vec![4]),
        |_| {},
        6,
        async |desk| {
            desk.at(1_200).await;
            desk.holds(one());
            desk.at(2_400).await;
            let fill = sold(desk.take_profit(0), one(), true);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one()], "{:?}", ran.log);
    // The stream was given the time: no reconciliation was asked for.
    assert_eq!(ran.reconciles, 0);
}

/// The next one is out before the fill of the old one arrives.
#[tokio::test(start_paused = true)]
async fn a_late_fill_takes_the_next_take_profit_off_the_book() {
    let ran = run(
        holding(15),
        Canceller(vec![4]),
        |_| {},
        6,
        async |desk| {
            desk.at(2_200).await;
            desk.holds(one());
            let fill = sold(desk.take_profit(0), one(), true);
            desk.fills.send(fill).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
    let second = ran.limits[1].0;
    assert!(
        ran.log
            .iter()
            .any(|call| matches!(call, Call::Cancel(id) if *id == second)),
        "{:?}",
        ran.log
    );
}

#[tokio::test(start_paused = true)]
async fn no_take_profit_goes_out_beside_a_held_close() {
    let venue = holding(3);
    venue.fail(Op::Quote, refused());
    for _ in 0..10 {
        venue.fail(Op::Quote, network());
    }
    let ran = run(venue, Stopper(false), |_| {}, 4, async |_| {}).await;
    assert!(ran.limits.is_empty(), "{:?}", ran.log);
}

/// A take-profit with no answer, half the bag sold by an order under an id the
/// runner does not know, and the cancel-all that settles it.
#[tokio::test(start_paused = true)]
async fn an_unanswered_take_profit_that_sold_before_a_cancel_all_is_not_sent_again() {
    let venue = holding(25);
    venue.fail(Op::ReduceOnlyLimit, unanswered());
    for _ in 0..20 {
        venue.fail(Op::Status, network());
    }
    let ran = run(
        venue,
        Canceller(vec![20]),
        |_| {},
        11,
        async |desk| {
            desk.at(1_200).await;
            desk.holds(one());
            desk.fills.send(sold(QuoteId::new(), one(), true)).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_take_profit_given_up_on_is_not_sent_again_for_what_it_may_have_sold() {
    let venue = holding(3);
    venue.fail(Op::ReduceOnlyLimit, unanswered());
    for _ in 0..LOOKUP_TRIES {
        venue.fail(
            Op::Status,
            VenueError::Rejected {
                reason: "no".into(),
            },
        );
    }
    let ran = run(
        venue,
        Canceller(Vec::new()),
        |_| {},
        70,
        async |desk| {
            desk.at(1_200).await;
            desk.holds(one());
            desk.fills.send(sold(QuoteId::new(), one(), true)).unwrap();
        },
    )
    .await;
    assert!(
        ran.log.iter().any(|call| matches!(call, Call::CancelAll)),
        "{:?}",
        ran.log
    );
    assert_eq!(ran.sizes(), [one()], "{:?}", ran.log);
}

/// The take-profit fills, and the bag changes side before it is judged: the new
/// one gets its own.
#[tokio::test(start_paused = true)]
async fn a_take_profit_of_the_old_bag_does_not_stand_for_the_new_one() {
    let ran = run(
        holding(15),
        Canceller(Vec::new()),
        |_| {},
        6,
        async |desk| {
            desk.at(1_200).await;
            desk.holds(-one());
            let take_profit = sold(desk.take_profit(0), one(), true);
            desk.fills.send(take_profit).unwrap();
            let mut other = sold(QuoteId::new(), Decimal::from(2), true);
            other.trade_id = Some(8);
            desk.fills.send(other).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), tenths(5)], "{:?}", ran.log);
}

/// Sends a resting exit for the whole bag on the book update with this number,
/// after a cancel-all if told to.
struct Exiter {
    at: u64,
    cancel_first: bool,
}

impl Strategy for Exiter {
    type Config = ();

    fn new((): ()) -> Self {
        Self {
            at: 0,
            cancel_first: false,
        }
    }

    fn name(&self) -> &str {
        "exiter"
    }

    fn on_event(&mut self, ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        let MarketEvent::BookUpdate { snapshot } = event else {
            return Vec::new();
        };
        if snapshot.ts.0 != self.at {
            return Vec::new();
        }
        let mut actions = Vec::new();
        if self.cancel_first {
            actions.push(Action::CancelAll);
        }
        actions.push(Action::Quote(QuoteIntent {
            symbol: ctx.symbol.clone(),
            side: Side::Ask,
            price: Price(Decimal::from(101)),
            size: Size(Decimal::from(2)),
            tif: TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: true,
        }));
        actions
    }
}

/// A venue that refuses the first order as post-only.
fn refusing_one(venue: MockVenue) -> MockVenue {
    venue.fail(
        Op::Quote,
        VenueError::Rejected {
            reason: "-5022 Post Only".into(),
        },
    );
    venue
}

/// How often the exit for the whole bag was sent.
fn exits(ran: &Ran) -> usize {
    ran.log
        .iter()
        .filter(|call| matches!(call, Call::Quote(q) if q.size.0 == Decimal::from(2)))
        .count()
}

#[tokio::test(start_paused = true)]
async fn an_exit_refused_after_a_cancel_all_is_sent_before_the_take_profit_returns() {
    let strategy = Exiter {
        at: 4,
        cancel_first: true,
    };
    let ran = run(refusing_one(holding(15)), strategy, |_| {}, 6, async |_| {}).await;
    assert_eq!(exits(&ran), 2, "{:?}", ran.log);
    // None while the exit waited, one once it was out.
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

#[tokio::test(start_paused = true)]
async fn a_resting_take_profit_gives_way_to_a_refused_exit() {
    let strategy = Exiter {
        at: 4,
        cancel_first: false,
    };
    let ran = run(refusing_one(holding(15)), strategy, |_| {}, 6, async |_| {}).await;
    assert_eq!(exits(&ran), 2, "{:?}", ran.log);
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
    let first = ran.limits[0].0;
    assert!(
        ran.log
            .iter()
            .any(|call| matches!(call, Call::Cancel(id) if *id == first)),
        "{:?}",
        ran.log
    );
}

/// The exit is given up for an order of the strategy's on its side.
#[tokio::test(start_paused = true)]
async fn the_take_profit_returns_once_the_exit_is_given_up() {
    let strategy = Exiter {
        at: 4,
        cancel_first: false,
    };
    let ran = run(
        refusing_one(holding(15)),
        strategy,
        |_| {},
        6,
        async |desk| {
            desk.at(1_800).await;
            desk.resting.lock().unwrap().push(OpenOrder {
                id: QuoteId::new(),
                symbol: make_symbol(),
                side: Side::Ask,
                price: Price(Decimal::from(105)),
                size: Size(Decimal::from(2)),
            });
        },
    )
    .await;
    assert_eq!(exits(&ran), 1, "{:?}", ran.log);
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

/// The take-profit still rests when the exit is due again.
#[tokio::test(start_paused = true)]
async fn a_held_exit_is_not_given_up_for_the_take_profit() {
    let mut bench = Bench::long();
    let take_profit = bench.rest_exit();
    bench.sim.mark_manager(take_profit);
    bench.venue.fail(Op::Quote, network());
    bench.run(vec![bench.exit(101)]).await;
    bench.sent();
    for _ in 0..3 {
        assert!(bench.after(1).await.is_empty());
    }
    bench.venue.resting.lock().unwrap().clear();
    assert_eq!(bench.after(1).await, ["exit Ask 1@101 PostOnly"]);
}

/// The listed order may be the take-profit that got no answer.
#[tokio::test(start_paused = true)]
async fn a_held_exit_is_not_given_up_for_an_unanswered_take_profit() {
    let mut bench = Bench::long();
    let take_profit = bench.rest_exit();
    *bench.venue.status.lock().unwrap() = OrderState::Resting(take_profit);
    let Action::Quote(intent) = bench.exit(101) else {
        unreachable!("an exit is a quote");
    };
    bench
        .live
        .unknown
        .track_if_unknown(&unanswered(), &intent, Origin::TakeProfit);
    bench.venue.fail(Op::Quote, network());
    bench.run(vec![bench.exit(101)]).await;
    for _ in 0..3 {
        bench.after(1).await;
    }
    bench.venue.resting.lock().unwrap().clear();
    let mut sent = Vec::new();
    for _ in 0..3 {
        sent.extend(bench.after(1).await);
    }
    assert_eq!(sent, ["exit Ask 1@101 PostOnly"]);
}

/// The venue goes on refusing it while other orders take the room.
#[tokio::test(start_paused = true)]
async fn a_take_profit_refused_as_reduce_only_is_tried_less_and_less_often() {
    let venue = holding(3);
    for _ in 0..10 {
        venue.fail(Op::ReduceOnlyLimit, refused());
    }
    let ran = run(venue, Canceller(Vec::new()), |_| {}, 7, async |_| {}).await;
    assert!((2..=4).contains(&ran.limits.len()), "{:?}", ran.log);
}

/// The fill of the take-profit, the sale of the rest and a new buy all come
/// before the next status tick.
#[tokio::test(start_paused = true)]
async fn a_bag_closed_and_opened_again_at_once_takes_profit_again() {
    let ran = run(
        holding(15),
        Canceller(Vec::new()),
        |_| {},
        6,
        async |desk| {
            desk.at(1_200).await;
            let take_profit = sold(desk.take_profit(0), one(), true);
            desk.fills.send(take_profit).unwrap();
            let mut rest = sold(QuoteId::new(), one(), true);
            rest.trade_id = Some(8);
            desk.fills.send(rest).unwrap();
            let mut entry = sold(QuoteId::new(), Decimal::from(2), true);
            entry.side = Side::Bid;
            entry.price = Price(Decimal::from(50));
            entry.trade_id = Some(9);
            desk.fills.send(entry).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

/// The listing the exit's retry reads can lag the take-profit's cancel.
#[tokio::test(start_paused = true)]
async fn a_cancelled_take_profit_still_listed_is_not_taken_for_an_exit() {
    let strategy = Exiter {
        at: 4,
        cancel_first: false,
    };
    let ran = run(
        refusing_one(holding(15)),
        strategy,
        |_| {},
        6,
        async |desk| {
            desk.at(2_400).await;
            desk.resting.lock().unwrap().push(OpenOrder {
                id: desk.take_profit(0),
                symbol: make_symbol(),
                side: Side::Ask,
                price: Price(Decimal::from(101)),
                size: Size(Decimal::ONE),
            });
            desk.at(3_200).await;
            desk.resting.lock().unwrap().clear();
        },
    )
    .await;
    assert_eq!(exits(&ran), 2, "{:?}", ran.log);
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
}

/// A take-profit looked up after a cancel-all was meant for it.
#[tokio::test(start_paused = true)]
async fn an_unwanted_take_profit_is_marked_before_its_cancel() {
    let mut bench = Bench::long();
    let id = QuoteId::new();
    *bench.venue.status.lock().unwrap() = OrderState::Resting(id);
    let Action::Quote(intent) = bench.exit(101) else {
        unreachable!("an exit is a quote");
    };
    bench
        .live
        .unknown
        .track_if_unknown(&unanswered(), &intent, Origin::TakeProfit);
    bench.live.unknown.cancelled_all();
    bench.after(1).await;
    assert!(bench.sim.is_manager(id));
}

/// The bag is sold and bought again between two status ticks, while the
/// take-profit of the old one still rests.
#[tokio::test(start_paused = true)]
async fn a_take_profit_resting_over_from_an_old_bag_is_replaced() {
    let ran = run(
        holding(15),
        Canceller(Vec::new()),
        |_| {},
        6,
        async |desk| {
            desk.at(1_200).await;
            let mut sale = sold(QuoteId::new(), Decimal::from(2), true);
            sale.trade_id = Some(8);
            desk.fills.send(sale).unwrap();
            let mut entry = sold(QuoteId::new(), Decimal::from(2), true);
            entry.side = Side::Bid;
            entry.price = Price(Decimal::from(50));
            entry.trade_id = Some(9);
            desk.fills.send(entry).unwrap();
        },
    )
    .await;
    assert_eq!(ran.sizes(), [one(), one()], "{:?}", ran.log);
    let first = ran.limits[0].0;
    assert!(
        ran.log
            .iter()
            .any(|call| matches!(call, Call::Cancel(id) if *id == first)),
        "{:?}",
        ran.log
    );
}
