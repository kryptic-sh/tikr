use super::*;
use crate::dispatch::tests::{
    Bench,
    network,
};
use crate::runner::run_with_resume;
use crate::runner::tests::{
    Bidder,
    Call,
    Op,
    book_event,
    fill_sim,
    long_two,
    make_symbol,
    quiet_venue,
    run_live_for,
    test_config,
};
use std::sync::atomic::{
    AtomicBool,
    Ordering,
};
use std::sync::{
    Arc,
    RwLock,
};
use std::time::Duration;
use tempfile::TempDir;
use tikr_core::{
    Level,
    MarketEvent,
    Notional,
    Position,
    Price,
    QuoteKind,
    Side,
    SignedSize,
    Size,
    Snapshot,
    TimeInForce,
    Timestamp,
};
use tikr_strategy::{
    Action,
    LadderReentry,
    LadderReentryConfig,
    MicroMeanReversion,
    MicroMeanReversionConfig,
};
use tikr_venue::{
    OpenOrder,
    QuoteId,
};
use tokio::sync::watch;

fn micro_mean_reversion() -> MicroMeanReversion {
    MicroMeanReversion::new(MicroMeanReversionConfig {
        notional_per_order: Decimal::from(100),
        trigger_bps: 10,
        entry_bps: 2,
        exit_bps: 6,
        max_open_entries: 1,
        confirm_touch: false,
        tp_relax_trigger_bps: 0,
        tp_relax_floor_bps: 0,
        add_block_bps: 0,
        entry_cooldown_ms: 0,
        entry_from_touch: false,
    })
}

fn ladder() -> LadderReentry {
    LadderReentry::new(LadderReentryConfig {
        notional_per_order: Decimal::from(100),
        levels_per_side: 2,
        inner_bps: 5,
        step_bps: 1,
        reentry_bps: 5,
        continuation_bps: 11,
    })
}

/// The reduce-only orders in `log`, each as side, size and price.
fn exits(log: &[Call]) -> Vec<(Side, Decimal, Decimal)> {
    log.iter()
        .filter_map(|call| match call {
            Call::Quote(q) if q.reduce_only => Some((q.side, q.size.0, q.price.0)),
            _ => None,
        })
        .collect()
}

/// `exit_bps` of [`micro_mean_reversion`] past an entry at 100.
fn mean_reversion_exit() -> (Side, Decimal, Decimal) {
    (Side::Ask, Decimal::from(2), Decimal::new(10006, 2))
}

/// Three bids, more than the sweep allows, and any `asks`.
fn orphans(asks: usize) -> Vec<OpenOrder> {
    let order = |side, price: i64| OpenOrder {
        id: QuoteId::new(),
        symbol: make_symbol(),
        side,
        price: Price(Decimal::from(price)),
        size: Size(Decimal::ONE),
    };
    [90, 91, 92]
        .map(|price| order(Side::Bid, price))
        .into_iter()
        .chain((0..asks).map(|_| order(Side::Ask, 110)))
        .collect()
}

/// A post-only order for two.
fn quote(side: Side, price: i64, reduce_only: bool) -> QuoteIntent {
    QuoteIntent {
        symbol: make_symbol(),
        side,
        price: Price(Decimal::from(price)),
        size: Size(Decimal::from(2)),
        tif: TimeInForce::PostOnly,
        kind: QuoteKind::Point,
        reduce_only,
    }
}

/// Bids on a book, unless it was asked about a position before.
#[derive(Default)]
struct Adopter {
    asked: Arc<AtomicBool>,
}

impl Strategy for Adopter {
    type Config = ();

    fn new((): ()) -> Self {
        Self::default()
    }

    fn name(&self) -> &str {
        "adopter"
    }

    fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<Action> {
        Vec::new()
    }

    fn on_event(&mut self, _ctx: &StrategyContext<'_>, event: &MarketEvent) -> Vec<Action> {
        if self.asked.load(Ordering::SeqCst) || !matches!(event, MarketEvent::BookUpdate { .. }) {
            return Vec::new();
        }
        vec![Action::Quote(quote(Side::Bid, 99, false))]
    }

    fn resting_exit(&mut self, _ctx: &StrategyContext<'_>) -> Option<QuoteIntent> {
        self.asked.store(true, Ordering::SeqCst);
        Some(quote(Side::Ask, 101, true))
    }
}

#[tokio::test(start_paused = true)]
async fn the_strategy_takes_the_position_in_before_it_reacts() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    let tune = |config: &mut crate::RunnerConfig| config.seed_position = Some(long_two(100));
    let log = run_live_for(venue, Adopter::default(), tune, 5).await;
    assert!(
        matches!(log.as_slice(), [Call::Quote(exit)] if exit.reduce_only),
        "{log:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_paper_run_never_asks_for_an_exit() {
    let adopter = Adopter::default();
    let asked = adopter.asked.clone();
    let temp = TempDir::new().unwrap();
    let mut config = test_config(temp.path().into());
    config.seed_position = Some(long_two(100));
    let (tx, rx) = watch::channel(false);
    // No external fills: a paper run.
    let run = run_with_resume(
        quiet_venue(vec![book_event(1_000)]),
        adopter,
        fill_sim(),
        make_symbol(),
        rx,
        config,
        None,
        None,
        None,
        None,
        None,
    );
    let stop = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        tx.send(true).unwrap();
    };
    tokio::join!(run, stop);
    assert!(!asked.load(Ordering::SeqCst));
}

/// The venue said flat, so no cancelled order was an exit: a position that
/// shows up later is not the runner's to price.
#[tokio::test(start_paused = true)]
async fn no_exit_is_asked_for_once_the_venue_says_flat() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    let position = venue.position.clone();
    let later = async {
        // Past the first reconciliation and short of the second.
        tokio::time::sleep(Duration::from_secs(40)).await;
        *position.lock().unwrap() = Decimal::from(2);
    };
    let (log, ()) = tokio::join!(
        run_live_for(venue, micro_mean_reversion(), |_| {}, 65),
        later
    );
    assert!(exits(&log).is_empty(), "{log:?}");
}

#[tokio::test(start_paused = true)]
async fn a_seeded_ladder_survives_the_sweep_with_the_sweep_off() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    let resting = venue.resting.clone();
    let seeded = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        resting.lock().unwrap().extend(orphans(2));
    };
    // As `apps/tikr` sets it for a ladder.
    let tune = |config: &mut crate::RunnerConfig| config.max_expected_open_orders = 0;
    let (log, ()) = tokio::join!(run_live_for(venue, ladder(), tune, 35), seeded);
    let quotes = log.iter().filter(|c| matches!(c, Call::Quote(_))).count();
    assert_eq!((quotes, log.len()), (4, 4), "the seeds alone: {log:?}");
}

#[tokio::test(start_paused = true)]
async fn a_start_with_a_position_has_the_strategy_price_its_exit() {
    let venue = quiet_venue(vec![book_event(1_000), book_event(2_000)]);
    let tune = |config: &mut crate::RunnerConfig| config.seed_position = Some(long_two(100));
    let log = run_live_for(venue, micro_mean_reversion(), tune, 5).await;
    assert_eq!(exits(&log), [mean_reversion_exit()], "{log:?}");
}

/// The startup read of the position failed, so the tracker starts flat.
#[tokio::test(start_paused = true)]
async fn a_position_the_reconciliation_finds_has_its_exit_priced() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    *venue.position.lock().unwrap() = Decimal::from(2);
    let log = run_live_for(venue, micro_mean_reversion(), |_| {}, 35).await;
    assert_eq!(exits(&log), [mean_reversion_exit()], "{log:?}");
}

#[tokio::test(start_paused = true)]
async fn a_forced_sweep_has_the_exit_priced_again() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    *venue.position.lock().unwrap() = Decimal::from(2);
    let (resting, log) = (venue.resting.clone(), venue.log.clone());
    let sweep = async {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        let before = log.lock().unwrap().len();
        resting.lock().unwrap().extend(orphans(0));
        before
    };
    let tune = |config: &mut crate::RunnerConfig| config.seed_position = Some(long_two(100));
    let (log, before) = tokio::join!(run_live_for(venue, ladder(), tune, 35), sweep);
    let after = &log[before..];
    assert!(
        matches!(after.first(), Some(Call::CancelAll)),
        "the sweep: {after:?}"
    );
    assert_eq!(
        exits(after),
        [(Side::Ask, Decimal::from(2), Decimal::new(10005, 2))],
        "{after:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_sweep_has_the_exit_wait_for_the_cancel() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    *venue.position.lock().unwrap() = Decimal::from(2);
    let (resting, errors) = (venue.resting.clone(), venue.errors.clone());
    let sweep = async {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        // An ask among them: the exit cannot go out while it rests.
        resting.lock().unwrap().extend(orphans(1));
        errors
            .lock()
            .unwrap()
            .entry(Op::CancelAll)
            .or_default()
            .push_back(network());
    };
    let tune = |config: &mut crate::RunnerConfig| config.seed_position = Some(long_two(100));
    let (log, ()) = tokio::join!(run_live_for(venue, micro_mean_reversion(), tune, 45), sweep);
    assert!(
        matches!(
            log.as_slice(),
            [
                Call::Quote(_),
                Call::CancelAll,
                Call::CancelAll,
                Call::Quote(again)
            ] if again.reduce_only
        ),
        "{log:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_sweep_leaves_none_of_the_cancelled_orders_in_the_mirror() {
    let venue = quiet_venue(vec![book_event(1_000)]);
    let resting = venue.resting.clone();
    let orphaned = async {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        resting.lock().unwrap().extend(orphans(0));
    };
    let live = Arc::new(RwLock::new(None::<crate::LiveSnapshot>));
    let tap = live.clone();
    let tune = |config: &mut crate::RunnerConfig| config.live_tap = Some(tap);
    let (log, ()) = tokio::join!(run_live_for(venue, Bidder(false), tune, 35), orphaned);
    assert!(matches!(log.as_slice(), [Call::CancelAll]), "{log:?}");
    let open = live.read().unwrap().as_ref().map(|s| s.open_quotes);
    assert_eq!(open, Some(0));
}

/// Ask `strategy` for the exit of a long of one, with `bids` and `asks` in the
/// book.
fn ask_of(
    bench: &mut Bench,
    strategy: &mut impl Strategy,
    min_qty: Decimal,
    bids: &[i64],
    asks: &[i64],
) {
    let symbol = make_symbol();
    let level = |price: &i64| Level {
        price: Price(Decimal::from(*price)),
        size: Size(Decimal::ONE),
    };
    let book = Snapshot {
        symbol: symbol.clone(),
        bids: bids.iter().map(level).collect(),
        asks: asks.iter().map(level).collect(),
        ts: Timestamp(0),
    };
    let position = Position {
        symbol: symbol.clone(),
        size: SignedSize(Decimal::ONE),
        avg_entry: Price(Decimal::from(100)),
        realized_pnl: Notional(Decimal::ZERO),
    };
    let ctx = StrategyContext {
        symbol: &symbol,
        now: Timestamp(0),
        position: &position,
        recent_fills: &[],
        latest_book: &book,
        open_quotes: &[],
        recent_liqs: &[],
    };
    bench.live.ask_for_exit(strategy, &ctx, min_qty);
}

/// [`ask_of`] a mean reversion, with a two-sided book.
fn ask(bench: &mut Bench) {
    let mut strategy = micro_mean_reversion();
    ask_of(bench, &mut strategy, Decimal::ZERO, &[100], &[101]);
}

/// Names these exits, one an ask.
struct Answers(Vec<QuoteIntent>);

impl Strategy for Answers {
    type Config = ();

    fn new((): ()) -> Self {
        Self(Vec::new())
    }

    fn name(&self) -> &str {
        "answers"
    }

    fn on_position_changed(&mut self, _: &StrategyContext<'_>) -> Vec<Action> {
        Vec::new()
    }

    fn on_event(&mut self, _ctx: &StrategyContext<'_>, _event: &MarketEvent) -> Vec<Action> {
        Vec::new()
    }

    fn resting_exit(&mut self, _ctx: &StrategyContext<'_>) -> Option<QuoteIntent> {
        self.0.pop()
    }
}

/// A bench whose orders were cancelled.
fn cancelled_bench() -> Bench {
    let mut bench = Bench::long();
    bench.live.orders_cancelled();
    bench
}

const PRICED: &str = "exit Ask 1@100.0600 PostOnly";

#[tokio::test(start_paused = true)]
async fn a_priced_exit_does_not_join_a_resting_order() {
    let mut bench = cancelled_bench();
    bench.rest_exit();
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert!(bench.sent().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_priced_exit_does_not_replace_a_held_one_of_the_strategy() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, network());
    let own = bench.exit(105);
    bench.run(vec![own]).await;
    bench.sent();
    bench.live.orders_cancelled();
    ask(&mut bench);
    assert_eq!(bench.after(2).await, ["exit Ask 1@105 PostOnly"]);
}

#[tokio::test(start_paused = true)]
async fn no_exit_is_priced_while_a_close_is_held() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, network());
    let stop = bench.stop();
    bench.run(vec![stop]).await;
    bench.sent();
    bench.live.orders_cancelled();
    ask(&mut bench);
    assert!(bench.live.exits.maker.live(Decimal::ONE).is_none());
    // Still due, once the close is gone.
    bench.live.exits.close.clear();
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert_eq!(bench.sent(), [PRICED]);
}

#[tokio::test(start_paused = true)]
async fn an_exit_is_asked_for_after_a_cancel_and_not_before_one_or_once_flat() {
    let mut bench = Bench::long();
    ask(&mut bench);
    bench.live.orders_cancelled();
    bench.live.venue_flat();
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert!(bench.sent().is_empty());
    bench.live.orders_cancelled();
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert_eq!(bench.sent(), [PRICED]);
    // Answered: not asked again.
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert!(bench.sent().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_is_not_held_leaves_the_exit_due() {
    let mut bench = cancelled_bench();
    let close = QuoteIntent {
        tif: TimeInForce::IOC,
        ..quote(Side::Ask, 100, true)
    };
    let mut strategy = Answers(vec![quote(Side::Ask, 101, true), close]);
    ask_of(&mut bench, &mut strategy, Decimal::ZERO, &[100], &[101]);
    bench.run(Vec::new()).await;
    assert!(bench.sent().is_empty());
    ask_of(&mut bench, &mut strategy, Decimal::ZERO, &[100], &[101]);
    bench.run(Vec::new()).await;
    assert_eq!(bench.sent(), ["exit Ask 1@101 PostOnly"]);
}

#[test]
fn dust_is_not_asked_about() {
    let mut bench = cancelled_bench();
    let mut strategy = Answers(vec![quote(Side::Ask, 101, true)]);
    // The position of one is under the smallest order.
    ask_of(&mut bench, &mut strategy, Decimal::from(2), &[100], &[101]);
    assert_eq!(strategy.0.len(), 1);
    ask_of(&mut bench, &mut strategy, Decimal::ONE, &[100], &[101]);
    assert!(strategy.0.is_empty());
}

#[test]
fn nothing_is_asked_without_both_sides_of_the_book() {
    let mut bench = cancelled_bench();
    let mut strategy = Answers(vec![quote(Side::Ask, 101, true)]);
    ask_of(&mut bench, &mut strategy, Decimal::ZERO, &[], &[101]);
    ask_of(&mut bench, &mut strategy, Decimal::ZERO, &[100], &[]);
    assert_eq!(strategy.0.len(), 1);
    ask_of(&mut bench, &mut strategy, Decimal::ZERO, &[100], &[101]);
    assert!(strategy.0.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_close_that_had_to_cancel_orders_has_the_exit_asked_for() {
    let mut bench = Bench::long();
    let symbol = make_symbol();
    let none = Cancelled::Orders(Vec::new());
    bench.live.forget_cancelled(none, &mut bench.sim, &symbol);
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert!(bench.sent().is_empty());
    bench
        .live
        .forget_cancelled(Cancelled::Everything, &mut bench.sim, &symbol);
    ask(&mut bench);
    bench.run(Vec::new()).await;
    assert_eq!(bench.sent(), [PRICED]);
}

#[test]
fn a_close_is_not_taken_for_the_exit() {
    let mut live = LiveDispatch::new();
    let stop = QuoteIntent {
        tif: TimeInForce::IOC,
        ..quote(Side::Ask, 100, true)
    };
    assert!(!live.hold_strategy_exit(stop, Decimal::ONE, Decimal::ZERO));
    assert!(live.exits.maker.live(Decimal::ONE).is_none());
}
