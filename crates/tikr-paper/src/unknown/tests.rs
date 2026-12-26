use super::*;
use crate::dispatch::tests::{
    Bench,
    network,
};
use crate::dispatch::{
    RETRY_FIRST,
    RETRY_MAX,
};
use crate::runner::tests::{
    Call,
    Op,
};
use tikr_core::{
    Decimal,
    Size,
    TimeInForce,
};
use tikr_strategy::Action;
use tikr_venue::QuoteId;

/// A placement the venue did not answer for.
pub(crate) fn unanswered() -> VenueError {
    VenueError::Unknown {
        reason: "timed out".into(),
        client_id: Some(ClientId(QuoteId::new())),
    }
}

const ENTRY: &str = "entry Bid 1@99 PostOnly";
const EXIT: &str = "exit Ask 1@101 PostOnly";

fn answer(bench: &Bench, state: OrderState) {
    *bench.venue.status.lock().unwrap() = state;
}

/// An entry that got no answer.
async fn lost_entry() -> Bench {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
    bench
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_order_is_looked_up_by_its_client_id_and_adopted() {
    let mut bench = Bench::long();
    let client_id = ClientId(QuoteId::new());
    bench.venue.fail(
        Op::Quote,
        VenueError::Unknown {
            reason: "timed out".into(),
            client_id: Some(client_id),
        },
    );
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
    bench.run(vec![bench.entry()]).await;
    assert!(bench.sent().is_empty(), "nothing is sent in its place");

    let id = QuoteId::new();
    answer(&bench, OrderState::Resting(id));
    tokio::time::advance(Duration::from_secs(1)).await;
    bench.run(Vec::new()).await;
    let log = bench.venue.log.lock().unwrap().clone();
    assert!(
        matches!(log.as_slice(), [Call::Lookup(asked)] if *asked == client_id),
        "{log:?}"
    );
    assert!(bench.sim.is_tracked(id));
    bench.sent();
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
}

#[tokio::test(start_paused = true)]
async fn an_absent_order_is_believed_only_after_the_landing_window() {
    let mut bench = lost_entry().await;
    for seconds in [1, 2] {
        assert_eq!(bench.after(seconds).await, ["lookup"]);
        bench.run(vec![bench.entry()]).await;
        assert!(bench.sent().is_empty(), "it may still arrive");
    }
    assert_eq!(bench.after(4).await, ["lookup"]);
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
    assert!(!bench.live.unknown.take_reread());
}

#[tokio::test(start_paused = true)]
async fn a_filled_order_holds_exposure_until_the_position_is_read() {
    let mut bench = lost_entry().await;
    answer(&bench, OrderState::Filled(QuoteId::new()));
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert!(bench.live.unknown.take_reread());
    assert!(!bench.live.unknown.take_reread(), "asked for once");
    bench.run(vec![bench.entry()]).await;
    assert!(bench.sent().is_empty(), "the position may be stale");
    bench.live.unknown.reread_done();
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
}

/// An answer that is an error: the venue refuses the lookup itself.
fn refusal() -> VenueError {
    VenueError::Rejected {
        reason: "bad request".into(),
    }
}

#[tokio::test(start_paused = true)]
async fn lookups_answered_with_errors_end_in_a_cancel_all() {
    let mut bench = lost_entry().await;
    for _ in 0..LOOKUP_TRIES {
        bench.venue.fail(Op::Status, refusal());
    }
    let mut lookups = 0;
    let mut cancelled_at = None;
    for second in 1..=90 {
        for call in bench.after(1).await {
            match call.as_str() {
                "lookup" => lookups += 1,
                other => {
                    assert_eq!(other, "cancel_all");
                    cancelled_at = Some(second);
                }
            }
        }
    }
    assert_eq!(lookups, LOOKUP_TRIES);
    // A passing error has about a minute to pass.
    assert_eq!(cancelled_at, Some(62));
    assert!(!bench.live.owes_cancel());
    bench.live.unknown.reread_done();
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
}

/// The entry's cancel-all takes an exit that was accepted, and is in no slot
/// and not emitted again.
#[tokio::test(start_paused = true)]
async fn giving_up_keeps_the_exit_its_cancel_all_removes() {
    let mut bench = Bench::long();
    bench.rest_exit();
    bench.venue.fail(Op::Quote, unanswered());
    for _ in 0..LOOKUP_TRIES {
        bench.venue.fail(Op::Status, refusal());
    }
    bench.run(vec![bench.entry()]).await;
    bench.sent();
    for _ in 0..90 {
        bench.after(1).await;
    }
    assert!(bench.venue.resting.lock().unwrap().is_empty());
    bench.live.unknown.reread_done();
    assert_eq!(bench.after(1).await, [EXIT]);
}

/// An order without the flag on the exit's side, for half the position.
fn half_entry(bench: &Bench) -> QuoteIntent {
    QuoteIntent {
        size: Size(Decimal::new(5, 1)),
        ..bench.intent(Side::Ask, 102, TimeInForce::PostOnly, false)
    }
}

/// Answer every lookup with an error until the runner gives up, and return what
/// it then sends.
async fn after_giving_up(bench: &mut Bench) -> Vec<String> {
    for _ in 0..LOOKUP_TRIES {
        bench.venue.fail(Op::Status, refusal());
    }
    for _ in 0..90 {
        bench.after(1).await;
    }
    assert!(bench.venue.resting.lock().unwrap().is_empty());
    bench.live.unknown.reread_done();
    bench.after(1).await
}

#[tokio::test(start_paused = true)]
async fn giving_up_takes_the_flagged_exit_over_a_held_entry() {
    let mut bench = Bench::long();
    bench.rest_exit();
    bench.update_mirror();
    bench.venue.fail(Op::Quote, unanswered());
    let entry = half_entry(&bench);
    bench.run(vec![Action::Quote(entry)]).await;
    assert_eq!(after_giving_up(&mut bench).await, [EXIT]);
}

#[tokio::test(start_paused = true)]
async fn giving_up_takes_the_flagged_exit_over_an_entry_ahead_of_it() {
    let mut bench = Bench::long();
    let entry = half_entry(&bench);
    bench.rest(entry);
    bench.rest_exit();
    bench.update_mirror();
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.entry()]).await;
    assert_eq!(after_giving_up(&mut bench).await, [EXIT]);
}

/// Seconds without an answer: a blip, a short outage and a long one.
const OUTAGES: [u64; 3] = [10, 120, 3600];

/// More lookups than the longest outage makes.
const UNHEARD: usize = 200;

fn unheard(bench: &Bench) {
    for _ in 0..UNHEARD {
        bench.venue.fail(Op::Status, network());
    }
}

fn heard_again(bench: &Bench) {
    bench.venue.errors.lock().unwrap().clear();
}

/// What the runner sends over `seconds`.
async fn over(bench: &mut Bench, seconds: u64) -> Vec<String> {
    let mut sent = Vec::new();
    for _ in 0..seconds {
        sent.extend(bench.after(1).await);
    }
    sent
}

#[tokio::test(start_paused = true)]
async fn an_exit_lost_in_an_outage_is_on_the_book_once_the_venue_answers() {
    // Long enough for the longest wait, and the send that follows.
    let settled = RETRY_MAX.as_secs() + 2;
    for outage in OUTAGES {
        for arrived in [true, false] {
            let mut bench = Bench::long();
            bench.venue.fail(Op::Quote, unanswered());
            bench.run(vec![bench.exit(101)]).await;
            assert_eq!(bench.sent(), [EXIT]);
            unheard(&bench);
            let during = over(&mut bench, outage).await;
            assert!(during.iter().all(|call| call == "lookup"), "{during:?}");
            bench.run(vec![bench.exit(101)]).await;
            assert!(bench.sent().is_empty(), "never a second one");
            heard_again(&bench);
            if arrived {
                let id = QuoteId::new();
                answer(&bench, OrderState::Resting(id));
                assert_eq!(over(&mut bench, settled).await, ["lookup"]);
                assert!(bench.sim.is_tracked(id), "{outage}");
            } else {
                assert_eq!(over(&mut bench, settled).await, ["lookup", EXIT]);
            }
            assert!(over(&mut bench, settled).await.is_empty(), "{outage}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_outage_never_cancels_a_resting_exit() {
    for outage in OUTAGES {
        let mut bench = Bench::long();
        bench.rest_exit();
        bench.venue.fail(Op::Quote, unanswered());
        bench.run(vec![bench.entry()]).await;
        bench.sent();
        unheard(&bench);
        let during = over(&mut bench, outage).await;
        assert!(during.iter().all(|call| call == "lookup"), "{during:?}");
        heard_again(&bench);
        assert_eq!(over(&mut bench, RETRY_MAX.as_secs() + 2).await, ["lookup"]);
        assert_eq!(bench.venue.resting.lock().unwrap().len(), 1, "{outage}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_venue_that_is_down_is_asked_once_however_many_orders_wait() {
    let mut bench = Bench::long();
    for _ in 0..5 {
        bench.venue.fail(Op::Quote, unanswered());
    }
    bench.run((0..5).map(|_| bench.entry()).collect()).await;
    assert_eq!(bench.sent(), [ENTRY; 5]);
    for _ in 0..3 {
        bench.venue.fail(Op::Status, network());
    }
    assert_eq!(bench.after(1).await, ["lookup"]);
    for _ in 0..5 {
        bench.run(Vec::new()).await;
    }
    assert!(bench.sent().is_empty(), "nor on the next events");
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert!(bench.after(1).await.is_empty(), "the wait doubles");
    assert_eq!(bench.after(1).await, ["lookup"]);
    // One answer, and all of them are asked for.
    assert_eq!(bench.after(4).await, ["lookup"; 5]);
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_take_profit_does_not_hold_the_strategy_exit() {
    let mut bench = Bench::long();
    let half = bench.intent(Side::Ask, 101, TimeInForce::PostOnly, true);
    assert!(
        bench
            .live
            .unknown
            .track_if_unknown(&unanswered(), &half, Origin::TakeProfit)
    );
    bench.run(vec![bench.exit(102)]).await;
    assert_eq!(bench.sent(), ["exit Ask 1@102 PostOnly"]);
    answer(&bench, OrderState::Resting(QuoteId::new()));
    assert_eq!(bench.after(1).await, ["lookup"]);
}

/// A strategy may repeat what finds an order gone, event after event.
#[tokio::test(start_paused = true)]
async fn a_pending_position_read_is_not_asked_for_again() {
    let mut bench = Bench::long();
    bench.live.unknown.ask_reread();
    assert!(bench.live.unknown.take_reread());
    bench.live.unknown.ask_reread();
    assert!(!bench.live.unknown.take_reread(), "one is on its way");
    bench.live.unknown.reread_failed();
    bench.live.unknown.ask_reread();
    assert!(!bench.live.unknown.take_reread(), "the wait stands");
    tokio::time::advance(RETRY_FIRST).await;
    assert!(bench.live.unknown.take_reread());
}

#[tokio::test(start_paused = true)]
async fn a_position_read_that_failed_is_asked_for_again() {
    let mut bench = lost_entry().await;
    answer(&bench, OrderState::Filled(QuoteId::new()));
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert!(bench.live.unknown.take_reread());
    // However long the read takes, no other is asked for.
    tokio::time::advance(RETRY_MAX).await;
    assert!(!bench.live.unknown.take_reread());
    bench.live.unknown.reread_failed();
    assert!(!bench.live.unknown.take_reread());
    tokio::time::advance(RETRY_FIRST).await;
    assert!(bench.live.unknown.take_reread());
    bench.live.unknown.reread_failed();
    tokio::time::advance(RETRY_FIRST).await;
    assert!(!bench.live.unknown.take_reread(), "the wait doubles");
    tokio::time::advance(RETRY_FIRST).await;
    assert!(bench.live.unknown.take_reread());
    bench.live.unknown.reread_done();
    tokio::time::advance(RETRY_MAX).await;
    assert!(!bench.live.unknown.take_reread());
}

#[tokio::test(start_paused = true)]
async fn one_confirmed_cancel_all_settles_every_order_that_can_no_longer_land() {
    let mut bench = Bench::long();
    for _ in 0..5 {
        bench.venue.fail(Op::Quote, unanswered());
    }
    bench.run((0..5).map(|_| bench.entry()).collect()).await;
    assert_eq!(bench.sent(), [ENTRY; 5]);
    let half = bench.intent(Side::Ask, 101, TimeInForce::PostOnly, true);
    assert!(
        bench
            .live
            .unknown
            .track_if_unknown(&unanswered(), &half, Origin::TakeProfit)
    );
    for _ in 0..UNHEARD {
        bench.venue.fail(Op::Status, refusal());
    }
    // Time for one order to be given up on, not for two.
    let sent = over(&mut bench, 70).await;
    let cancels = sent.iter().filter(|call| *call == "cancel_all").count();
    assert_eq!(cancels, 1, "{sent:?}");
    let settled = bench.live.unknown.take_settled(Origin::TakeProfit);
    assert!(
        matches!(settled.as_slice(), [(OrderState::Closed(_), _)]),
        "{settled:?}"
    );
    bench.live.unknown.reread_done();
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
}

#[tokio::test(start_paused = true)]
async fn an_order_with_no_client_id_is_cancelled_with_everything_else() {
    let mut bench = Bench::long();
    bench.venue.fail(
        Op::Quote,
        VenueError::Unknown {
            reason: "timed out".into(),
            client_id: None,
        },
    );
    bench.run(vec![bench.entry()]).await;
    assert_eq!(bench.sent(), [ENTRY]);
    for _ in 0..6 {
        assert!(bench.after(1).await.is_empty(), "it may still arrive");
    }
    let mut sent = Vec::new();
    for _ in 0..3 {
        sent.extend(bench.after(1).await);
    }
    assert_eq!(sent, ["cancel_all"]);
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_exit_is_not_joined_by_another() {
    let mut bench = Bench::long();
    // Of two exits, one is taken and one gets no answer.
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.exit(101), bench.exit(102)]).await;
    assert_eq!(bench.sent(), [EXIT, "exit Ask 1@102 PostOnly"]);
    bench.run(vec![bench.exit(103)]).await;
    assert!(bench.sent().is_empty());
    answer(&bench, OrderState::Resting(QuoteId::new()));
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert!(bench.after(60).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_absent_exit_is_sent_again() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.exit(101)]).await;
    assert_eq!(bench.sent(), [EXIT]);
    assert_eq!(bench.after(7).await, ["lookup"]);
    assert_eq!(bench.after(1).await, [EXIT]);
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_close_is_sent_again_without_a_lookup() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::Quote, unanswered());
    bench.run(vec![bench.stop()]).await;
    assert_eq!(bench.sent(), ["exit Ask 1@100 IOC"]);
    assert_eq!(bench.after(1).await, ["exit Ask 1@100 IOC"]);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_all_also_removes_an_order_that_turns_up_after_it() {
    let mut bench = lost_entry().await;
    bench.run(vec![Action::CancelAll]).await;
    assert_eq!(bench.sent(), ["cancel_all"]);
    let id = QuoteId::new();
    answer(&bench, OrderState::Resting(id));
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert!(!bench.sim.is_tracked(id));
    assert_eq!(bench.after(1).await, ["cancel"]);
}

#[tokio::test(start_paused = true)]
async fn an_exit_found_resting_under_an_owed_cancel_all_is_sent_after_it() {
    let mut bench = Bench::long();
    bench.venue.fail(Op::CancelAll, network());
    bench.venue.fail(Op::CancelAll, network());
    bench.run(vec![Action::CancelAll, bench.exit(101)]).await;
    assert_eq!(bench.sent(), ["cancel_all"]);
    bench.venue.fail(Op::Quote, unanswered());
    assert_eq!(bench.after(1).await, ["cancel_all", EXIT]);
    answer(&bench, OrderState::Resting(QuoteId::new()));
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert_eq!(bench.after(1).await, ["cancel_all", EXIT]);
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_replace_cancels_the_order() {
    let mut bench = Bench::long();
    let old = bench.rest_exit();
    bench.venue.fail(
        Op::Requote,
        VenueError::Unknown {
            reason: "timed out".into(),
            client_id: None,
        },
    );
    let intent = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, true);
    bench.run(vec![Action::Requote { id: old, intent }]).await;
    assert_eq!(bench.sent(), ["requote"]);
    bench.run(vec![bench.entry()]).await;
    assert!(bench.sent().is_empty(), "its size is not known");
    assert_eq!(bench.after(1).await, ["cancel"]);
    assert!(bench.live.unknown.take_reread(), "it may have filled");
    bench.live.unknown.reread_done();
    bench.run(Vec::new()).await;
    assert_eq!(
        bench.sent(),
        ["exit Ask 1@102 PostOnly"],
        "the exit goes back on the book"
    );
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_fresh_placement_of_a_replace_is_looked_up() {
    let mut bench = Bench::long();
    let old = bench.rest_exit();
    // The venue found the old order gone and placed a new one.
    bench.venue.resting.lock().unwrap().clear();
    bench.venue.fail(Op::Requote, unanswered());
    let intent = bench.intent(Side::Ask, 102, TimeInForce::PostOnly, true);
    bench.run(vec![Action::Requote { id: old, intent }]).await;
    assert_eq!(bench.sent(), ["requote"]);
    assert!(!bench.sim.is_tracked(old));
    answer(&bench, OrderState::Resting(QuoteId::new()));
    assert_eq!(bench.after(1).await, ["lookup"]);
    assert!(bench.after(60).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_order_does_not_count_against_its_side() {
    let bench = lost_entry().await;
    assert!(bench.live.side_fails.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_holds_the_lookups() {
    let mut bench = lost_entry().await;
    bench.venue.fail(
        Op::Status,
        VenueError::RateLimited {
            retry_after_ms: 20_000,
        },
    );
    assert_eq!(bench.after(1).await, ["lookup"]);
    for _ in 0..19 {
        assert!(bench.after(1).await.is_empty());
    }
    assert_eq!(bench.after(1).await, ["lookup"]);
}
