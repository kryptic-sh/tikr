use std::sync::atomic::{
    AtomicUsize,
    Ordering,
};
use std::sync::{
    Arc,
    Mutex,
};
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::{
    self,
    BoxStream,
};
use rust_decimal::Decimal;
use tikr_backtest::fill_sim::{
    FillSim,
    FillSimConfig,
    VenueFees,
};
use tikr_core::{
    Asset,
    Level,
    MarketEvent,
    MarketKind,
    Notional,
    Position,
    Price,
    Side,
    SignedSize,
    Size,
    Snapshot,
    Symbol,
    Timestamp,
    VenueId,
};
use tikr_paper::{
    BotHandle,
    OwnOrders,
    PositionCap,
};
use tikr_strategy::{
    Action,
    Strategy,
    StrategyContext,
};
use tikr_venue::{
    QuoteId,
    QuoteIntent,
    Venue,
    VenueError,
};
use tokio::sync::{
    mpsc,
    watch,
};

use super::{
    SpawnedBot,
    flatten_with_limit_fallback,
    ready_bot,
    ready_symbol,
    stop_and_cancel,
    supervise,
};
use crate::state::SharedBotState;

/// Answers no placement, and is flat by the time it is asked, unless told
/// otherwise.
#[derive(Default)]
struct Silent {
    calls: Mutex<Vec<&'static str>>,
    /// The long position it holds.
    held: Decimal,
    /// Whether it refuses every order that would close that.
    refuses_closes: bool,
    /// Whether the position cannot be read.
    unreadable: bool,
    /// Whether it is long from the second read of its position on.
    opens: bool,
    /// Whether the second read of its position hits a rate limit.
    limited: bool,
}

fn refused() -> VenueError {
    VenueError::Rejected {
        reason: "refused".into(),
    }
}

impl Silent {
    fn called(&self, what: &'static str) {
        self.calls.lock().unwrap().push(what);
    }

    /// How often its position was read.
    fn reads(&self) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.iter().filter(|call| **call == "position").count()
    }
}

#[async_trait]
impl Venue for Silent {
    fn id(&self) -> &str {
        "silent"
    }

    async fn snapshot(&self, symbol: &Symbol) -> Result<Snapshot, VenueError> {
        let level = |price: i64| Level {
            price: Price(Decimal::from(price)),
            size: Size(Decimal::ONE),
        };
        Ok(Snapshot {
            symbol: symbol.clone(),
            bids: vec![level(100)],
            asks: vec![level(102)],
            ts: Timestamp(0),
        })
    }

    async fn subscribe(&self, _: &Symbol) -> Result<BoxStream<'_, MarketEvent>, VenueError> {
        unimplemented!()
    }

    async fn quote(&self, _: QuoteIntent) -> Result<QuoteId, VenueError> {
        self.called("quote");
        if self.refuses_closes {
            return Err(refused());
        }
        Err(VenueError::Unknown {
            reason: "timed out".into(),
            client_id: None,
        })
    }

    async fn requote(&self, _: QuoteId, _: QuoteIntent, _: Option<Size>) -> Result<(), VenueError> {
        unimplemented!()
    }

    async fn cancel(&self, _: QuoteId) -> Result<(), VenueError> {
        unimplemented!()
    }

    async fn cancel_all(&self, _: &Symbol) -> Result<(), VenueError> {
        self.called("cancel_all");
        Ok(())
    }

    async fn market_close(&self, _: &Symbol, _: Side, _: Size) -> Result<QuoteId, VenueError> {
        self.called("market_close");
        if self.refuses_closes {
            return Err(refused());
        }
        Ok(QuoteId::new())
    }

    async fn position(&self, symbol: &Symbol) -> Result<Position, VenueError> {
        self.called("position");
        if self.unreadable {
            return Err(refused());
        }
        let reads = self.reads();
        if self.limited && reads == 2 {
            return Err(VenueError::RateLimited {
                retry_after_ms: 60_000,
            });
        }
        let opened = self.opens && reads > 1;
        Ok(Position {
            symbol: symbol.clone(),
            size: SignedSize(if opened { Decimal::ONE } else { self.held }),
            avg_entry: Price(Decimal::from(101)),
            realized_pnl: Notional(Decimal::ZERO),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_limit_close_gets_its_time_before_any_market_close() {
    let venue = Silent::default();
    let symbol = Symbol {
        base: Asset::new("BTC"),
        quote: Asset::new("USDT"),
        venue: VenueId::new("silent"),
        kind: MarketKind::Perp,
    };
    assert!(flatten_with_limit_fallback(&venue, &symbol, Side::Ask, Size(Decimal::ONE)).await);
    assert_eq!(*venue.calls.lock().unwrap(), ["quote", "position"]);
}

/// Takes the first order, and never answers for another, so that the bot which
/// sends one does not stop. A clone shares what it was asked.
#[derive(Clone)]
struct Stuck {
    first: QuoteId,
    quotes: Arc<AtomicUsize>,
    cancelled: Arc<Mutex<Vec<QuoteId>>>,
    /// How many of the next cancels hit a rate limit that outlasts a stop.
    limited: Arc<AtomicUsize>,
}

#[async_trait]
impl Venue for Stuck {
    fn id(&self) -> &str {
        "stuck"
    }

    async fn snapshot(&self, _: &Symbol) -> Result<Snapshot, VenueError> {
        unimplemented!()
    }

    async fn subscribe(&self, symbol: &Symbol) -> Result<BoxStream<'_, MarketEvent>, VenueError> {
        let level = |price: i64| Level {
            price: Price(Decimal::from(price)),
            size: Size(Decimal::ONE),
        };
        let book = MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol.clone(),
                bids: vec![level(100)],
                asks: vec![level(102)],
                ts: Timestamp(0),
            },
        };
        let events = stream::iter([book.clone(), book]);
        Ok(Box::pin(events.chain(stream::pending())))
    }

    async fn quote(&self, _: QuoteIntent) -> Result<QuoteId, VenueError> {
        if self.quotes.fetch_add(1, Ordering::Relaxed) == 0 {
            return Ok(self.first);
        }
        std::future::pending().await
    }

    async fn requote(&self, _: QuoteId, _: QuoteIntent, _: Option<Size>) -> Result<(), VenueError> {
        unimplemented!()
    }

    async fn cancel(&self, id: QuoteId) -> Result<(), VenueError> {
        let order = Ordering::Relaxed;
        let limited = |left: usize| left.checked_sub(1);
        if self.limited.try_update(order, order, limited).is_ok() {
            return Err(VenueError::RateLimited {
                retry_after_ms: 60_000,
            });
        }
        self.cancelled.lock().unwrap().push(id);
        Ok(())
    }

    async fn cancel_all(&self, _: &Symbol) -> Result<(), VenueError> {
        Ok(())
    }

    async fn position(&self, symbol: &Symbol) -> Result<Position, VenueError> {
        Ok(Position {
            symbol: symbol.clone(),
            size: SignedSize(Decimal::ZERO),
            avg_entry: Price(Decimal::ZERO),
            realized_pnl: Notional(Decimal::ZERO),
        })
    }
}

/// Bids on every book update.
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
            tif: tikr_core::TimeInForce::PostOnly,
            kind: tikr_core::QuoteKind::Point,
            reduce_only: false,
        })]
    }
}

fn btc() -> Symbol {
    Symbol {
        base: Asset::new("BTC"),
        quote: Asset::new("USDT"),
        venue: VenueId::new("stuck"),
        kind: MarketKind::Perp,
    }
}

fn stuck() -> Stuck {
    Stuck {
        first: QuoteId::new(),
        quotes: Arc::default(),
        cancelled: Arc::default(),
        limited: Arc::default(),
    }
}

/// A live runner bidding on `venue`: its first bid rests, and it is stuck
/// placing the second.
fn stuck_bot(venue: &Stuck, own: &OwnOrders, dir: &std::path::Path) -> BotHandle {
    let fill_sim = FillSim::new(FillSimConfig {
        submit_latency_ms: 0,
        cancel_latency_ms: 0,
        fees: VenueFees {
            maker_bps: 0,
            taker_bps: 0,
        },
        max_position_notional_usdt: None,
        leverage: Decimal::ZERO,
        max_position_frac: Decimal::ZERO,
        silent_cancel_rate_per_min: 0.0,
        rng_seed: 0,
        latency_jitter_ms: 0,
        max_open_orders: None,
        queue_cancel_decay_per_sec: 0.0,
        spot: false,
    });
    let mut config = tikr_paper::live_runner_config(dir.to_path_buf());
    config.own_orders = own.clone();
    let (fill_tx, fill_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let venue = venue.clone();
    let join = tokio::spawn(async move {
        // Kept open for as long as the runner listens.
        let _fill_tx = fill_tx;
        tikr_paper::run_with_resume(
            venue,
            Bidding,
            fill_sim,
            btc(),
            shutdown_rx,
            config,
            None,
            None,
            None,
            Some(fill_rx),
            None,
        )
        .await
    });
    BotHandle {
        label: "stuck".to_string(),
        symbol: btc(),
        strategy_label: "bidding",
        state: Arc::default(),
        live: Arc::default(),
        shutdown_tx,
        join,
    }
}

#[tokio::test(start_paused = true)]
async fn an_aborted_bot_has_the_orders_that_add_exposure_cancelled() {
    let venue = stuck();
    let dir = std::env::temp_dir().join(format!("tikr_stop_test_{}", std::process::id()));
    let own = OwnOrders::default();
    let mut bot = stuck_bot(&venue, &own, &dir);
    tokio::time::sleep(Duration::from_secs(1)).await;
    bot.shutdown_tx.send(true).unwrap();
    stop_and_cancel(&mut bot.join, &venue, &btc(), &own).await;

    assert!(bot.join.is_finished());
    assert_eq!(*venue.cancelled.lock().unwrap(), [venue.first]);
    // The one it was placing may be on the book.
    assert_eq!(own.left_open().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_stop_between_two_bots_cancels_what_the_last_one_left() {
    let venue = stuck();
    // The cancel that follows the bot's end gets nowhere.
    venue.limited.store(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("tikr_backoff_test_{}", std::process::id()));
    let bots = Arc::new(Mutex::new(Vec::new()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let spawn = {
        let (venue, bots, dir) = (venue.clone(), bots.clone(), dir.clone());
        move |_: bool| {
            let own = OwnOrders::default();
            let handle = stuck_bot(&venue, &own, &dir);
            bots.lock().unwrap().push(handle.join.abort_handle());
            let bot = SpawnedBot {
                handle,
                us_shutdown_tx: watch::channel(false).0,
                price_decimals: None,
                symbol: btc(),
                own,
                canceller: venue.clone(),
            };
            async move { Ok(bot) }
        }
    };
    let supervisor = tokio::spawn(supervise(
        "BTCUSDT".to_string(),
        SharedBotState::new(),
        shutdown_rx,
        false,
        spawn,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    // The bot dies, and the stop comes before the respawn.
    bots.lock().unwrap()[0].abort();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(venue.cancelled.lock().unwrap().is_empty());
    shutdown_tx.send(true).unwrap();
    supervisor.await.unwrap();

    assert_eq!(*venue.cancelled.lock().unwrap(), [venue.first]);
    assert_eq!(bots.lock().unwrap().len(), 1, "no respawn");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn after_a_failed_close_the_bot_starts_from_the_position_held() {
    let venue = Silent {
        held: Decimal::ONE,
        refuses_closes: true,
        ..Silent::default()
    };

    let ((), position) = ready_symbol(&venue, &btc(), true, None, || async { Ok(()) })
        .await
        .unwrap();

    assert!(venue.calls.lock().unwrap().contains(&"market_close"));
    assert_eq!(position.unwrap().size.0, Decimal::ONE);
}

#[tokio::test]
async fn a_bot_does_not_start_on_an_unread_position() {
    let venue = Silent {
        unreadable: true,
        ..Silent::default()
    };

    let ready = ready_symbol(&venue, &btc(), false, None, || async { Ok(()) }).await;

    assert!(ready.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_respawn_does_not_reset_the_symbol_again() {
    let venue = stuck();
    let dir = std::env::temp_dir().join(format!("tikr_respawn_test_{}", std::process::id()));
    let bots = Arc::new(Mutex::new(Vec::new()));
    let resets = Arc::new(Mutex::new(Vec::new()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let spawn = {
        let (venue, bots, resets, dir) = (venue.clone(), bots.clone(), resets.clone(), dir.clone());
        move |reset: bool| {
            let mut seen = resets.lock().unwrap();
            seen.push(reset);
            // The first spawn gets no bot, so the reset stays due.
            let bot = (seen.len() > 1).then(|| {
                let own = OwnOrders::default();
                let handle = stuck_bot(&venue, &own, &dir);
                bots.lock().unwrap().push(handle.join.abort_handle());
                SpawnedBot {
                    handle,
                    us_shutdown_tx: watch::channel(false).0,
                    price_decimals: None,
                    symbol: btc(),
                    own,
                    canceller: venue.clone(),
                }
            });
            async move { bot.context("no venue") }
        }
    };
    let supervisor = tokio::spawn(supervise(
        "BTCUSDT".to_string(),
        SharedBotState::new(),
        shutdown_rx,
        true,
        spawn,
    ));
    tokio::time::sleep(Duration::from_secs(5)).await;
    // The first bot dies, and another is built.
    bots.lock().unwrap()[0].abort();
    tokio::time::sleep(Duration::from_secs(10)).await;
    shutdown_tx.send(true).unwrap();
    supervisor.await.unwrap();

    assert_eq!(*resets.lock().unwrap(), [true, true, false]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// How often [`ready`] said it waits, and subscribed.
#[derive(Default)]
struct Waited {
    said: AtomicUsize,
    subscribed: AtomicUsize,
    state: SharedBotState,
}

impl Waited {
    fn counts(&self) -> (usize, usize) {
        (
            self.said.load(Ordering::Relaxed),
            self.subscribed.load(Ordering::Relaxed),
        )
    }
}

/// [`ready_bot`] on `venue`, noting what it did in `waited`.
async fn ready(
    venue: &Silent,
    account: &mut watch::Receiver<PositionCap>,
    stop: &mut watch::Receiver<bool>,
    waited: &Waited,
) -> anyhow::Result<Option<Position>> {
    let waiting = || {
        waited.said.fetch_add(1, Ordering::Relaxed);
    };
    let subscribe = || {
        waited.subscribed.fetch_add(1, Ordering::Relaxed);
        async { Ok(()) }
    };
    let symbol = btc();
    let state = &waited.state;
    let ready = ready_bot(
        venue, &symbol, false, None, account, stop, state, waiting, subscribe,
    );
    ready.await.map(|((), position)| position)
}

#[tokio::test(start_paused = true)]
async fn a_flat_bot_is_not_ready_before_the_account_is_read() {
    let venue = Silent::default();
    let (cap, mut account) = watch::channel(PositionCap::Unread);
    let (_stop_tx, mut stop) = watch::channel(false);
    let waited = Waited::default();
    let started = tokio::time::Instant::now();
    let read = async {
        tokio::time::sleep(Duration::from_secs(100)).await;
        cap.send(PositionCap::Limit(Decimal::ZERO)).unwrap();
    };

    let (position, ()) = tokio::join!(ready(&venue, &mut account, &mut stop, &waited), read);

    assert!(position.unwrap().is_none());
    assert!(started.elapsed() >= Duration::from_secs(100));
    // Said once, and subscribed anew after the wait.
    assert_eq!(waited.counts(), (1, 2));
    assert!(!venue.calls.lock().unwrap().contains(&"quote"));
}

#[tokio::test(start_paused = true)]
async fn a_bot_with_a_position_does_not_wait_for_the_account() {
    let venue = Silent {
        held: Decimal::ONE,
        ..Silent::default()
    };
    let (_cap, mut account) = watch::channel(PositionCap::Unread);
    let (_stop_tx, mut stop) = watch::channel(false);
    let waited = Waited::default();

    let position = ready(&venue, &mut account, &mut stop, &waited).await;

    assert_eq!(position.unwrap().unwrap().size.0, Decimal::ONE);
    assert_eq!(waited.counts(), (0, 1));
}

#[tokio::test(start_paused = true)]
async fn a_position_opened_during_the_wait_ends_it() {
    let venue = Silent {
        opens: true,
        ..Silent::default()
    };
    let (_cap, mut account) = watch::channel(PositionCap::Unread);
    let (_stop_tx, mut stop) = watch::channel(false);
    let waited = Waited::default();

    let position = ready(&venue, &mut account, &mut stop, &waited).await;

    assert_eq!(position.unwrap().unwrap().size.0, Decimal::ONE);
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_wait_for_the_account() {
    let venue = Silent::default();
    let (_cap, mut account) = watch::channel(PositionCap::Unread);
    let (stop_tx, mut stop) = watch::channel(false);
    let waited = Waited::default();
    let stopping = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        stop_tx.send(true).unwrap();
    };

    let (position, ()) = tokio::join!(ready(&venue, &mut account, &mut stop, &waited), stopping);

    assert!(position.is_err());
}

/// Wait out a flat bot on `venue` for an account read after `secs`.
async fn read_after(venue: &Silent, waited: &Waited, secs: u64) {
    let (cap, mut account) = watch::channel(PositionCap::Unread);
    let (_stop_tx, mut stop) = watch::channel(false);
    let read = async {
        tokio::time::sleep(Duration::from_secs(secs)).await;
        cap.send(PositionCap::Off).unwrap();
    };
    let (position, ()) = tokio::join!(ready(venue, &mut account, &mut stop, waited), read);
    assert!(position.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_waiting_bot_reads_no_position_in_a_rate_limit() {
    let venue = Silent::default();
    let waited = Waited::default();
    waited.state.note_rate_limit(600_000);

    read_after(&venue, &waited, 100).await;

    // Before the wait and after it, and not in it.
    assert_eq!(venue.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_met_while_waiting_is_published() {
    let venue = Silent {
        limited: true,
        ..Silent::default()
    };
    let waited = Waited::default();

    read_after(&venue, &waited, 40).await;

    assert!(waited.state.rate_limit_remaining_ms() > 0);
}
