//! Venue trait surface for the tikr market-making engine.
//!
//! A [`Venue`] abstracts the full lifecycle of a quoting session on any venue
//! type — CEX orderbook, DEX orderbook, or AMM range position. Callers work
//! with [`QuoteIntent`] values; each adapter translates them into the
//! venue's native primitives (REST order, on-chain calldata, etc.).
//!
//! # Push vs pull
//!
//! Market data is **push-primary**: [`Venue::subscribe`] returns a live stream
//! that the strategy consumes in a select! loop. [`Venue::snapshot`] and
//! [`Venue::fills_since`] are **pull/reconciliation** calls — used at startup
//! or after a reconnect to resync state, not in the hot path.
//!
//! # Error handling
//!
//! [`VenueError`] variants are split into **retryable** ([`VenueError::Network`],
//! [`VenueError::RateLimited`]) and **terminal** ([`VenueError::InsufficientBalance`],
//! [`VenueError::UnknownQuote`], [`VenueError::Rejected`], [`VenueError::Internal`]).
//! Strategy code should inspect the variant before deciding whether to retry.
//!
//! [`VenueError::Unknown`] is neither: a write may or may not have been carried
//! out. It must never be read as refused. A placement is looked up with
//! [`Venue::order_status`] before another order is sent in its place.
//!
//! [`VenueError::RateLimited`] ends a batch: see [`BatchLimit`].

#![deny(missing_docs)]

use std::sync::OnceLock;

use async_trait::async_trait;
use futures::stream::BoxStream;
use tikr_core::{
    Fill,
    MarketEvent,
    Position,
    Price,
    QuoteKind,
    Side,
    Size,
    Snapshot,
    Symbol,
    TimeInForce,
};

pub use tikr_core::QuoteId;

// ---------------------------------------------------------------------------
// QuoteIntent
// ---------------------------------------------------------------------------

/// Parameters for a single quoting action sent to a [`Venue`].
///
/// Strategies build a `QuoteIntent` and pass it to [`Venue::quote`] or
/// [`Venue::requote`]; adapters translate it into the venue's native order
/// type (limit order, LP position, etc.).
#[derive(Debug, Clone)]
pub struct QuoteIntent {
    /// Symbol to quote on.
    pub symbol: Symbol,
    /// Side (bid or ask) from the market-maker's perspective.
    pub side: Side,
    /// Quoted price.
    pub price: Price,
    /// Quoted size.
    pub size: Size,
    /// Time-in-force policy for the quote.
    pub tif: TimeInForce,
    /// Shape of the quote (point or range).
    pub kind: QuoteKind,
    /// The order may only shrink the position: every close and exit sets it.
    ///
    /// A live adapter sends it to the venue, which refuses the order with
    /// [`VenueError::ReduceOnlyRejected`] rather than open or flip a position.
    /// Paper and backtest fills ignore it.
    pub reduce_only: bool,
}

// ---------------------------------------------------------------------------
// OpenOrder
// ---------------------------------------------------------------------------

/// A venue's view of a single resting order. Returned by
/// [`Venue::open_orders`] for periodic reconciliation against in-memory
/// fill-sim state.
#[derive(Debug, Clone)]
pub struct OpenOrder {
    /// Venue-assigned id.
    pub id: QuoteId,
    /// Symbol the order rests on.
    pub symbol: Symbol,
    /// Side (bid or ask).
    pub side: Side,
    /// Resting price.
    pub price: Price,
    /// Remaining size (origQty − executedQty for partials).
    pub size: Size,
}

// ---------------------------------------------------------------------------
// Order lookup
// ---------------------------------------------------------------------------

/// The id an adapter gives an order before sending it, unlike the [`QuoteId`]
/// the venue answers with. The venue keeps it, so an order whose placement got
/// no answer can still be found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(pub QuoteId);

/// What a venue says of an order looked up by its [`ClientId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderState {
    /// It rests, in full or in part.
    Resting(QuoteId),
    /// It filled in full.
    Filled(QuoteId),
    /// It left the book unfilled or partly filled: cancelled, expired or
    /// rejected.
    Closed(QuoteId),
    /// The venue has no such order. Soon after the request was sent, that can
    /// mean it has not arrived yet.
    Absent,
}

// ---------------------------------------------------------------------------
// VenueError
// ---------------------------------------------------------------------------

/// Errors returned by [`Venue`] methods.
///
/// **Retryable**: [`VenueError::Network`], [`VenueError::RateLimited`].
///
/// **Terminal**: [`VenueError::InsufficientBalance`], [`VenueError::UnknownQuote`],
/// [`VenueError::Rejected`], [`VenueError::ReduceOnlyRejected`],
/// [`VenueError::Internal`].
///
/// **Neither**: [`VenueError::Unknown`].
#[derive(thiserror::Error, Debug)]
pub enum VenueError {
    /// I/O or transport failure. Retryable with backoff.
    #[error("network: {0}")]
    Network(#[from] std::io::Error),
    /// Venue-side rate limit. Retryable after the indicated delay.
    #[error("rate limited, retry after {retry_after_ms}ms")]
    RateLimited {
        /// Minimum wait before retrying, in milliseconds.
        retry_after_ms: u64,
    },
    /// Insufficient balance to place the quote. Terminal.
    #[error("insufficient balance: need {need:?}, have {have:?}")]
    InsufficientBalance {
        /// Required size.
        need: Size,
        /// Available size.
        have: Size,
    },
    /// The provided [`QuoteId`] is not known to the venue. Terminal.
    #[error("unknown quote id")]
    UnknownQuote,
    /// Venue explicitly rejected the request. Terminal.
    #[error("venue rejected: {reason}")]
    Rejected {
        /// Human-readable rejection reason from the venue.
        reason: String,
    },
    /// The venue refused a reduce-only order: the position is flat or on the
    /// other side, or the orders resting with it would close more than the
    /// position. Read the position again before sending it again.
    #[error("venue rejected reduce-only order: {reason}")]
    ReduceOnlyRejected {
        /// Human-readable rejection reason from the venue.
        reason: String,
    },
    /// Nobody knows whether the venue carried the request out: no answer came,
    /// or the answer did not say.
    #[error("outcome unknown: {reason}")]
    Unknown {
        /// What was heard from the venue, if anything.
        reason: String,
        /// The id of the order the request would have placed. `None` for a
        /// request that places no order with a client id to look up.
        client_id: Option<ClientId>,
    },
    /// Unexpected internal error. Terminal.
    #[error("internal: {0}")]
    Internal(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl VenueError {
    /// Name the order an [`VenueError::Unknown`] placement would have placed.
    /// Any other error is returned as it is.
    #[must_use]
    pub fn with_client_id(self, id: ClientId) -> Self {
        match self {
            Self::Unknown { reason, .. } => Self::Unknown {
                reason,
                client_id: Some(id),
            },
            other => other,
        }
    }
}

/// `reply` as an error may quote it. One that echoes a signed or listen key
/// request, as a gateway's error page can, is left out: errors are logged.
#[must_use]
pub fn quotable(reply: &str) -> &str {
    const SECRET_MARKS: [&str; 3] = ["signature=", "listenkey=", "-apikey"];
    let lower = reply.to_ascii_lowercase();
    if SECRET_MARKS.iter().any(|mark| lower.contains(mark)) {
        "(reply left out: it quotes the request)"
    } else {
        reply
    }
}

// ---------------------------------------------------------------------------
// Batch rate limit
// ---------------------------------------------------------------------------

/// The rate limit that ends a batch: once the venue answers one leg with
/// [`VenueError::RateLimited`], no further leg is sent, and each of those is
/// answered with that error. Shared by the legs of one batch.
#[derive(Debug, Default)]
pub struct BatchLimit(OnceLock<u64>);

impl BatchLimit {
    /// Remember `result`, if it is a rate limit.
    pub fn note<T>(&self, result: &Result<T, VenueError>) {
        if let Err(VenueError::RateLimited { retry_after_ms }) = result {
            // The first one noted stands.
            let _ = self.0.set(*retry_after_ms);
        }
    }

    /// The answer for a leg that is not to be sent: `None` until a rate limit
    /// has been noted.
    pub fn error(&self) -> Option<VenueError> {
        self.0
            .get()
            .map(|&retry_after_ms| VenueError::RateLimited { retry_after_ms })
    }

    /// Run `leg` and note its answer, unless a rate limit has been noted: then
    /// `leg` is dropped without being polled, so it sends nothing.
    ///
    /// # Errors
    ///
    /// The noted rate limit, or whatever `leg` answers.
    pub async fn send<T>(
        &self,
        leg: impl Future<Output = Result<T, VenueError>>,
    ) -> Result<T, VenueError> {
        if let Some(error) = self.error() {
            return Err(error);
        }
        let result = leg.await;
        self.note(&result);
        result
    }
}

// ---------------------------------------------------------------------------
// Venue trait
// ---------------------------------------------------------------------------

/// Abstracts a trading venue behind a single async surface.
///
/// Implementors cover CEX orderbooks, DEX orderbooks, and AMM range positions.
/// The trait is object-safe via `async_trait`; strategies hold `Box<dyn Venue>`.
///
/// # Market data
///
/// [`subscribe`][Venue::subscribe] is the push-primary path. Use
/// [`snapshot`][Venue::snapshot] and [`fills_since`][Venue::fills_since]
/// for pull/reconciliation at startup or after reconnect.
#[async_trait]
pub trait Venue: Send + Sync {
    /// Stable, lowercase identifier for this venue (e.g. `"hyperliquid"`, `"uniswap-v3-arbitrum"`).
    fn id(&self) -> &str;

    /// Fetch a full order-book snapshot for `symbol`. Pull/reconciliation path.
    async fn snapshot(&self, symbol: &Symbol) -> Result<Snapshot, VenueError>;

    /// Subscribe to a live stream of [`MarketEvent`]s for `symbol`. Push-primary path.
    async fn subscribe(&self, symbol: &Symbol) -> Result<BoxStream<'_, MarketEvent>, VenueError>;

    /// Submit a new quote intent. Returns a [`QuoteId`] that can be used to
    /// update or cancel the quote later.
    async fn quote(&self, intent: QuoteIntent) -> Result<QuoteId, VenueError>;

    /// Replace an existing quote (identified by `id`) with a new intent.
    ///
    /// No other id is returned: `id` names the replacement from then on, so an
    /// adapter that places a new order for it keeps `id` standing for that one.
    /// One that finds the order gone places nothing, as gone usually means
    /// filled.
    ///
    /// `intent.size` is what is to rest. `filled` is what has filled of the
    /// order as far as the caller's position accounts for it, `None` if the
    /// caller does not know. A venue whose amend counts the filled part adds
    /// it to the size: a fill the caller has yet to hear of then comes off
    /// what rests, as it will off the position.
    ///
    /// # Errors
    ///
    /// [`VenueError::UnknownQuote`] when the order is gone: the live runner
    /// then forgets it, and reads the position before adding to it.
    async fn requote(
        &self,
        id: QuoteId,
        intent: QuoteIntent,
        filled: Option<Size>,
    ) -> Result<(), VenueError>;

    /// Cancel the quote identified by `id`.
    async fn cancel(&self, id: QuoteId) -> Result<(), VenueError>;

    /// Place many quotes in as few requests as the venue allows, returning one
    /// result per input intent (in input order). The default loops [`quote`]
    /// until a rate limit ([`BatchLimit`]); adapters with a native batch
    /// endpoint (e.g. Binance `batchOrders`) override this to collapse N
    /// round-trips into ⌈N/batch⌉.
    ///
    /// [`quote`]: Venue::quote
    async fn batch_quote(&self, intents: Vec<QuoteIntent>) -> Vec<Result<QuoteId, VenueError>> {
        let limit = BatchLimit::default();
        let mut out = Vec::with_capacity(intents.len());
        for intent in intents {
            out.push(limit.send(self.quote(intent)).await);
        }
        out
    }

    /// Cancel many quotes by id in as few requests as the venue allows,
    /// returning one result per input id (in input order). The default loops
    /// [`cancel`] until a rate limit ([`BatchLimit`]); batch-capable adapters
    /// override.
    ///
    /// [`cancel`]: Venue::cancel
    async fn batch_cancel(&self, ids: Vec<QuoteId>) -> Vec<Result<(), VenueError>> {
        let limit = BatchLimit::default();
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            out.push(limit.send(self.cancel(id)).await);
        }
        out
    }

    /// Requote many quotes in as few requests as the venue allows, returning
    /// one result per input item (in input order). The default loops
    /// [`requote`] until a rate limit ([`BatchLimit`]); batch-capable adapters
    /// (e.g. Binance Futures via `PUT /fapi/v1/batchOrders`) override this for
    /// efficiency.
    ///
    /// [`requote`]: Venue::requote
    async fn batch_requote(
        &self,
        items: Vec<(QuoteId, QuoteIntent, Option<Size>)>,
    ) -> Vec<Result<(), VenueError>> {
        let limit = BatchLimit::default();
        let mut out = Vec::with_capacity(items.len());
        for (id, intent, filled) in items {
            out.push(limit.send(self.requote(id, intent, filled)).await);
        }
        out
    }

    /// Cancel all outstanding quotes on `symbol`.
    async fn cancel_all(&self, symbol: &Symbol) -> Result<(), VenueError>;

    /// Look up the order that was sent with `client_id`, to settle a placement
    /// that answered [`VenueError::Unknown`]. An adapter that finds it resting
    /// can cancel it by the returned id from then on.
    ///
    /// The default is for venues that cannot look orders up.
    async fn order_status(
        &self,
        _symbol: &Symbol,
        _client_id: ClientId,
    ) -> Result<OrderState, VenueError> {
        Err(VenueError::Rejected {
            reason: "order_status not supported by this venue".to_string(),
        })
    }

    /// Return the current position for `symbol`. Pull path.
    async fn position(&self, symbol: &Symbol) -> Result<Position, VenueError>;

    /// Return fills for `symbol` timestamped at or after `since_ts`
    /// (nanoseconds since UNIX epoch). Pull/reconciliation path used by the
    /// runner to gap-fill trades the WS user-data stream missed — each
    /// returned [`Fill`] should carry its venue `trade_id` so the caller can
    /// deduplicate against fills already applied from the WS stream.
    ///
    /// Default returns an empty vec — venues without a trade-history REST
    /// endpoint (paper/backtest, hyperliquid v0 where needed) opt out without
    /// breaking the trait.
    async fn fills_since(&self, _symbol: &Symbol, _since_ts: u64) -> Result<Vec<Fill>, VenueError> {
        Ok(Vec::new())
    }

    /// Return the venue's current view of resting orders for `symbol`.
    ///
    /// Used by the runner for periodic reconciliation: any
    /// `FillSim::live_quotes` entry whose `QuoteId` is NOT in the venue's
    /// returned set is a **ghost** (silently cancelled, expired, or lost
    /// across a `listenKey` reconnect) and gets dropped.
    ///
    /// Default returns an empty vec — venues that don't support
    /// reconciliation (paper backtest, hyperliquid v0) opt out without
    /// breaking the trait.
    async fn open_orders(&self, _symbol: &Symbol) -> Result<Vec<OpenOrder>, VenueError> {
        Ok(Vec::new())
    }

    /// Close the current position on `symbol` with a market order, and answer
    /// with the id its fills carry.
    /// Venues without a native market-order API should override this with a
    /// venue-specific implementation (e.g. IOC limit at an aggressive price).
    /// The default returns [`VenueError::Rejected`] — it must not silently
    /// place a zero-priced order that any sane venue will reject.
    async fn market_close(
        &self,
        _symbol: &Symbol,
        _side: Side,
        _qty: Size,
    ) -> Result<QuoteId, VenueError> {
        Err(VenueError::Rejected {
            reason: "market_close not supported by this venue".to_string(),
        })
    }

    /// Place a reduce-only, post-only LIMIT order on `symbol` — a passive maker
    /// order that can only REDUCE the position (never open/flip it). Used by the
    /// runner's take-profit to lock in part of a large winning bag at the touch.
    /// Returns the `QuoteId` so the caller can track / cancel it.
    ///
    /// Default: unsupported (paper/backtest don't place real orders).
    async fn reduce_only_limit(
        &self,
        _symbol: &Symbol,
        _side: Side,
        _price: Price,
        _size: Size,
    ) -> Result<QuoteId, VenueError> {
        Err(VenueError::Rejected {
            reason: "reduce_only_limit not supported by this venue".to_string(),
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tikr_core::{
        Asset,
        Decimal,
        MarketKind,
        VenueId,
    };

    // -----------------------------------------------------------------------
    // No-op test implementation
    // -----------------------------------------------------------------------

    struct NoopVenue;

    #[async_trait]
    impl Venue for NoopVenue {
        fn id(&self) -> &str {
            "noop"
        }

        async fn snapshot(&self, _symbol: &Symbol) -> Result<Snapshot, VenueError> {
            unimplemented!()
        }

        async fn subscribe(
            &self,
            _symbol: &Symbol,
        ) -> Result<BoxStream<'_, MarketEvent>, VenueError> {
            unimplemented!()
        }

        async fn quote(&self, _intent: QuoteIntent) -> Result<QuoteId, VenueError> {
            unimplemented!()
        }

        async fn requote(
            &self,
            _id: QuoteId,
            _intent: QuoteIntent,
            _filled: Option<Size>,
        ) -> Result<(), VenueError> {
            unimplemented!()
        }

        async fn cancel(&self, _id: QuoteId) -> Result<(), VenueError> {
            unimplemented!()
        }

        async fn cancel_all(&self, _symbol: &Symbol) -> Result<(), VenueError> {
            unimplemented!()
        }

        async fn position(&self, _symbol: &Symbol) -> Result<Position, VenueError> {
            unimplemented!()
        }
    }

    // -----------------------------------------------------------------------

    #[test]
    fn trait_is_object_safe_via_async_trait() {
        // Compile-time proof that `dyn Venue` is usable.
        let _v: Box<dyn Venue> = Box::new(NoopVenue);
    }

    #[test]
    fn quote_intent_clone_debug() {
        let intent = QuoteIntent {
            symbol: Symbol {
                base: Asset::new("BTC"),
                quote: Asset::new("USDT"),
                venue: VenueId::new("test"),
                kind: MarketKind::Spot,
            },
            side: Side::Bid,
            price: Price(Decimal::new(60_000, 0)),
            size: Size(Decimal::new(1, 1)),
            tif: TimeInForce::PostOnly,
            kind: QuoteKind::Point,
            reduce_only: false,
        };
        let cloned = intent.clone();
        let dbg = format!("{cloned:?}");
        assert!(!dbg.is_empty());
    }

    #[test]
    fn venue_error_display_variants() {
        let errors: Vec<VenueError> = vec![
            VenueError::Network(std::io::Error::other("fail")),
            VenueError::RateLimited {
                retry_after_ms: 500,
            },
            VenueError::InsufficientBalance {
                need: Size(Decimal::new(1, 0)),
                have: Size(Decimal::new(0, 0)),
            },
            VenueError::UnknownQuote,
            VenueError::Rejected {
                reason: "bad price".into(),
            },
            VenueError::Internal(Box::new(std::io::Error::other("internal"))),
        ];
        for e in errors {
            assert!(!format!("{e}").is_empty());
        }
    }

    #[test]
    fn venue_error_from_io() {
        let e: VenueError = std::io::Error::other("x").into();
        assert!(matches!(e, VenueError::Network(_)));
    }

    #[test]
    fn quote_id_round_trip() {
        let q = QuoteId::new();
        assert_eq!(q, QuoteId::from_uuid(q.0));
    }

    #[test]
    fn a_reply_that_quotes_a_request_is_not_quotable() {
        for reply in [
            "GET /api/v3/account?timestamp=1&signature=0badc0de",
            "PUT /fapi/v1/listenKey?listenKey=madeup",
            "x-mbx-apikey: madeup",
            "X-MEXC-APIKEY: madeup",
        ] {
            assert!(!quotable(reply).contains("0badc0de"), "{reply}");
            assert!(!quotable(reply).contains("madeup"), "{reply}");
        }
        // Binance's own wording, which names no secret.
        for reply in [
            "Invalid API-key, IP, or permissions for action.",
            "Signature for this request is not valid.",
            "This listenKey does not exist.",
        ] {
            assert_eq!(quotable(reply), reply);
        }
    }
}
