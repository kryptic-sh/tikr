use std::sync::Mutex;

use async_trait::async_trait;
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use tikr_core::{
    Asset, Level, MarketEvent, MarketKind, Notional, Position, Price, Side, SignedSize, Size,
    Snapshot, Symbol, Timestamp, VenueId,
};
use tikr_venue::{QuoteId, QuoteIntent, Venue, VenueError};

use super::flatten_with_limit_fallback;

/// Answers no placement, and is flat by the time it is asked.
#[derive(Default)]
struct Silent {
    calls: Mutex<Vec<&'static str>>,
}

impl Silent {
    fn called(&self, what: &'static str) {
        self.calls.lock().unwrap().push(what);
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
        Ok(QuoteId::new())
    }

    async fn position(&self, symbol: &Symbol) -> Result<Position, VenueError> {
        self.called("position");
        Ok(Position {
            symbol: symbol.clone(),
            size: SignedSize(Decimal::ZERO),
            avg_entry: Price(Decimal::ZERO),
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
