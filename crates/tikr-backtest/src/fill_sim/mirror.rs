//! The sim as the live runner's mirror of the orders resting on the venue
//! ([`FillSim::set_live_mirror`]). Paper and backtest runs use none of it.

use std::time::Duration;

use tikr_core::{
    Decimal,
    Price,
    Size,
    Symbol,
    TimeInForce,
    Timestamp,
};
use tikr_venue::{
    OpenOrder,
    QuoteId,
    QuoteIntent,
};
use tokio::time::Instant;

use super::{
    FillSim,
    LiveQuote,
};

/// How long after the venue accepts an order its listing may still lack it.
const LISTING_LAG: Duration = Duration::from_secs(5);

/// What a mirrored order is measured against. Matching ignores it.
#[derive(Default)]
pub(super) struct VenueFigures {
    /// Size the order was sent with, for as long as every listing has agreed
    /// with it less `filled`. `None` once one has not, and for an order only a
    /// listing told of: what is left then comes from the listing alone.
    sent_size: Option<Decimal>,
    /// Summed size of its fills since it was last sent.
    filled: Decimal,
    /// What had filled of the venue order before that, as far as its fills
    /// told. `None` if they may not tell all: for an order only a listing told
    /// of, or after [`FillSim::forget_filled`].
    filled_before: Option<Decimal>,
    /// Price in the last listing that had the order.
    listed_price: Option<Price>,
    /// When the venue accepted it, if it was mirrored then.
    accepted: Option<Instant>,
}

impl VenueFigures {
    /// Whether the fills add up to the size sent.
    fn filled_whole(&self) -> bool {
        self.sent_size
            .is_some_and(|sent| FillSim::is_filled_whole(sent, self.filled))
    }

    /// What has filled of the venue order, where its fills tell all of it.
    fn all_filled(&self) -> Option<Decimal> {
        self.filled_before.map(|before| before + self.filled)
    }

    /// Of an order sent with `size`.
    pub(super) fn sent(size: Size) -> Self {
        Self {
            sent_size: Some(size.0),
            filled_before: Some(Decimal::ZERO),
            ..Self::default()
        }
    }

    /// Of an order first seen in a listing, at `price`.
    pub(super) fn listed(price: Price) -> Self {
        Self {
            listed_price: Some(price),
            ..Self::default()
        }
    }
}

impl LiveQuote {
    /// Whether a listing asked for at `asked` may lack this order although the
    /// venue has it. One its fills have used up is not there to be listed.
    pub(super) fn may_be_unlisted(&self, asked: Instant) -> bool {
        self.venue.listed_price.is_none()
            && !self.venue.filled_whole()
            && self
                .venue
                .accepted
                .is_some_and(|accepted| asked < accepted + LISTING_LAG)
    }

    /// Take what the venue lists of this order.
    pub(super) fn take_listing(&mut self, order: &OpenOrder) {
        // The first price listed may only be the venue's rounding of the one
        // sent, by which a strategy knows its order: a change after that is a
        // reprice.
        if self
            .venue
            .listed_price
            .is_some_and(|last| last != order.price)
        {
            self.price = order.price;
        }
        self.venue.listed_price = Some(order.price);
        // A fill the listing has may still be on its way here, and would be
        // taken off twice: once the two disagree, only the listing counts.
        if self
            .venue
            .sent_size
            .is_some_and(|sent| sent - self.venue.filled != order.size.0)
        {
            self.venue.sent_size = None;
        }
        self.size_remaining = order.size;
    }
}

impl FillSim {
    /// Whether fills of `filled` make up an order sent with `sent`. The venue
    /// rounds a size down to its lot step before resting it, so `sent` is cut
    /// to the decimals the fills are written with.
    pub fn is_filled_whole(sent: Decimal, filled: Decimal) -> bool {
        filled > Decimal::ZERO && filled >= sent.trunc_with_scale(filled.scale())
    }

    /// The venue has taken `intent` as the order `id`: none of the sim's gates
    /// applies to it, and it replaces what was mirrored under that id, keeping
    /// what had filled of it. An IOC or FOK does not rest.
    pub(super) fn mirror(&mut self, intent: QuoteIntent, id: QuoteId, ts: Timestamp) {
        if matches!(intent.tif, TimeInForce::IOC | TimeInForce::FOK) {
            return;
        }
        let replaced = self.live_quotes.iter().find(|q| q.id == id);
        let filled_before = replaced.map_or(Some(Decimal::ZERO), |q| q.venue.all_filled());
        self.cancel_id(id);
        let mut quote = LiveQuote::new(id, intent, Decimal::ZERO, ts);
        quote.venue.filled_before = filled_before;
        quote.venue.accepted = Some(Instant::now());
        self.live_quotes.push(quote);
        self.committed_dirty = true;
    }

    /// Live mode: one venue fill of `size` of the resting order `id`, to be
    /// passed once. What is left is the size sent less every fill so far, and
    /// no more than the venue last listed. A fill never removes the order: the
    /// venue says that with a full fill ([`Self::drop_quote`]) or its listing.
    pub fn fill_resting(&mut self, id: QuoteId, size: Size) {
        if let Some(quote) = self.live_quotes.iter_mut().find(|q| q.id == id) {
            quote.venue.filled += size.0;
            if let Some(sent) = quote.venue.sent_size
                && sent > quote.venue.filled
            {
                quote.size_remaining =
                    Size((sent - quote.venue.filled).min(quote.size_remaining.0));
                self.committed_dirty = true;
            }
        }
    }

    /// Live mode: what has filled of the venue order `id` by the fills passed
    /// to [`Self::fill_resting`], across the replaces that kept the id. A
    /// position built from the same fills is as far behind the venue as this
    /// is. `None` if the order is not mirrored or these may not be all of its
    /// fills.
    pub fn heard_filled(&self, id: QuoteId) -> Option<Size> {
        let quote = self.live_quotes.iter().find(|q| q.id == id)?;
        quote.venue.all_filled().map(Size)
    }

    /// Live mode: a fill of the order `id` may not have been passed to
    /// [`Self::fill_resting`].
    pub fn forget_filled(&mut self, id: QuoteId) {
        for quote in self.live_quotes.iter_mut().filter(|q| q.id == id) {
            quote.venue.filled_before = None;
        }
    }

    /// Live mode: [`Self::forget_filled`] for every order of `symbol`.
    pub fn forget_filled_for(&mut self, symbol: &Symbol) {
        for quote in self.live_quotes.iter_mut().filter(|q| &q.symbol == symbol) {
            quote.venue.filled_before = None;
        }
    }

    /// Live mode: the venue says the order `id` is filled, by a fill already
    /// passed to [`Self::fill_resting`]. Drops it, unless a replacement has
    /// taken its id since: that one has had no fill.
    pub fn drop_filled(&mut self, id: QuoteId) {
        if self
            .live_quotes
            .iter()
            .any(|q| q.id == id && q.venue.filled > Decimal::ZERO)
        {
            self.drop_quote(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use tikr_core::{
        Asset,
        Level,
        MarketEvent,
        MarketKind,
        QuoteKind,
        Side,
        Snapshot,
        VenueId,
    };

    use super::*;
    use crate::fill_sim::{
        FillSimConfig,
        MANAGER_KEPT,
        VenueFees,
    };

    fn dec(text: &str) -> Decimal {
        Decimal::from_str_exact(text).unwrap()
    }

    fn symbol() -> Symbol {
        Symbol {
            base: Asset::new("BTC"),
            quote: Asset::new("USDT"),
            venue: VenueId::new("test"),
            kind: MarketKind::Perp,
        }
    }

    fn order(side: Side, price: &str, size: &str, tif: TimeInForce) -> QuoteIntent {
        QuoteIntent {
            symbol: symbol(),
            side,
            price: Price(dec(price)),
            size: Size(dec(size)),
            tif,
            kind: QuoteKind::Point,
            reduce_only: false,
        }
    }

    fn bid(price: &str, size: &str) -> QuoteIntent {
        order(Side::Bid, price, size, TimeInForce::PostOnly)
    }

    /// A sim with every gate set tight: one resting order, and 50 of position.
    fn sim() -> FillSim {
        let mut sim = FillSim::new(FillSimConfig {
            submit_latency_ms: 10,
            cancel_latency_ms: 10,
            fees: VenueFees {
                maker_bps: 0,
                taker_bps: 0,
            },
            max_position_notional_usdt: Some(Decimal::from(50)),
            leverage: Decimal::ONE,
            max_position_frac: Decimal::ZERO,
            silent_cancel_rate_per_min: 0.0,
            rng_seed: 0,
            latency_jitter_ms: 0,
            max_open_orders: Some(1),
            queue_cancel_decay_per_sec: 0.0,
            spot: false,
        });
        sim.set_wallet(Decimal::from(100));
        sim
    }

    fn mirror() -> FillSim {
        let mut sim = sim();
        sim.set_live_mirror(true);
        sim
    }

    /// A book of 100 bid and 101 asked reaches the sim.
    fn tick(sim: &mut FillSim, ns: u64) {
        let level = |price: i64| Level {
            price: Price(Decimal::from(price)),
            size: Size(Decimal::from(10)),
        };
        let event = MarketEvent::BookUpdate {
            snapshot: Snapshot {
                symbol: symbol(),
                bids: vec![level(100)],
                asks: vec![level(101)],
                ts: Timestamp(ns),
            },
        };
        let _ = sim.on_market_event(&event, Timestamp(ns));
    }

    fn place(sim: &mut FillSim, intent: QuoteIntent) -> QuoteId {
        let id = QuoteId::new();
        sim.enqueue_place_with_id(intent, Timestamp(2), id);
        id
    }

    /// What the strategy is shown, each as id, price and size.
    fn open(sim: &mut FillSim) -> Vec<(QuoteId, Decimal, Decimal)> {
        sim.open_quotes(&symbol())
            .iter()
            .map(|(id, q)| (*id, q.price.0, q.size.0))
            .collect()
    }

    /// A listing of `orders`, asked for long enough after every acceptance that
    /// one it lacks is gone.
    fn list(sim: &mut FillSim, orders: &[(QuoteId, &str, &str)]) {
        let orders: Vec<OpenOrder> = orders
            .iter()
            .map(|&(id, price, size)| OpenOrder {
                id,
                symbol: symbol(),
                side: Side::Bid,
                price: Price(dec(price)),
                size: Size(dec(size)),
            })
            .collect();
        let asked = Instant::now() + LISTING_LAG;
        let _ = sim.reconcile_quotes_for(&symbol(), &orders, asked);
    }

    #[test]
    fn an_order_the_venue_took_rests_whatever_the_gates_of_the_sim_say() {
        let mut sim = mirror();
        tick(&mut sim, 1);
        // The first crosses the book the sim last saw; both are past the
        // position cap, and the second past the order count.
        let crossing = place(&mut sim, bid("102", "1"));
        let second = place(&mut sim, bid("99", "1"));
        place(&mut sim, order(Side::Ask, "100", "1", TimeInForce::IOC));
        tick(&mut sim, 20_000_000);
        let resting: HashSet<QuoteId> = open(&mut sim).iter().map(|(id, ..)| *id).collect();
        assert_eq!(resting, HashSet::from([crossing, second]));
        assert_eq!(
            sim.committed_notional_by_side(&symbol()),
            (Decimal::from(201), Decimal::ZERO)
        );
        assert!(sim.drain_rejections().is_empty());
    }

    #[test]
    fn an_order_and_its_replace_are_mirrored_at_once_and_once() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "1"));
        assert_eq!(open(&mut sim), [(id, dec("99"), dec("1"))]);
        sim.enqueue_place_with_id(bid("98", "2"), Timestamp(3), id);
        assert_eq!(open(&mut sim), [(id, dec("98"), dec("2"))]);
    }

    #[test]
    fn a_listing_asked_before_the_venue_had_an_order_does_not_drop_it() {
        let mut sim = mirror();
        let asked = Instant::now();
        let id = place(&mut sim, bid("99", "1"));
        // One asked for before the acceptance, and one just after it.
        for asked in [asked, Instant::now()] {
            let _ = sim.reconcile_quotes_for(&symbol(), &[], asked);
            assert_eq!(open(&mut sim), [(id, dec("99"), dec("1"))]);
        }
        list(&mut sim, &[]);
        assert!(open(&mut sim).is_empty());
    }

    #[test]
    fn an_order_a_listing_has_had_goes_with_the_next_that_lacks_it() {
        let mut sim = mirror();
        let asked = Instant::now();
        let id = place(&mut sim, bid("99", "1"));
        list(&mut sim, &[(id, "99", "1")]);
        assert_eq!(open(&mut sim), [(id, dec("99"), dec("1"))]);
        let _ = sim.reconcile_quotes_for(&symbol(), &[], asked);
        assert!(open(&mut sim).is_empty());
    }

    #[test]
    fn an_order_filled_whole_gets_no_time_to_be_listed() {
        let mut sim = mirror();
        let asked = Instant::now();
        let exact = place(&mut sim, bid("99", "2"));
        // Sent unrounded, as `notional / price` is: the venue rests 0.012.
        let rounded = place(&mut sim, bid("98", "0.0123456"));
        let part = place(&mut sim, bid("97", "2"));
        let untouched = place(&mut sim, bid("96", "0.5"));
        sim.fill_resting(exact, Size(dec("2")));
        sim.fill_resting(rounded, Size(dec("0.012")));
        sim.fill_resting(part, Size(dec("1")));
        let _ = sim.reconcile_quotes_for(&symbol(), &[], asked);
        let resting: HashSet<QuoteId> = open(&mut sim).iter().map(|(id, ..)| *id).collect();
        assert_eq!(resting, HashSet::from([part, untouched]));
    }

    #[test]
    fn a_full_fill_told_twice_leaves_a_replacement_under_its_id() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "1"));
        sim.fill_resting(id, Size(dec("1")));
        sim.enqueue_place_with_id(bid("98", "1"), Timestamp(3), id);
        sim.drop_filled(id);
        assert_eq!(open(&mut sim), [(id, dec("98"), dec("1"))]);
        sim.fill_resting(id, Size(dec("1")));
        sim.drop_filled(id);
        assert!(open(&mut sim).is_empty());
    }

    #[test]
    fn partial_fills_shrink_an_order_by_their_sum() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "10"));
        assert_eq!(open(&mut sim)[0].2, dec("10"));
        sim.fill_resting(id, Size(dec("3")));
        sim.fill_resting(id, Size(dec("4")));
        // An order the mirror does not know.
        sim.fill_resting(QuoteId::new(), Size(dec("1")));
        assert_eq!(open(&mut sim), [(id, dec("99"), dec("3"))]);
        assert_eq!(sim.committed_notional_by_side(&symbol()).0, dec("297"));
    }

    /// What has filled of `id`, as the mirror tells it.
    fn heard(sim: &FillSim, id: QuoteId) -> Option<Decimal> {
        sim.heard_filled(id).map(|size| size.0)
    }

    #[test]
    fn what_filled_of_an_order_is_summed_across_its_replaces() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "10"));
        assert_eq!(heard(&sim, id), Some(dec("0")));
        sim.fill_resting(id, Size(dec("3")));
        sim.enqueue_place_with_id(bid("98", "10"), Timestamp(3), id);
        assert_eq!(heard(&sim, id), Some(dec("3")));
        sim.fill_resting(id, Size(dec("2")));
        sim.enqueue_place_with_id(bid("97", "4"), Timestamp(4), id);
        sim.fill_resting(id, Size(dec("1")));
        assert_eq!(heard(&sim, id), Some(dec("6")));
        assert_eq!(open(&mut sim), [(id, dec("97"), dec("3"))]);
        // The venue counts the order's size from its start: 6 and 3 left.
        list(&mut sim, &[(id, "97", "3")]);
        assert_eq!(heard(&sim, id), Some(dec("6")));
        // One that is gone, then sent again under its id, has had none.
        sim.drop_quote(id);
        assert_eq!(heard(&sim, id), None);
        sim.enqueue_place_with_id(bid("96", "1"), Timestamp(5), id);
        assert_eq!(heard(&sim, id), Some(dec("0")));
    }

    #[test]
    fn what_filled_is_not_told_where_fills_may_be_missing() {
        // An order a listing told of, as after a restart.
        let mut sim = mirror();
        let imported = QuoteId::new();
        list(&mut sim, &[(imported, "99", "2")]);
        // One a fill may not have been passed on for, and all of a symbol.
        let lost = place(&mut sim, bid("98", "1"));
        sim.forget_filled(lost);
        for id in [imported, lost] {
            assert_eq!(heard(&sim, id), None);
            sim.fill_resting(id, Size(dec("0.5")));
            sim.enqueue_place_with_id(bid("97", "1"), Timestamp(3), id);
            assert_eq!(heard(&sim, id), None);
        }
        let other = place(&mut sim, bid("96", "1"));
        sim.forget_filled_for(&symbol());
        assert_eq!(heard(&sim, other), None);
    }

    /// A listing ahead of the stream, or a size the venue rounded, says nothing
    /// against the fills: the position is as far along as they are.
    #[test]
    fn a_listing_that_disagrees_leaves_what_filled_as_heard() {
        let mut sim = mirror();
        let ahead = place(&mut sim, bid("99", "10"));
        let rounded = place(&mut sim, bid("98", "0.0123456"));
        list(&mut sim, &[(ahead, "99", "6"), (rounded, "98", "0.012")]);
        assert_eq!(heard(&sim, ahead), Some(dec("0")));
        assert_eq!(heard(&sim, rounded), Some(dec("0")));
        // The fill the listing had arrives.
        sim.fill_resting(ahead, Size(dec("4")));
        sim.fill_resting(rounded, Size(dec("0.004")));
        sim.enqueue_place_with_id(bid("97", "6"), Timestamp(3), ahead);
        sim.enqueue_place_with_id(bid("96", "0.008"), Timestamp(3), rounded);
        assert_eq!(heard(&sim, ahead), Some(dec("4")));
        assert_eq!(heard(&sim, rounded), Some(dec("0.004")));
    }

    #[test]
    fn a_partial_fill_never_removes_an_order() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "1"));
        // The venue holds more than was sent: it says the order still rests.
        sim.fill_resting(id, Size(dec("1")));
        assert_eq!(open(&mut sim), [(id, dec("99"), dec("1"))]);
    }

    #[test]
    fn a_fill_the_listing_already_has_is_not_taken_off_twice() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "10"));
        list(&mut sim, &[(id, "99", "7")]);
        sim.fill_resting(id, Size(dec("3")));
        assert_eq!(open(&mut sim)[0].2, dec("7"));
        list(&mut sim, &[(id, "99", "5")]);
        sim.fill_resting(id, Size(dec("2")));
        assert_eq!(open(&mut sim)[0].2, dec("5"));
    }

    #[test]
    fn fills_go_on_counting_after_a_listing_that_agrees() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "10"));
        sim.fill_resting(id, Size(dec("3")));
        list(&mut sim, &[(id, "99", "7")]);
        sim.fill_resting(id, Size(dec("2")));
        assert_eq!(open(&mut sim)[0].2, dec("5"));
    }

    #[test]
    fn an_order_listed_bigger_than_sent_is_counted_by_the_listing() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99", "1"));
        list(&mut sim, &[(id, "99", "1.5")]);
        sim.fill_resting(id, Size(dec("0.2")));
        assert_eq!(open(&mut sim)[0].2, dec("1.5"));
    }

    #[test]
    fn an_order_only_the_listing_told_of_is_counted_by_it() {
        let mut sim = mirror();
        let id = QuoteId::new();
        list(&mut sim, &[(id, "99", "2")]);
        sim.fill_resting(id, Size(dec("1")));
        assert_eq!(open(&mut sim), [(id, dec("99"), dec("2"))]);
        list(&mut sim, &[(id, "98", "1")]);
        assert_eq!(open(&mut sim), [(id, dec("98"), dec("1"))]);
    }

    #[test]
    fn a_reprice_is_taken_and_the_venues_rounding_is_not() {
        let mut sim = mirror();
        let id = place(&mut sim, bid("99.004", "1"));
        for _ in 0..2 {
            list(&mut sim, &[(id, "99.00", "1")]);
            assert_eq!(open(&mut sim)[0].1, dec("99.004"));
        }
        list(&mut sim, &[(id, "97", "1")]);
        assert_eq!(open(&mut sim)[0].1, dec("97"));
    }

    #[test]
    fn only_the_latest_manager_orders_stay_marked() {
        let mut sim = mirror();
        let ids: Vec<QuoteId> = (0..=MANAGER_KEPT).map(|_| QuoteId::new()).collect();
        // One marked twice takes one place.
        for &id in ids.iter().chain(ids.last()) {
            sim.mark_manager(id);
        }
        assert!(!sim.is_manager(ids[0]));
        assert!(ids[1..].iter().all(|&id| sim.is_manager(id)));
    }

    #[test]
    fn a_manager_order_keeps_its_mark_while_it_rests_and_as_it_leaves() {
        let mut sim = mirror();
        let resting = place(&mut sim, bid("99", "1"));
        sim.mark_manager(resting);
        for _ in 0..=MANAGER_KEPT {
            sim.mark_manager(QuoteId::new());
        }
        assert!(sim.is_manager(resting), "it rests");
        // As where its cancel failed: out of the mirror, and owed.
        sim.drop_quote(resting);
        sim.mark_manager(QuoteId::new());
        assert!(sim.is_manager(resting), "it has only just left");
    }

    #[test]
    fn a_paper_sim_keeps_its_latency_and_gates() {
        let mut sim = sim();
        tick(&mut sim, 1);
        place(&mut sim, bid("102", "1"));
        let resting = place(&mut sim, bid("40", "1"));
        assert!(sim.all_live_quotes_for(&symbol()).is_empty());
        tick(&mut sim, 20_000_000);
        place(&mut sim, bid("39", "1"));
        tick(&mut sim, 40_000_000);
        assert_eq!(open(&mut sim), [(resting, dec("40"), dec("1"))]);
        assert_eq!(sim.drain_rejections().len(), 2);
    }
}
