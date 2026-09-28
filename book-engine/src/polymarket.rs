use crate::common::{BookState, LevelMap};
use core_types::{
    book::{BookLevel, BookSnapshot},
    error::BotError,
    numeric::{Price, Qty, Timestamp},
};
use tracing::warn;

#[derive(Debug, Clone)]
pub struct PolymarketBookEvent {
    pub side: PolymarketSide,
    pub price: Price,
    pub size: Qty,
}
#[derive(Debug, Clone)]
pub struct PolymarketPriceChange {
    pub side: PolymarketSide,
    pub price: Price,
    pub size: Qty,
}
#[derive(Debug, Clone)]
pub struct PolymarketBestBidAsk {
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,
}
#[derive(Debug, Clone)]
pub struct PolymarketTrade {
    pub price: Price,
    pub size: Qty,
    pub side: PolymarketSide,
    pub timestamp: Timestamp,
}
#[derive(Debug, Clone)]
pub struct PolymarketTickSize {
    pub new_tick_size: Price,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolymarketSide {
    Buy,
    Sell,
}

#[derive(Debug)]
pub struct PolymarketBook {
    bids: LevelMap,
    asks: LevelMap,
    state: BookState,
    last_message_at: Option<Timestamp>,
    stale_threshold_ms: u64,
    tick_size: Option<Price>,
    event_count: u64,
}

impl PolymarketBook {
    pub fn new(stale_threshold_ms: u64) -> Self {
        Self {
            bids: LevelMap::new(),
            asks: LevelMap::new(),
            state: BookState::Uninitialized,
            last_message_at: None,
            stale_threshold_ms,
            tick_size: None,
            event_count: 0,
        }
    }
    pub fn state(&self) -> BookState {
        self.state
    }
    pub fn is_valid(&self) -> bool {
        self.state.is_usable()
    }
    pub fn event_count(&self) -> u64 {
        self.event_count
    }
    pub fn tick_size(&self) -> Option<Price> {
        self.tick_size
    }

    pub fn apply_snapshot(&mut self, bids: &[BookLevel], asks: &[BookLevel]) {
        self.bids.load_snapshot(bids);
        self.asks.load_snapshot(asks);
        self.state = BookState::Synchronized;
        self.last_message_at = Some(Timestamp::now_ms());
        self.event_count += 1;
    }
    pub fn apply_book_event(&mut self, ev: &PolymarketBookEvent) -> Result<(), BotError> {
        self.require_valid()?;
        match ev.side {
            PolymarketSide::Buy => self.bids.apply(ev.price, ev.size),
            PolymarketSide::Sell => self.asks.apply(ev.price, ev.size),
        }
        self.touch();
        Ok(())
    }
    pub fn apply_price_change(&mut self, ev: &PolymarketPriceChange) -> Result<(), BotError> {
        self.require_valid()?;
        match ev.side {
            PolymarketSide::Buy => self.bids.apply(ev.price, ev.size),
            PolymarketSide::Sell => self.asks.apply(ev.price, ev.size),
        }
        self.touch();
        Ok(())
    }
    pub fn reconcile_reported_bbo(&mut self, ev: &PolymarketBestBidAsk) -> Result<(), BotError> {
        self.require_valid()?;
        if let Some(reported_bid) = ev.best_bid {
            self.bids.remove_above(reported_bid);
        }
        if let Some(reported_ask) = ev.best_ask {
            self.asks.remove_below(reported_ask);
        }
        self.apply_best_bid_ask(ev)
    }

    pub fn validate_reported_bbo(&mut self, ev: &PolymarketBestBidAsk) -> Result<(), BotError> {
        self.require_valid()?;
        if let Some(reported_bid) = ev.best_bid {
            if let Some(local_bid) = self.bids.best_descending() {
                if local_bid.price != reported_bid {
                    warn!(local=?local_bid.price, reported=?reported_bid, "best-bid mismatch");
                    self.invalidate();
                    return Err(BotError::BookInvalid);
                }
            }
        }
        if let Some(reported_ask) = ev.best_ask {
            if let Some(local_ask) = self.asks.best_ascending() {
                if local_ask.price != reported_ask {
                    warn!(local=?local_ask.price, reported=?reported_ask, "best-ask mismatch");
                    self.invalidate();
                    return Err(BotError::BookInvalid);
                }
            }
        }
        Ok(())
    }

    pub fn apply_best_bid_ask(&mut self, ev: &PolymarketBestBidAsk) -> Result<(), BotError> {
        self.require_valid()?;
        self.touch();
        self.validate_reported_bbo(ev)
    }
    pub fn record_trade(&mut self, _ev: &PolymarketTrade) -> Result<(), BotError> {
        self.require_valid()?;
        self.touch();
        Ok(())
    }
    pub fn apply_tick_size(&mut self, ev: &PolymarketTickSize) -> Result<(), BotError> {
        self.require_valid()?;
        self.tick_size = Some(ev.new_tick_size);
        self.touch();
        Ok(())
    }
    pub fn invalidate(&mut self) {
        self.state = BookState::Invalid;
        self.bids.clear();
        self.asks.clear();
    }
    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_message_at = None;
        self.event_count = 0;
        self.state = BookState::Uninitialized;
    }
    pub fn check_stale(&self) -> Result<(), BotError> {
        if let Some(t) = self.last_message_at {
            let e = t.elapsed_ms();
            if e > self.stale_threshold_ms {
                return Err(BotError::BookStale { last_update_ms: e });
            }
        }
        Ok(())
    }
    pub fn snapshot(&self) -> Result<BookSnapshot, BotError> {
        if !self.is_valid() {
            return Err(BotError::BookInvalid);
        }
        Ok(LevelMap::build_snapshot(
            &self.bids,
            &self.asks,
            self.event_count,
        ))
    }
    fn require_valid(&self) -> Result<(), BotError> {
        if self.state == BookState::Invalid {
            Err(BotError::BookInvalid)
        } else {
            Ok(())
        }
    }
    fn touch(&mut self) {
        self.last_message_at = Some(Timestamp::now_ms());
        self.event_count += 1;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn make_book() -> PolymarketBook {
        PolymarketBook::new(5_000)
    }
    fn snap_levels(prices: &[(f64, f64)]) -> Vec<BookLevel> {
        prices
            .iter()
            .map(|&(p, q)| BookLevel::new(Price::from_f64(p), Qty::from_f64(q)))
            .collect()
    }
    #[test]
    fn test_polymarket_book_parsing() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0), (0.64, 200.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        assert_eq!(book.state(), BookState::Synchronized);
        assert_eq!(
            book.snapshot().unwrap().bids[0].price,
            Price::from_f64(0.65)
        );
    }
    #[test]
    fn test_polymarket_price_change() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        book.apply_price_change(&PolymarketPriceChange {
            side: PolymarketSide::Buy,
            price: Price::from_f64(0.65),
            size: Qty::from_f64(120.0),
        })
        .unwrap();
        assert_eq!(book.snapshot().unwrap().bids[0].qty, Qty::from_f64(120.0));
    }
    #[test]
    fn test_polymarket_best_bid_ask_consistent() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        book.apply_best_bid_ask(&PolymarketBestBidAsk {
            best_bid: Some(Price::from_f64(0.65)),
            best_ask: Some(Price::from_f64(0.66)),
        })
        .unwrap();
        assert_eq!(book.state(), BookState::Synchronized);
    }
    #[test]
    fn test_polymarket_reconcile_reported_bbo_prunes_stale_better_levels() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.49, 10.0), (0.46, 20.0)]),
            &snap_levels(&[(0.50, 15.0), (0.53, 25.0)]),
        );
        book.reconcile_reported_bbo(&PolymarketBestBidAsk {
            best_bid: Some(Price::from_f64(0.46)),
            best_ask: Some(Price::from_f64(0.53)),
        })
        .unwrap();
        let snapshot = book.snapshot().unwrap();
        assert_eq!(snapshot.bids[0].price, Price::from_f64(0.46));
        assert_eq!(snapshot.asks[0].price, Price::from_f64(0.53));
    }

    #[test]
    fn test_polymarket_best_bid_ask_mismatch_invalidates() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        let err = book
            .apply_best_bid_ask(&PolymarketBestBidAsk {
                best_bid: Some(Price::from_f64(0.63)),
                best_ask: Some(Price::from_f64(0.66)),
            })
            .unwrap_err();
        assert_eq!(err, BotError::BookInvalid);
        assert_eq!(book.state(), BookState::Invalid);
    }
    #[test]
    fn test_polymarket_trade_parsing() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        let before = book.event_count();
        book.record_trade(&PolymarketTrade {
            price: Price::from_f64(0.66),
            size: Qty::from_f64(10.0),
            side: PolymarketSide::Buy,
            timestamp: Timestamp::now_ms(),
        })
        .unwrap();
        assert_eq!(book.event_count(), before + 1);
    }
    #[test]
    fn test_polymarket_tick_size() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        book.apply_tick_size(&PolymarketTickSize {
            new_tick_size: Price::from_f64(0.01),
        })
        .unwrap();
        assert_eq!(book.tick_size(), Some(Price::from_f64(0.01)));
    }
    #[test]
    fn test_polymarket_stale_detection() {
        let mut book = PolymarketBook::new(0);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(matches!(
            book.check_stale().unwrap_err(),
            BotError::BookStale { .. }
        ));
    }
    #[test]
    fn test_polymarket_book_invalidation() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        book.invalidate();
        assert_eq!(book.state(), BookState::Invalid);
        assert!(book.snapshot().is_err());
    }
}
