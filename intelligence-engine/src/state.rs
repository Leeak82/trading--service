use crate::economics::FeeSchedule;
use core_types::{
    book::BookSnapshot,
    feed::FeedStatus,
    numeric::{Price, Qty, Timestamp},
    order::{MarketId, TokenId},
};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum StateError {
    #[error("book has no bid or ask")]
    MissingTopOfBook,
    #[error("book is crossed or invalid")]
    InvalidTopOfBook,
    #[error("price must be positive")]
    NonPositivePrice,
    #[error("feed is not usable")]
    FeedUnusable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReferenceState {
    pub symbol: String,
    pub timestamp: Timestamp,
    pub bid: Price,
    pub ask: Price,
    pub mid: Price,
    pub spread: Price,
    pub recent_return_ppm: i64,
    pub volatility_ppm: u64,
    pub feed_status: FeedStatus,
    pub book_valid: bool,
}

impl ReferenceState {
    pub fn from_book(
        symbol: impl Into<String>,
        book: &BookSnapshot,
        feed_status: FeedStatus,
        recent_return_ppm: i64,
        volatility_ppm: u64,
    ) -> Result<Self, StateError> {
        let bid = book.best_bid().ok_or(StateError::MissingTopOfBook)?.price;
        let ask = book.best_ask().ok_or(StateError::MissingTopOfBook)?.price;
        if !bid.is_positive() || !ask.is_positive() {
            return Err(StateError::NonPositivePrice);
        }
        if ask < bid {
            return Err(StateError::InvalidTopOfBook);
        }
        Ok(Self {
            symbol: symbol.into(),
            timestamp: Timestamp(book.captured_at_ms),
            bid,
            ask,
            mid: Price((bid.raw() + ask.raw()) / 2),
            spread: Price(ask.raw() - bid.raw()),
            recent_return_ppm,
            volatility_ppm,
            feed_status,
            book_valid: true,
        })
    }

    pub fn age_ms(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.timestamp.as_ms())
    }

    pub fn is_usable_at(&self, now_ms: u64, max_age_ms: u64) -> bool {
        self.book_valid && self.feed_status.is_usable() && self.age_ms(now_ms) <= max_age_ms
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolymarketState {
    pub market_id: MarketId,
    pub token_id: TokenId,
    pub timestamp: Timestamp,
    pub bid: Price,
    pub ask: Price,
    pub mid: Price,
    pub spread: Price,
    pub tick_size: Option<Price>,
    pub bid_depth: Qty,
    pub ask_depth: Qty,
    pub feed_status: FeedStatus,
    pub book_valid: bool,
    pub fee_schedule: FeeSchedule,
    pub book: BookSnapshot,
}

impl PolymarketState {
    pub fn from_book(
        market_id: MarketId,
        token_id: TokenId,
        book: BookSnapshot,
        feed_status: FeedStatus,
        tick_size: Option<Price>,
        fee_schedule: FeeSchedule,
    ) -> Result<Self, StateError> {
        let bid = book.best_bid().ok_or(StateError::MissingTopOfBook)?.price;
        let ask = book.best_ask().ok_or(StateError::MissingTopOfBook)?.price;
        if !bid.is_positive() || !ask.is_positive() {
            return Err(StateError::NonPositivePrice);
        }
        if ask < bid {
            return Err(StateError::InvalidTopOfBook);
        }
        let bid_depth = Qty(book
            .bids
            .iter()
            .filter(|l| l.price.raw() > 0 && l.qty.raw() > 0)
            .map(|l| l.qty.raw())
            .sum());
        let ask_depth = Qty(book
            .asks
            .iter()
            .filter(|l| l.price.raw() > 0 && l.qty.raw() > 0)
            .map(|l| l.qty.raw())
            .sum());
        Ok(Self {
            market_id,
            token_id,
            timestamp: Timestamp(book.captured_at_ms),
            bid,
            ask,
            mid: Price((bid.raw() + ask.raw()) / 2),
            spread: Price(ask.raw() - bid.raw()),
            tick_size,
            bid_depth,
            ask_depth,
            feed_status,
            book_valid: true,
            fee_schedule,
            book,
        })
    }

    pub fn age_ms(&self, now_ms: u64) -> u64 {
        now_ms.saturating_sub(self.timestamp.as_ms())
    }

    pub fn is_usable_at(&self, now_ms: u64, max_age_ms: u64) -> bool {
        self.book_valid && self.feed_status.is_usable() && self.age_ms(now_ms) <= max_age_ms
    }
}

#[derive(Debug, Clone)]
pub struct ReferenceTracker {
    capacity: usize,
    mids: VecDeque<Price>,
}

impl ReferenceTracker {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(2),
            mids: VecDeque::new(),
        }
    }

    pub fn observe(
        &mut self,
        symbol: impl Into<String>,
        book: &BookSnapshot,
        feed_status: FeedStatus,
    ) -> Result<ReferenceState, StateError> {
        if !feed_status.is_usable() {
            return Err(StateError::FeedUnusable);
        }
        let bid = book.best_bid().ok_or(StateError::MissingTopOfBook)?.price;
        let ask = book.best_ask().ok_or(StateError::MissingTopOfBook)?.price;
        if !bid.is_positive() || !ask.is_positive() {
            return Err(StateError::NonPositivePrice);
        }
        if ask < bid {
            return Err(StateError::InvalidTopOfBook);
        }
        let mid = Price((bid.raw() + ask.raw()) / 2);
        if self.mids.len() == self.capacity {
            self.mids.pop_front();
        }
        self.mids.push_back(mid);

        let recent_return_ppm = if self.mids.len() >= 2 {
            let first = self.mids.front().unwrap().raw() as i128;
            let last = self.mids.back().unwrap().raw() as i128;
            ((last - first) * 1_000_000_i128 / first) as i64
        } else {
            0
        };

        let mut sum_abs_ppm = 0_u128;
        let mut pairs = 0_u128;
        for (a, b) in self.mids.iter().zip(self.mids.iter().skip(1)) {
            if a.raw() > 0 {
                let delta = (b.raw() as i128 - a.raw() as i128).unsigned_abs();
                sum_abs_ppm += delta * 1_000_000_u128 / a.raw() as u128;
                pairs += 1;
            }
        }
        let volatility_ppm = sum_abs_ppm.checked_div(pairs).unwrap_or(0) as u64;
        ReferenceState::from_book(symbol, book, feed_status, recent_return_ppm, volatility_ppm)
    }
}

#[cfg(test)]
mod tracker_tests {
    use super::*;
    use core_types::{book::BookLevel, numeric::Qty};

    fn book(mid: f64, ts: u64) -> BookSnapshot {
        BookSnapshot {
            bids: vec![BookLevel::new(
                Price::from_f64(mid - 0.5),
                Qty::from_f64(1.0),
            )],
            asks: vec![BookLevel::new(
                Price::from_f64(mid + 0.5),
                Qty::from_f64(1.0),
            )],
            last_update_id: ts,
            captured_at_ms: ts,
        }
    }

    #[test]
    fn tracker_derives_return_and_volatility() {
        let mut t = ReferenceTracker::new(4);
        let first = t
            .observe("BTCUSDT", &book(100.0, 1), FeedStatus::Live)
            .unwrap();
        assert_eq!(first.recent_return_ppm, 0);
        let second = t
            .observe("BTCUSDT", &book(101.0, 2), FeedStatus::Live)
            .unwrap();
        assert_eq!(second.recent_return_ppm, 10_000);
        assert_eq!(second.volatility_ppm, 10_000);
        assert_eq!(second.age_ms(12), 10);
    }

    #[test]
    fn unusable_reference_does_not_contaminate_history() {
        let mut t = ReferenceTracker::new(4);
        assert!(matches!(
            t.observe("BTCUSDT", &book(100.0, 1), FeedStatus::Stale),
            Err(StateError::FeedUnusable)
        ));
        let live = t
            .observe("BTCUSDT", &book(101.0, 2), FeedStatus::Live)
            .unwrap();
        assert_eq!(live.recent_return_ppm, 0);
        assert_eq!(live.volatility_ppm, 0);
    }

    #[test]
    fn polymarket_state_exposes_usable_depth_and_age() {
        let b = BookSnapshot {
            bids: vec![BookLevel::new(Price::from_f64(0.49), Qty::from_f64(2.0))],
            asks: vec![
                BookLevel::new(Price::from_f64(0.51), Qty::from_f64(3.0)),
                BookLevel::new(Price::from_f64(0.52), Qty::from_f64(4.0)),
            ],
            last_update_id: 1,
            captured_at_ms: 100,
        };
        let s = PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            b,
            FeedStatus::Live,
            Some(Price::from_f64(0.01)),
            FeeSchedule::fee_free(),
        )
        .unwrap();
        assert_eq!(s.bid_depth, Qty::from_f64(2.0));
        assert_eq!(s.ask_depth, Qty::from_f64(7.0));
        assert_eq!(s.age_ms(125), 25);
    }
}
