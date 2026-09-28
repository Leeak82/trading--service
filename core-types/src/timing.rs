use crate::{book::BookSnapshot, numeric::Price};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventTiming {
    pub venue_event_timestamp_ms: Option<u64>,
    pub received_at_ms: u64,
    pub processed_at_ms: u64,
    pub internal_processing_us: u64,
    pub update_id: u64,
}

impl EventTiming {
    pub fn wall_transport_latency_ms(self) -> Option<i64> {
        self.venue_event_timestamp_ms
            .map(|venue_ms| self.received_at_ms as i128 - venue_ms as i128)
            .and_then(|delta| i64::try_from(delta).ok())
    }

    pub fn wall_ordering_valid(self) -> bool {
        self.received_at_ms <= self.processed_at_ms
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimedBookSnapshot {
    pub book: BookSnapshot,
    pub timing: EventTiming,
}

impl TimedBookSnapshot {
    pub fn update_id_matches(&self) -> bool {
        self.book.last_update_id == self.timing.update_id
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopOfBookSource {
    RestSnapshot,
    BookEvent,
    PriceChange,
    BestBidAsk,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimedTopOfBook {
    pub best_bid: Price,
    pub best_ask: Price,
    pub timing: EventTiming,
    pub venue_update_id: Option<String>,
    pub source: TopOfBookSource,
    pub requires_resync: bool,
}

impl TimedTopOfBook {
    pub fn is_valid(&self) -> bool {
        self.best_bid.raw() > 0
            && self.best_ask.raw() > 0
            && self.best_bid.raw() < self.best_ask.raw()
    }

    pub fn mid_price(&self) -> Option<Price> {
        if !self.is_valid() {
            return None;
        }
        Some(Price(
            self.best_bid.raw().saturating_add(self.best_ask.raw()) / 2,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_latency_uses_wall_clock_only() {
        let timing = EventTiming {
            venue_event_timestamp_ms: Some(100),
            received_at_ms: 125,
            processed_at_ms: 126,
            internal_processing_us: 900,
            update_id: 7,
        };
        assert_eq!(timing.wall_transport_latency_ms(), Some(25));
        assert!(timing.wall_ordering_valid());
    }

    #[test]
    fn timed_top_of_book_requires_uncrossed_positive_quotes() {
        let timing = EventTiming {
            venue_event_timestamp_ms: Some(100),
            received_at_ms: 101,
            processed_at_ms: 102,
            internal_processing_us: 10,
            update_id: 1,
        };
        let quote = TimedTopOfBook {
            best_bid: Price::from_f64(0.49),
            best_ask: Price::from_f64(0.51),
            timing,
            venue_update_id: Some("venue-id".to_string()),
            source: TopOfBookSource::PriceChange,
            requires_resync: false,
        };
        assert!(quote.is_valid());
        assert_eq!(quote.mid_price(), Some(Price::from_f64(0.50)));
    }

    #[test]
    fn missing_venue_timestamp_stays_unknown() {
        let timing = EventTiming {
            venue_event_timestamp_ms: None,
            received_at_ms: 125,
            processed_at_ms: 126,
            internal_processing_us: 10,
            update_id: 7,
        };
        assert_eq!(timing.wall_transport_latency_ms(), None);
    }
}
