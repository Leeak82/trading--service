use crate::common::{BookState, LevelMap};
use core_types::{
    book::{BookLevel, BookSnapshot},
    error::BotError,
    numeric::{Price, Qty, Timestamp},
};
use tracing::warn;

const MAX_BUFFERED_DELTAS: usize = 10_000;

#[derive(Debug, Clone)]
pub struct BinanceDelta {
    pub first_update_id: u64,
    pub final_update_id: u64,
    pub bids: Vec<(Price, Qty)>,
    pub asks: Vec<(Price, Qty)>,
}

#[derive(Debug)]
pub struct BinanceBook {
    bids: LevelMap,
    asks: LevelMap,
    state: BookState,
    last_update_id: u64,
    last_message_at: Option<Timestamp>,
    buffer: Vec<BinanceDelta>,
    stale_threshold_ms: u64,
}

impl BinanceBook {
    pub fn new(stale_threshold_ms: u64) -> Self {
        Self {
            bids: LevelMap::new(),
            asks: LevelMap::new(),
            state: BookState::Uninitialized,
            last_update_id: 0,
            last_message_at: None,
            buffer: Vec::new(),
            stale_threshold_ms,
        }
    }
    pub fn state(&self) -> BookState {
        self.state
    }
    pub fn is_valid(&self) -> bool {
        self.state.is_usable()
    }
    pub fn last_update_id(&self) -> u64 {
        self.last_update_id
    }

    pub fn buffer_delta(&mut self, delta: BinanceDelta) -> Result<(), BotError> {
        if self.state != BookState::Uninitialized {
            return Ok(());
        }
        if self.buffer.len() >= MAX_BUFFERED_DELTAS {
            self.invalidate();
            return Err(BotError::Internal(
                "Binance snapshot delta buffer capacity exceeded".to_string(),
            ));
        }
        self.buffer.push(delta);
        Ok(())
    }

    pub fn apply_snapshot(
        &mut self,
        bids: &[BookLevel],
        asks: &[BookLevel],
        last_update_id: u64,
    ) -> Result<(), BotError> {
        self.bids.load_snapshot(bids);
        self.asks.load_snapshot(asks);
        self.last_update_id = last_update_id;
        self.state = BookState::Synchronized;
        self.last_message_at = Some(Timestamp::now_ms());

        let buffered = std::mem::take(&mut self.buffer);
        for delta in buffered {
            if delta.final_update_id <= self.last_update_id {
                continue;
            }
            let expected = self.last_update_id.saturating_add(1);
            if delta.first_update_id > expected {
                warn!(
                    "snapshot gap: expected update covering {} but got U={} u={}",
                    expected, delta.first_update_id, delta.final_update_id
                );
                let err = if self.last_update_id == last_update_id {
                    BotError::SnapshotMismatch {
                        first: delta.first_update_id,
                        last: delta.final_update_id,
                        snap: last_update_id,
                    }
                } else {
                    BotError::BookGap {
                        expected,
                        got: delta.first_update_id,
                    }
                };
                self.invalidate();
                return Err(err);
            }
            if delta.final_update_id < expected {
                continue;
            }
            self.apply_delta_internal(&delta)?;
        }
        Ok(())
    }

    pub fn apply_delta(&mut self, delta: BinanceDelta) -> Result<(), BotError> {
        if self.state == BookState::Invalid {
            return Err(BotError::BookInvalid);
        }
        if self.state == BookState::Uninitialized {
            return self.buffer_delta(delta);
        }
        if delta.final_update_id <= self.last_update_id {
            return Ok(());
        }

        let expected = self.last_update_id.saturating_add(1);
        if delta.first_update_id > expected {
            warn!(
                "gap detected: expected update covering {} but got U={} u={}",
                expected, delta.first_update_id, delta.final_update_id
            );
            self.invalidate();
            return Err(BotError::BookGap {
                expected,
                got: delta.first_update_id,
            });
        }
        if delta.final_update_id < expected {
            return Ok(());
        }

        self.apply_delta_internal(&delta)
    }

    fn apply_delta_internal(&mut self, delta: &BinanceDelta) -> Result<(), BotError> {
        for &(price, qty) in &delta.bids {
            self.bids.apply(price, qty);
        }
        for &(price, qty) in &delta.asks {
            self.asks.apply(price, qty);
        }
        self.last_update_id = delta.final_update_id;
        self.last_message_at = Some(Timestamp::now_ms());
        Ok(())
    }

    pub fn invalidate(&mut self) {
        self.state = BookState::Invalid;
        self.bids.clear();
        self.asks.clear();
        self.buffer.clear();
    }

    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.buffer.clear();
        self.last_update_id = 0;
        self.last_message_at = None;
        self.state = BookState::Uninitialized;
    }

    pub fn check_stale(&self) -> Result<(), BotError> {
        if let Some(t) = self.last_message_at {
            let elapsed = t.elapsed_ms();
            if elapsed > self.stale_threshold_ms {
                return Err(BotError::BookStale {
                    last_update_ms: elapsed,
                });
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
            self.last_update_id,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn make_book() -> BinanceBook {
        BinanceBook::new(5_000)
    }
    fn snap_levels(prices: &[(f64, f64)]) -> Vec<BookLevel> {
        prices
            .iter()
            .map(|&(p, q)| BookLevel::new(Price::from_f64(p), Qty::from_f64(q)))
            .collect()
    }
    fn delta(first: u64, last: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BinanceDelta {
        BinanceDelta {
            first_update_id: first,
            final_update_id: last,
            bids: bids
                .iter()
                .map(|&(p, q)| (Price::from_f64(p), Qty::from_f64(q)))
                .collect(),
            asks: asks
                .iter()
                .map(|&(p, q)| (Price::from_f64(p), Qty::from_f64(q)))
                .collect(),
        }
    }
    #[test]
    fn test_snapshot_sync() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0), (0.64, 200.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        assert_eq!(book.state(), BookState::Synchronized);
        assert_eq!(book.last_update_id(), 1000);
    }
    #[test]
    fn test_buffered_delta_application() {
        let mut book = make_book();
        book.buffer_delta(delta(999, 1001, &[(0.65, 110.0)], &[]))
            .unwrap();
        book.buffer_delta(delta(1002, 1002, &[], &[(0.66, 160.0)]))
            .unwrap();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1001,
        )
        .unwrap();
        assert_eq!(book.last_update_id(), 1002);
        assert_eq!(book.snapshot().unwrap().asks[0].qty, Qty::from_f64(160.0));
    }
    #[test]
    fn test_obsolete_update_rejection() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        book.apply_delta(delta(1001, 1001, &[(0.65, 120.0)], &[]))
            .unwrap();
        book.apply_delta(delta(999, 1000, &[(0.65, 999.0)], &[]))
            .unwrap();
        assert_eq!(book.snapshot().unwrap().bids[0].qty, Qty::from_f64(120.0));
    }
    #[test]
    fn test_overlapping_bridge_update_is_accepted() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        book.apply_delta(delta(999, 1001, &[(0.65, 120.0)], &[]))
            .unwrap();
        assert_eq!(book.last_update_id(), 1001);
        assert_eq!(book.snapshot().unwrap().bids[0].qty, Qty::from_f64(120.0));
    }

    #[test]
    fn test_buffered_gap_after_bridge_invalidates() {
        let mut book = make_book();
        book.buffer_delta(delta(999, 1001, &[], &[])).unwrap();
        book.buffer_delta(delta(1003, 1003, &[], &[])).unwrap();
        let err = book
            .apply_snapshot(
                &snap_levels(&[(0.65, 100.0)]),
                &snap_levels(&[(0.66, 150.0)]),
                1000,
            )
            .unwrap_err();
        assert!(matches!(
            err,
            BotError::BookGap {
                expected: 1002,
                got: 1003
            }
        ));
        assert_eq!(book.state(), BookState::Invalid);
    }

    #[test]
    fn test_gap_detection() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        book.apply_delta(delta(1001, 1001, &[], &[])).unwrap();
        let err = book.apply_delta(delta(1003, 1003, &[], &[])).unwrap_err();
        assert!(matches!(
            err,
            BotError::BookGap {
                expected: 1002,
                got: 1003
            }
        ));
        assert_eq!(book.state(), BookState::Invalid);
    }
    #[test]
    fn test_gap_recovery() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        let _ = book.apply_delta(delta(1003, 1003, &[], &[]));
        book.reset();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 200.0)]),
            &snap_levels(&[(0.66, 250.0)]),
            2000,
        )
        .unwrap();
        assert_eq!(book.state(), BookState::Synchronized);
    }
    #[test]
    fn test_stale_detection() {
        let mut book = BinanceBook::new(0);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(matches!(
            book.check_stale().unwrap_err(),
            BotError::BookStale { .. }
        ));
    }
    #[test]
    fn test_book_invalidation() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        book.invalidate();
        assert_eq!(book.state(), BookState::Invalid);
        assert_eq!(book.snapshot().unwrap_err(), BotError::BookInvalid);
        assert_eq!(
            book.apply_delta(delta(1001, 1001, &[], &[])).unwrap_err(),
            BotError::BookInvalid
        );
    }
    #[test]
    fn test_synchronized_recovery() {
        let mut book = make_book();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
            1000,
        )
        .unwrap();
        book.apply_delta(delta(1001, 1001, &[(0.65, 110.0)], &[]))
            .unwrap();
        book.invalidate();
        book.reset();
        book.apply_snapshot(
            &snap_levels(&[(0.65, 200.0), (0.64, 50.0)]),
            &snap_levels(&[(0.66, 250.0)]),
            2000,
        )
        .unwrap();
        book.apply_delta(delta(2001, 2001, &[(0.64, 0.0)], &[]))
            .unwrap();
        assert_eq!(book.snapshot().unwrap().bids.len(), 1);
    }
}
