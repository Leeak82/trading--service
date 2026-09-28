use crate::schema::{ReactionDirection, ReactionMeasurement, ReferenceDirection};
use core_types::{numeric::Price, TimedBookSnapshot, TimedTopOfBook, TopOfBookSource};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DetectorError {
    #[error("timed snapshot update id mismatch")]
    UpdateIdMismatch,
    #[error("book has no usable midpoint")]
    MissingMidpoint,
    #[error("duplicate update")]
    DuplicateUpdate,
    #[error("out-of-order update")]
    OutOfOrderUpdate,
    #[error("invalid timestamp ordering")]
    InvalidTimestampOrdering,
    #[error("missing venue timestamp")]
    MissingVenueTimestamp,
    #[error("missing venue update id")]
    MissingVenueUpdateId,
    #[error("top of book requires resync")]
    ResyncRequired,
    #[error("invalid top of book")]
    InvalidTopOfBook,
    #[error("non-positive reference midpoint")]
    NonPositiveMidpoint,
}

#[derive(Debug, Clone)]
pub struct ReferenceMove {
    pub direction: ReferenceDirection,
    pub move_ppm: i64,
    pub source: TimedBookSnapshot,
}

#[derive(Debug, Clone)]
pub struct ReferenceMoveDetector {
    threshold_ppm: u64,
    min_separation_ms: u64,
    anchor_mid: Option<Price>,
    last_update_id: Option<u64>,
    last_event_received_ms: Option<u64>,
}

impl ReferenceMoveDetector {
    pub fn new(threshold_ppm: u64, min_separation_ms: u64) -> Self {
        Self {
            threshold_ppm: threshold_ppm.max(1),
            min_separation_ms,
            anchor_mid: None,
            last_update_id: None,
            last_event_received_ms: None,
        }
    }

    pub fn observe(
        &mut self,
        snapshot: &TimedBookSnapshot,
    ) -> Result<Option<ReferenceMove>, DetectorError> {
        if !snapshot.update_id_matches() {
            return Err(DetectorError::UpdateIdMismatch);
        }
        if snapshot.timing.venue_event_timestamp_ms.is_none() {
            return Err(DetectorError::MissingVenueTimestamp);
        }
        if let Some(last) = self.last_update_id {
            if snapshot.book.last_update_id == last {
                return Err(DetectorError::DuplicateUpdate);
            }
            if snapshot.book.last_update_id < last {
                return Err(DetectorError::OutOfOrderUpdate);
            }
        }
        self.last_update_id = Some(snapshot.book.last_update_id);

        let mid = snapshot
            .book
            .mid_price()
            .ok_or(DetectorError::MissingMidpoint)?;
        if mid.raw() <= 0 {
            return Err(DetectorError::NonPositiveMidpoint);
        }
        let Some(anchor) = self.anchor_mid else {
            self.anchor_mid = Some(mid);
            return Ok(None);
        };
        let delta = mid.raw() as i128 - anchor.raw() as i128;
        let ppm = delta
            .saturating_mul(1_000_000)
            .checked_div(anchor.raw() as i128)
            .unwrap_or(0);
        let ppm_i64 = i64::try_from(ppm).unwrap_or_else(|_| {
            if ppm.is_negative() {
                i64::MIN
            } else {
                i64::MAX
            }
        });
        if ppm_i64.unsigned_abs() < self.threshold_ppm {
            return Ok(None);
        }

        let received_ms = snapshot.timing.received_at_ms;
        if self
            .last_event_received_ms
            .is_some_and(|last| received_ms.saturating_sub(last) < self.min_separation_ms)
        {
            return Ok(None);
        }

        let direction = if ppm_i64 > 0 {
            ReferenceDirection::Up
        } else {
            ReferenceDirection::Down
        };
        self.anchor_mid = Some(mid);
        self.last_event_received_ms = Some(received_ms);
        Ok(Some(ReferenceMove {
            direction,
            move_ppm: ppm_i64,
            source: snapshot.clone(),
        }))
    }
}

fn quote_has_required_venue_identity(quote: &TimedTopOfBook) -> bool {
    quote.source == TopOfBookSource::BestBidAsk || quote.venue_update_id.is_some()
}

#[derive(Debug, Clone)]
pub struct ReactionDetector {
    reference_received_ms: u64,
    reference_venue_ms: Option<u64>,
    baseline_update_id: u64,
    baseline_received_ms: u64,
    baseline_venue_ms: u64,
    baseline_mid: Price,
    min_move_raw: i64,
    max_horizon_us: u64,
}

impl ReactionDetector {
    pub fn new(
        reference: &TimedBookSnapshot,
        baseline_market: &TimedTopOfBook,
        min_move_raw: i64,
        max_horizon_ms: u64,
    ) -> Result<Self, DetectorError> {
        if !reference.update_id_matches() {
            return Err(DetectorError::UpdateIdMismatch);
        }
        if reference.timing.venue_event_timestamp_ms.is_none()
            || baseline_market.timing.venue_event_timestamp_ms.is_none()
        {
            return Err(DetectorError::MissingVenueTimestamp);
        }
        if !quote_has_required_venue_identity(baseline_market) {
            return Err(DetectorError::MissingVenueUpdateId);
        }
        if baseline_market.requires_resync
            || baseline_market.source == TopOfBookSource::RestSnapshot
        {
            return Err(DetectorError::ResyncRequired);
        }
        let baseline_mid = baseline_market
            .mid_price()
            .ok_or(DetectorError::InvalidTopOfBook)?;
        let baseline_venue_ms = baseline_market
            .timing
            .venue_event_timestamp_ms
            .ok_or(DetectorError::MissingVenueTimestamp)?;
        Ok(Self {
            reference_received_ms: reference.timing.received_at_ms,
            reference_venue_ms: reference.timing.venue_event_timestamp_ms,
            baseline_update_id: baseline_market.timing.update_id,
            baseline_received_ms: baseline_market.timing.received_at_ms,
            baseline_venue_ms,
            baseline_mid,
            min_move_raw: min_move_raw.max(1),
            max_horizon_us: max_horizon_ms.saturating_mul(1_000),
        })
    }

    pub fn timed_out(&self, elapsed_us: u64) -> bool {
        elapsed_us >= self.max_horizon_us
    }

    pub fn observe(
        &self,
        elapsed_us: u64,
        snapshot: &TimedTopOfBook,
    ) -> Result<Option<ReactionMeasurement>, DetectorError> {
        if snapshot.requires_resync || snapshot.source == TopOfBookSource::RestSnapshot {
            return Err(DetectorError::ResyncRequired);
        }
        let venue_timestamp_ms = snapshot
            .timing
            .venue_event_timestamp_ms
            .ok_or(DetectorError::MissingVenueTimestamp)?;
        if snapshot.timing.received_at_ms < self.reference_received_ms
            || snapshot.timing.received_at_ms < self.baseline_received_ms
            || venue_timestamp_ms < self.baseline_venue_ms
        {
            return Err(DetectorError::InvalidTimestampOrdering);
        }
        if !quote_has_required_venue_identity(snapshot) {
            return Err(DetectorError::MissingVenueUpdateId);
        }
        if snapshot.timing.update_id == self.baseline_update_id {
            return Err(DetectorError::DuplicateUpdate);
        }
        if snapshot.timing.update_id < self.baseline_update_id {
            return Err(DetectorError::OutOfOrderUpdate);
        }
        let mid = snapshot
            .mid_price()
            .ok_or(DetectorError::InvalidTopOfBook)?;
        let delta = mid.raw() - self.baseline_mid.raw();
        if delta.unsigned_abs() < self.min_move_raw as u64 {
            return Ok(None);
        }
        let direction = if delta > 0 {
            ReactionDirection::Up
        } else {
            ReactionDirection::Down
        };
        let local_receive_lag_ms = snapshot
            .timing
            .received_at_ms
            .saturating_sub(self.reference_received_ms);
        let monotonic_ms = i64::try_from(elapsed_us / 1_000).unwrap_or(i64::MAX);
        let wall_ms = i64::try_from(local_receive_lag_ms).unwrap_or(i64::MAX);
        let venue_timestamp_delta_ms = self
            .reference_venue_ms
            .zip(snapshot.timing.venue_event_timestamp_ms)
            .and_then(|(reference, market)| i64::try_from(market as i128 - reference as i128).ok());
        Ok(Some(ReactionMeasurement {
            direction,
            polymarket_quote: snapshot.clone(),
            local_receive_lag_ms,
            monotonic_lag_us: elapsed_us,
            venue_timestamp_delta_ms,
            wall_vs_monotonic_disagreement_ms: wall_ms.saturating_sub(monotonic_ms),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::{
        book::{BookLevel, BookSnapshot},
        numeric::Qty,
        EventTiming,
    };

    fn timed(update: u64, mid: f64, received_ms: u64) -> TimedBookSnapshot {
        TimedBookSnapshot {
            book: BookSnapshot {
                bids: vec![BookLevel::new(
                    Price::from_f64(mid - 0.005),
                    Qty::from_f64(10.0),
                )],
                asks: vec![BookLevel::new(
                    Price::from_f64(mid + 0.005),
                    Qty::from_f64(10.0),
                )],
                last_update_id: update,
                captured_at_ms: received_ms,
            },
            timing: EventTiming {
                venue_event_timestamp_ms: Some(received_ms.saturating_sub(2)),
                received_at_ms: received_ms,
                processed_at_ms: received_ms,
                internal_processing_us: 10,
                update_id: update,
            },
        }
    }

    fn timed_quote(update: u64, mid: f64, received_ms: u64) -> TimedTopOfBook {
        TimedTopOfBook {
            best_bid: Price::from_f64(mid - 0.005),
            best_ask: Price::from_f64(mid + 0.005),
            timing: EventTiming {
                venue_event_timestamp_ms: Some(received_ms.saturating_sub(2)),
                received_at_ms: received_ms,
                processed_at_ms: received_ms,
                internal_processing_us: 10,
                update_id: update,
            },
            venue_update_id: Some(format!("hash-{update}")),
            source: TopOfBookSource::PriceChange,
            requires_resync: false,
        }
    }

    fn timed_bba(update: u64, mid: f64, received_ms: u64) -> TimedTopOfBook {
        let mut quote = timed_quote(update, mid, received_ms);
        quote.venue_update_id = None;
        quote.source = TopOfBookSource::BestBidAsk;
        quote
    }

    #[test]
    fn detects_upward_and_downward_reference_moves() {
        let mut up = ReferenceMoveDetector::new(100, 0);
        assert!(up.observe(&timed(1, 100.0, 1)).unwrap().is_none());
        let event = up.observe(&timed(2, 100.02, 2)).unwrap().unwrap();
        assert_eq!(event.direction, ReferenceDirection::Up);

        let mut down = ReferenceMoveDetector::new(100, 0);
        down.observe(&timed(1, 100.0, 1)).unwrap();
        let event = down.observe(&timed(2, 99.98, 2)).unwrap().unwrap();
        assert_eq!(event.direction, ReferenceDirection::Down);
    }

    #[test]
    fn ignores_small_move_and_debounces_cluster() {
        let mut detector = ReferenceMoveDetector::new(100, 100);
        detector.observe(&timed(1, 100.0, 1_000)).unwrap();
        assert!(detector
            .observe(&timed(2, 100.005, 1_010))
            .unwrap()
            .is_none());
        assert!(detector
            .observe(&timed(3, 100.02, 1_020))
            .unwrap()
            .is_some());
        assert!(detector
            .observe(&timed(4, 100.04, 1_030))
            .unwrap()
            .is_none());
    }

    #[test]
    fn reaction_requires_material_reprice() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_quote(20, 0.50, 1_001);
        let detector =
            ReactionDetector::new(&reference, &baseline, Price::from_f64(0.01).raw(), 5_000)
                .unwrap();
        assert!(detector
            .observe(100_000, &timed_quote(21, 0.505, 1_100))
            .unwrap()
            .is_none());
        let reaction = detector
            .observe(250_000, &timed_quote(22, 0.515, 1_250))
            .unwrap()
            .unwrap();
        assert_eq!(reaction.direction, ReactionDirection::Up);
        assert_eq!(reaction.monotonic_lag_us, 250_000);
        assert_eq!(
            reaction.polymarket_quote.venue_update_id.as_deref(),
            Some("hash-22")
        );
    }

    #[test]
    fn duplicate_and_out_of_order_updates_are_rejected() {
        let mut detector = ReferenceMoveDetector::new(100, 0);
        detector.observe(&timed(2, 100.0, 1)).unwrap();
        assert_eq!(
            detector.observe(&timed(2, 100.1, 2)).unwrap_err(),
            DetectorError::DuplicateUpdate
        );
        assert_eq!(
            detector.observe(&timed(1, 100.1, 3)).unwrap_err(),
            DetectorError::OutOfOrderUpdate
        );
    }

    #[test]
    fn reference_without_venue_timestamp_is_rejected() {
        let mut snapshot = timed(1, 100.0, 1_000);
        snapshot.timing.venue_event_timestamp_ms = None;
        let mut detector = ReferenceMoveDetector::new(100, 0);
        assert_eq!(
            detector.observe(&snapshot).unwrap_err(),
            DetectorError::MissingVenueTimestamp
        );
    }

    #[test]
    fn reaction_without_venue_timestamp_is_rejected() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_quote(20, 0.50, 1_001);
        let detector = ReactionDetector::new(&reference, &baseline, 1, 500).unwrap();
        let mut reaction = timed_quote(21, 0.52, 1_100);
        reaction.timing.venue_event_timestamp_ms = None;
        assert_eq!(
            detector.observe(100_000, &reaction).unwrap_err(),
            DetectorError::MissingVenueTimestamp
        );
    }

    #[test]
    fn reaction_timeout_is_explicit() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_quote(20, 0.50, 1_001);
        let detector = ReactionDetector::new(&reference, &baseline, 1, 500).unwrap();
        assert!(!detector.timed_out(499_999));
        assert!(detector.timed_out(500_000));
    }

    #[test]
    fn reaction_resync_quote_is_rejected() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_quote(20, 0.50, 1_001);
        let detector = ReactionDetector::new(&reference, &baseline, 1, 500).unwrap();
        let mut reaction = timed_quote(21, 0.52, 1_100);
        reaction.requires_resync = true;
        assert_eq!(
            detector.observe(100_000, &reaction).unwrap_err(),
            DetectorError::ResyncRequired
        );
    }

    #[test]
    fn reaction_missing_venue_update_id_is_rejected() {
        let reference = timed(10, 100.0, 1_000);
        let mut baseline = timed_quote(20, 0.50, 1_001);
        baseline.venue_update_id = None;
        assert_eq!(
            ReactionDetector::new(&reference, &baseline, 1, 500).unwrap_err(),
            DetectorError::MissingVenueUpdateId
        );
    }

    #[test]
    fn best_bid_ask_uses_timestamp_and_local_update_identity() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_bba(20, 0.50, 1_001);
        let detector = ReactionDetector::new(&reference, &baseline, 1, 500).unwrap();
        let reaction = detector
            .observe(100_000, &timed_bba(21, 0.52, 1_100))
            .unwrap()
            .unwrap();
        assert_eq!(reaction.direction, ReactionDirection::Up);
        assert_eq!(
            reaction.polymarket_quote.source,
            TopOfBookSource::BestBidAsk
        );
        assert!(reaction.polymarket_quote.venue_update_id.is_none());
    }

    #[test]
    fn duplicate_and_out_of_order_reaction_updates_are_rejected() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_quote(20, 0.50, 1_001);
        let detector = ReactionDetector::new(&reference, &baseline, 1, 500).unwrap();
        assert_eq!(
            detector
                .observe(10_000, &timed_quote(20, 0.52, 1_010))
                .unwrap_err(),
            DetectorError::DuplicateUpdate
        );
        assert_eq!(
            detector
                .observe(10_000, &timed_quote(19, 0.52, 1_010))
                .unwrap_err(),
            DetectorError::OutOfOrderUpdate
        );
    }

    #[test]
    fn reaction_rejects_impossible_timestamp_ordering() {
        let reference = timed(10, 100.0, 1_000);
        let baseline = timed_quote(20, 0.50, 1_001);
        let detector = ReactionDetector::new(&reference, &baseline, 1, 500).unwrap();
        let mut reaction = timed_quote(21, 0.52, 1_100);
        reaction.timing.venue_event_timestamp_ms = Some(998);
        assert_eq!(
            detector.observe(100_000, &reaction).unwrap_err(),
            DetectorError::InvalidTimestampOrdering
        );
    }
}
