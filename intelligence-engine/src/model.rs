use crate::{
    probability::{Probability, Rate},
    state::{PolymarketState, ReferenceState},
};
use core_types::numeric::{Timestamp, SCALE};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelError {
    #[error("reference state unavailable")]
    ReferenceUnavailable,
    #[error("polymarket state unavailable")]
    MarketUnavailable,
    #[error("model output outside probability bounds")]
    OutOfRange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelQuality {
    UncalibratedHeuristic,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelOutput {
    pub fair_probability: Probability,
    pub model_timestamp: Timestamp,
    pub model_version: String,
    pub quality: ModelQuality,
    pub confidence: Rate,
    pub calibrated: bool,
}

pub trait ProbabilityModel: Send + Sync {
    fn version(&self) -> &str;
    fn evaluate(
        &self,
        reference: &ReferenceState,
        market: &PolymarketState,
    ) -> Result<ModelOutput, ModelError>;
}

#[derive(Debug, Clone)]
pub struct ReturnLinearModel {
    pub base_probability: Probability,
    pub probability_raw_per_return_ppm: i64,
    version: String,
}

impl ReturnLinearModel {
    pub fn new(base_probability: Probability, probability_raw_per_return_ppm: i64) -> Self {
        Self {
            base_probability,
            probability_raw_per_return_ppm,
            version: "return-linear-v1-uncalibrated".to_string(),
        }
    }
}

impl ProbabilityModel for ReturnLinearModel {
    fn version(&self) -> &str {
        &self.version
    }

    fn evaluate(
        &self,
        reference: &ReferenceState,
        market: &PolymarketState,
    ) -> Result<ModelOutput, ModelError> {
        if !reference.book_valid || !reference.feed_status.is_usable() {
            return Err(ModelError::ReferenceUnavailable);
        }
        if !market.book_valid || !market.feed_status.is_usable() {
            return Err(ModelError::MarketUnavailable);
        }
        let adjustment = self
            .probability_raw_per_return_ppm
            .checked_mul(reference.recent_return_ppm)
            .ok_or(ModelError::OutOfRange)?;
        let raw = self
            .base_probability
            .raw()
            .checked_add(adjustment)
            .ok_or(ModelError::OutOfRange)?;
        let fair = Probability::from_raw(raw).map_err(|_| ModelError::OutOfRange)?;

        let confidence_raw =
            (SCALE - (reference.volatility_ppm.min(1_000_000) as i64 * 500)).clamp(0, SCALE);
        Ok(ModelOutput {
            fair_probability: fair,
            model_timestamp: Timestamp(reference.timestamp.as_ms().max(market.timestamp.as_ms())),
            model_version: self.version.clone(),
            quality: ModelQuality::UncalibratedHeuristic,
            confidence: Rate::from_raw(confidence_raw).map_err(|_| ModelError::OutOfRange)?,
            calibrated: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::economics::FeeSchedule;
    use core_types::{
        book::{BookLevel, BookSnapshot},
        feed::FeedStatus,
        numeric::{Price, Qty},
        order::{MarketId, TokenId},
    };

    fn book() -> BookSnapshot {
        BookSnapshot {
            bids: vec![BookLevel::new(Price::from_f64(0.49), Qty::from_f64(10.0))],
            asks: vec![BookLevel::new(Price::from_f64(0.51), Qty::from_f64(10.0))],
            last_update_id: 1,
            captured_at_ms: 100,
        }
    }

    #[test]
    fn deterministic_model_output() {
        let r = ReferenceState::from_book("BTCUSDT", &book(), FeedStatus::Live, 100, 50).unwrap();
        let p = PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            book(),
            FeedStatus::Live,
            None,
            FeeSchedule::fee_free(),
        )
        .unwrap();
        let m = ReturnLinearModel::new(Probability::from_raw(500_000_000).unwrap(), 100);
        let a = m.evaluate(&r, &p).unwrap();
        let b = m.evaluate(&r, &p).unwrap();
        assert_eq!(a.fair_probability, b.fair_probability);
        assert_eq!(a.model_timestamp, Timestamp(100));
        assert_eq!(a.quality, ModelQuality::UncalibratedHeuristic);
        assert!(!a.calibrated);
    }
}
