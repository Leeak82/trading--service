use crate::{
    economics::{ActionSide, CostBreakdown},
    model::{ModelError, ModelOutput},
    risk::{RiskDecision, RiskRejectionReason},
    state::{PolymarketState, ReferenceState},
};
use core_types::numeric::{Qty, Timestamp};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowRecord {
    pub recorded_at: Timestamp,
    pub reference: ReferenceState,
    pub reference_age_ms: u64,
    pub market: PolymarketState,
    pub market_age_ms: u64,
    pub model: Option<ModelOutput>,
    pub model_error: Option<ModelError>,
    pub side: ActionSide,
    pub requested_qty: Qty,
    pub costs: Option<CostBreakdown>,
    pub risk_decision: RiskDecision,
    pub rejection_reason: Option<RiskRejectionReason>,
}

#[derive(Debug, Default)]
pub struct ShadowRecorder {
    records: Vec<ShadowRecord>,
}

impl ShadowRecorder {
    pub fn push(&mut self, record: ShadowRecord) {
        self.records.push(record);
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn records(&self) -> &[ShadowRecord] {
        &self.records
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recorder_starts_empty() {
        let r = ShadowRecorder::default();
        assert!(r.is_empty());
        assert_eq!(r.len(), 0);
    }
}
