use core_types::{
    numeric::{Price, Qty},
    EventTiming, TimedBookSnapshot, TimedTopOfBook,
};
use intelligence_engine::{
    ActionSide, CostBreakdown, ModelOutput, PolymarketState, ReferenceState,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const SCHEMA_VERSION: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReferenceDirection {
    Up,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReactionDirection {
    Up,
    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CostStatus {
    FullyCosted,
    FeeScheduleUnknown,
    InsufficientDepth,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Completion {
    Repriced,
    TimedOut,
    DataInvalidated(String),
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReactionMeasurement {
    pub direction: ReactionDirection,
    pub polymarket_quote: TimedTopOfBook,
    pub local_receive_lag_ms: u64,
    pub monotonic_lag_us: u64,
    pub venue_timestamp_delta_ms: Option<i64>,
    pub wall_vs_monotonic_disagreement_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionDelayMeasurement {
    pub target_delay_ms: u64,
    pub sampled_delay_ms: u64,
    pub sampled_at_ms: u64,
    pub market_timing: Option<EventTiming>,
    pub book_last_update_id: Option<u64>,
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,
    pub bid_depth: Option<Qty>,
    pub ask_depth: Option<Qty>,
    pub cost_status: Option<CostStatus>,
    pub costs: Option<CostBreakdown>,
    pub analysis_eligible: bool,
    pub exclusion_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutcomeMeasurement {
    pub target_horizon_ms: u64,
    pub sampled_delay_ms: Option<u64>,
    pub sampled_at_ms: u64,
    pub market_timing: Option<EventTiming>,
    pub book_last_update_id: Option<u64>,
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,
    pub bid_depth: Option<Qty>,
    pub ask_depth: Option<Qty>,
    pub analysis_eligible: bool,
    pub exclusion_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutcomeFollowupRecord {
    pub schema_version: u32,
    pub observation_id: String,
    pub session_id: String,
    pub detected_at_ms: u64,
    pub completed_at_ms: u64,
    pub measurements: Vec<OutcomeMeasurement>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationRecord {
    pub schema_version: u32,
    pub observation_id: String,
    pub session_id: String,
    pub detected_at_ms: u64,
    pub reference_direction: ReferenceDirection,
    pub reference_move_ppm: i64,
    pub reference_event: TimedBookSnapshot,
    pub reference_state: ReferenceState,
    pub market_at_detection: TimedBookSnapshot,
    pub market_quote_at_detection: TimedTopOfBook,
    pub market_state: PolymarketState,
    pub model: ModelOutput,
    pub action_side: ActionSide,
    pub requested_qty: Qty,
    pub costs: Option<CostBreakdown>,
    pub cost_status: CostStatus,
    pub reaction: Option<ReactionMeasurement>,
    #[serde(default)]
    pub execution_delay_scenarios: Vec<ExecutionDelayMeasurement>,
    #[serde(default)]
    pub execution_delay_missing_ms: Vec<u64>,
    pub completion: Completion,
    pub analysis_eligible: bool,
    pub exclusion_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExperimentSession {
    pub schema_version: u32,
    pub session_id: String,
    pub git_commit: String,
    pub git_tree: String,
    #[serde(default)]
    pub source_fingerprint: String,
    #[serde(default)]
    pub working_tree_dirty: bool,
    pub model_version: String,
    pub config_hash: String,
    pub reference_symbol: String,
    pub market_id: String,
    pub token_id: String,
    pub start_time_ms: u64,
    pub stop_time_ms: Option<u64>,
    pub software_version: String,
    pub observation_count: u64,
    pub invalid_excluded_count: u64,
    pub exclusion_counts: BTreeMap<String, u64>,
    pub machine: String,
}

impl ExperimentSession {
    pub fn record_exclusion(&mut self, reason: impl Into<String>) {
        self.invalid_excluded_count = self.invalid_excluded_count.saturating_add(1);
        let reason = reason.into();
        *self.exclusion_counts.entry(reason).or_insert(0) += 1;
    }
}
