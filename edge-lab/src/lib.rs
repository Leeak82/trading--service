pub mod detector;
pub mod phase6;
pub mod phase6_books;
pub mod phase6_reference;
pub mod schema;
pub mod store;

pub use detector::{DetectorError, ReactionDetector, ReferenceMove, ReferenceMoveDetector};
pub use schema::{
    Completion, CostStatus, ExecutionDelayMeasurement, ExperimentSession, ObservationRecord,
    OutcomeFollowupRecord, OutcomeMeasurement, ReactionDirection, ReactionMeasurement,
    ReferenceDirection, SCHEMA_VERSION,
};
pub use store::{config_hash, ExperimentLock, ExperimentStore, StoreError};

pub use phase6::{
    chronological_holdout_start, expiration_bucket, kalshi_quadratic_taker_trade_fee,
    latest_price_at_delay, shadow_edge_breakdown, summarize_distribution, sweep_asks,
    DistributionStats, ExecutableLevel, ExpirationBucket, Phase6Event, Phase6ExperimentSession,
    Phase6MarketRule, Phase6Source, Phase6Timing, SettlementBaselineInput, SettlementDistribution,
    ShadowEdgeBreakdown, ShadowSweep, StrikeRule, TimedPrice, PHASE6_MODEL_VERSION,
    PHASE6_SCHEMA_VERSION,
};
