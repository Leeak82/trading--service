pub mod decision;
pub mod economics;
pub mod model;
pub mod probability;
pub mod risk;
pub mod shadow;
pub mod state;

pub use decision::{DecisionEngine, DecisionRequest, DecisionResult};
pub use economics::{
    calculate_executable_edge, walk_depth, ActionSide, CostBreakdown, DepthExecution, EconError,
    FeeSchedule,
};
pub use model::{ModelError, ModelOutput, ModelQuality, ProbabilityModel, ReturnLinearModel};
pub use probability::{Edge, FairProbability, Probability, Rate};
pub use risk::{evaluate_risk, RiskCheckInput, RiskConfig, RiskDecision, RiskRejectionReason};
pub use shadow::{ShadowRecord, ShadowRecorder};
pub use state::{PolymarketState, ReferenceState, ReferenceTracker, StateError};
