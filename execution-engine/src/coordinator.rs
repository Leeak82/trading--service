use crate::{OrderIntent, OrderLifecycleError};
use core_types::{
    numeric::{Qty, Timestamp},
    order::{FillEvent, MarketId, Side, TokenId},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use thiserror::Error;

const PERSISTENCE_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegistryStatus {
    Uncertain,
    Ready,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmissionState {
    NotSubmitted,
    Signing,
    SubmissionInProgress,
    AuthoritativelyAccepted,
    AuthoritativelyRejected,
    OutcomeUncertain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelState {
    NotRequested,
    Requested,
    Acknowledged,
    AuthoritativelyCancelled,
    Rejected,
    OutcomeUncertain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReconciliationState {
    Unreconciled,
    Reconciled,
    Uncertain,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthoritativeOrderState {
    Pending,
    Open,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected,
    Expired,
    Unknown(String),
}

impl AuthoritativeOrderState {
    pub fn terminal(&self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Cancelled | Self::Rejected | Self::Expired
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthoritativeOrderUpdate {
    pub venue_order_id: String,
    pub state: AuthoritativeOrderState,
    pub cumulative_matched_qty: Qty,
    pub observed_at: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationCheckpoint {
    pub reconciled_at: Timestamp,
    pub trade_after_secs: u64,
    pub boundary_trade_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRecord {
    pub local_intent_id: String,
    pub venue_order_id: Option<String>,
    pub market_id: MarketId,
    pub token_id: TokenId,
    pub side: Side,
    pub price: core_types::numeric::Price,
    pub original_qty: Qty,
    pub filled_qty: Qty,
    pub remaining_qty: Qty,
    pub liquidity: crate::LiquidityIntent,
    pub time_in_force: crate::TimeInForce,
    pub expiration: Option<Timestamp>,
    pub submission_state: SubmissionState,
    pub authoritative_state: Option<AuthoritativeOrderState>,
    pub last_authoritative_update: Option<Timestamp>,
    pub reconciliation_state: ReconciliationState,
    pub cancel_state: CancelState,
    pub signed_order_fingerprint: Option<String>,
    pub submission_attempted_at: Option<Timestamp>,
    pub cumulative_matched_qty: Qty,
    pub observed_fill_qty: Qty,
}

impl OrderRecord {
    fn new(intent: &OrderIntent) -> Self {
        Self {
            local_intent_id: intent.client_order_id.clone(),
            venue_order_id: None,
            market_id: intent.market_id.clone(),
            token_id: intent.token_id.clone(),
            side: intent.side,
            price: intent.price,
            original_qty: intent.qty,
            filled_qty: Qty::ZERO,
            remaining_qty: intent.qty,
            liquidity: intent.liquidity,
            time_in_force: intent.time_in_force,
            expiration: intent.expires_at,
            submission_state: SubmissionState::NotSubmitted,
            authoritative_state: None,
            last_authoritative_update: None,
            reconciliation_state: ReconciliationState::Unreconciled,
            cancel_state: CancelState::NotRequested,
            signed_order_fingerprint: None,
            submission_attempted_at: None,
            cumulative_matched_qty: Qty::ZERO,
            observed_fill_qty: Qty::ZERO,
        }
    }

    fn recompute_fill(&mut self) -> Result<(), CoordinatorError> {
        let effective = self
            .cumulative_matched_qty
            .raw()
            .max(self.observed_fill_qty.raw());
        if effective < 0 || effective > self.original_qty.raw() {
            return Err(CoordinatorError::ImpossibleFill {
                local_intent_id: self.local_intent_id.clone(),
            });
        }
        self.filled_qty = Qty(effective);
        self.remaining_qty = Qty(self.original_qty.raw() - effective);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FillDisposition {
    Duplicate,
    Applied { local_intent_id: String },
}

#[derive(Debug, Error)]
pub enum CoordinatorError {
    #[error("order lifecycle validation failed: {0}")]
    InvalidIntent(#[from] OrderLifecycleError),
    #[error("duplicate local intent id: {0}")]
    DuplicateIntent(String),
    #[error("unknown local intent id: {0}")]
    UnknownIntent(String),
    #[error("unknown venue order id: {0}")]
    UnknownVenueOrder(String),
    #[error("duplicate submission blocked for local intent: {0}")]
    DuplicateSubmission(String),
    #[error("invalid coordinator transition: {0}")]
    InvalidTransition(String),
    #[error("authoritative matched quantity regressed for local intent: {0}")]
    MatchedQuantityRegressed(String),
    #[error("authoritative state regressed for local intent: {0}")]
    StateRegressed(String),
    #[error("impossible fill/overfill for local intent: {local_intent_id}")]
    ImpossibleFill { local_intent_id: String },
    #[error("authoritative fill does not match managed order: {0}")]
    FillMismatch(String),
    #[error("unknown authoritative order status: {0}")]
    UnknownAuthoritativeStatus(String),
    #[error("reconciliation incomplete: {0}")]
    ReconciliationIncomplete(String),
    #[error("persistence error: {0}")]
    Persistence(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedCoordinator {
    version: u32,
    orders: HashMap<String, OrderRecord>,
    seen_fill_ids: HashSet<String>,
    checkpoint: Option<ReconciliationCheckpoint>,
}

pub struct ExecutionCoordinator {
    orders: HashMap<String, OrderRecord>,
    venue_to_local: HashMap<String, String>,
    seen_fill_ids: HashSet<String>,
    checkpoint: Option<ReconciliationCheckpoint>,
    status: RegistryStatus,
    persistence_path: Option<PathBuf>,
}

impl Default for ExecutionCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionCoordinator {
    pub fn new() -> Self {
        Self {
            orders: HashMap::new(),
            venue_to_local: HashMap::new(),
            seen_fill_ids: HashSet::new(),
            checkpoint: None,
            status: RegistryStatus::Uncertain,
            persistence_path: None,
        }
    }

    pub fn with_persistence_path(path: impl Into<PathBuf>) -> Self {
        let mut this = Self::new();
        this.persistence_path = Some(path.into());
        this
    }

    pub fn load(path: impl AsRef<Path>) -> Result<Self, CoordinatorError> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Self::with_persistence_path(path.to_path_buf()));
        }
        let bytes = fs::read(path).map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        let persisted: PersistedCoordinator = serde_json::from_slice(&bytes)
            .map_err(|e| CoordinatorError::Persistence(format!("invalid state file: {e}")))?;
        if persisted.version != PERSISTENCE_VERSION {
            return Err(CoordinatorError::Persistence(format!(
                "unsupported state version {}",
                persisted.version
            )));
        }
        let mut venue_to_local = HashMap::new();
        for (local_id, record) in &persisted.orders {
            if let Some(venue_id) = &record.venue_order_id {
                if venue_to_local
                    .insert(venue_id.clone(), local_id.clone())
                    .is_some()
                {
                    return Err(CoordinatorError::Persistence(
                        "duplicate venue order id in persisted state".to_string(),
                    ));
                }
            }
        }
        Ok(Self {
            orders: persisted.orders,
            venue_to_local,
            seen_fill_ids: persisted.seen_fill_ids,
            checkpoint: persisted.checkpoint,
            status: RegistryStatus::Uncertain,
            persistence_path: Some(path.to_path_buf()),
        })
    }

    pub fn status(&self) -> RegistryStatus {
        self.status
    }

    pub fn checkpoint(&self) -> Option<&ReconciliationCheckpoint> {
        self.checkpoint.as_ref()
    }

    pub fn order(&self, local_intent_id: &str) -> Option<&OrderRecord> {
        self.orders.get(local_intent_id)
    }

    pub fn order_by_venue_id(&self, venue_order_id: &str) -> Option<&OrderRecord> {
        self.venue_to_local
            .get(venue_order_id)
            .and_then(|local| self.orders.get(local))
    }

    pub fn managed_orders(&self) -> impl Iterator<Item = &OrderRecord> {
        self.orders.values()
    }

    pub fn unresolved_orders(&self) -> impl Iterator<Item = &OrderRecord> {
        self.orders.values().filter(|record| {
            !record
                .authoritative_state
                .as_ref()
                .is_some_and(AuthoritativeOrderState::terminal)
                || matches!(
                    record.submission_state,
                    SubmissionState::Signing
                        | SubmissionState::SubmissionInProgress
                        | SubmissionState::OutcomeUncertain
                )
                || matches!(
                    record.cancel_state,
                    CancelState::Requested
                        | CancelState::Acknowledged
                        | CancelState::OutcomeUncertain
                )
        })
    }

    pub fn register_intent(&mut self, intent: OrderIntent) -> Result<(), CoordinatorError> {
        intent.validate()?;
        if self.orders.contains_key(&intent.client_order_id) {
            return Err(CoordinatorError::DuplicateIntent(intent.client_order_id));
        }
        let record = OrderRecord::new(&intent);
        self.orders.insert(intent.client_order_id, record);
        self.persist()
    }

    pub fn begin_submission(&mut self, local_intent_id: &str) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if record.submission_state != SubmissionState::NotSubmitted {
            return Err(CoordinatorError::DuplicateSubmission(
                local_intent_id.to_string(),
            ));
        }
        record.submission_state = SubmissionState::Signing;
        record.reconciliation_state = ReconciliationState::Unreconciled;
        self.persist()
    }

    pub fn record_signed_submission(
        &mut self,
        local_intent_id: &str,
        fingerprint: String,
        attempted_at: Timestamp,
    ) -> Result<(), CoordinatorError> {
        if fingerprint.trim().is_empty() {
            return Err(CoordinatorError::InvalidTransition(
                "signed order fingerprint is empty".to_string(),
            ));
        }
        let record = self.record_mut(local_intent_id)?;
        if record.submission_state != SubmissionState::Signing {
            return Err(CoordinatorError::InvalidTransition(format!(
                "record_signed_submission requires Signing state for {local_intent_id}"
            )));
        }
        record.signed_order_fingerprint = Some(fingerprint);
        record.submission_attempted_at = Some(attempted_at);
        record.submission_state = SubmissionState::SubmissionInProgress;
        self.persist()
    }

    pub fn abort_signing(&mut self, local_intent_id: &str) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if record.submission_state != SubmissionState::Signing {
            return Err(CoordinatorError::InvalidTransition(format!(
                "abort_signing requires Signing state for {local_intent_id}"
            )));
        }
        record.submission_state = SubmissionState::NotSubmitted;
        record.signed_order_fingerprint = None;
        record.submission_attempted_at = None;
        record.reconciliation_state = ReconciliationState::Unreconciled;
        self.persist()
    }

    pub fn mark_submission_uncertain(
        &mut self,
        local_intent_id: &str,
    ) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if record.submission_state != SubmissionState::SubmissionInProgress {
            return Err(CoordinatorError::InvalidTransition(format!(
                "submission can only become uncertain from in-progress for {local_intent_id}"
            )));
        }
        record.submission_state = SubmissionState::OutcomeUncertain;
        record.reconciliation_state = ReconciliationState::Uncertain;
        self.status = RegistryStatus::Uncertain;
        self.persist()
    }

    pub fn mark_submission_rejected(
        &mut self,
        local_intent_id: &str,
        observed_at: Timestamp,
    ) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if !matches!(
            record.submission_state,
            SubmissionState::SubmissionInProgress | SubmissionState::OutcomeUncertain
        ) {
            return Err(CoordinatorError::InvalidTransition(format!(
                "authoritative rejection invalid from {:?}",
                record.submission_state
            )));
        }
        record.submission_state = SubmissionState::AuthoritativelyRejected;
        record.authoritative_state = Some(AuthoritativeOrderState::Rejected);
        record.last_authoritative_update = Some(observed_at);
        record.reconciliation_state = ReconciliationState::Reconciled;
        self.persist()
    }

    pub fn bind_authoritative_acceptance(
        &mut self,
        local_intent_id: &str,
        venue_order_id: String,
        observed_at: Timestamp,
    ) -> Result<(), CoordinatorError> {
        if venue_order_id.trim().is_empty() {
            return Err(CoordinatorError::InvalidTransition(
                "venue order id is empty".to_string(),
            ));
        }
        if let Some(existing) = self.venue_to_local.get(&venue_order_id) {
            if existing != local_intent_id {
                self.status = RegistryStatus::Uncertain;
                return Err(CoordinatorError::InvalidTransition(format!(
                    "venue order id {venue_order_id} already bound to {existing}"
                )));
            }
        }
        {
            let record = self.record_mut(local_intent_id)?;
            if !matches!(
                record.submission_state,
                SubmissionState::SubmissionInProgress | SubmissionState::OutcomeUncertain
            ) {
                return Err(CoordinatorError::InvalidTransition(format!(
                    "acceptance invalid from {:?}",
                    record.submission_state
                )));
            }
            if let Some(existing) = &record.venue_order_id {
                if existing != &venue_order_id {
                    self.status = RegistryStatus::Uncertain;
                    return Err(CoordinatorError::InvalidTransition(
                        "authoritative acceptance changed venue order id".to_string(),
                    ));
                }
            }
            record.venue_order_id = Some(venue_order_id.clone());
            record.submission_state = SubmissionState::AuthoritativelyAccepted;
            record.authoritative_state = Some(AuthoritativeOrderState::Pending);
            record.last_authoritative_update = Some(observed_at);
            record.reconciliation_state = ReconciliationState::Unreconciled;
        }
        self.venue_to_local
            .insert(venue_order_id, local_intent_id.to_string());
        self.persist()
    }

    pub fn apply_authoritative_order_update(
        &mut self,
        update: AuthoritativeOrderUpdate,
    ) -> Result<(), CoordinatorError> {
        let local_id = match self.venue_to_local.get(&update.venue_order_id) {
            Some(id) => id.clone(),
            None => {
                self.status = RegistryStatus::Uncertain;
                return Err(CoordinatorError::UnknownVenueOrder(update.venue_order_id));
            }
        };

        let result = {
            let record = self.record_mut(&local_id)?;
            if let AuthoritativeOrderState::Unknown(raw) = &update.state {
                record.authoritative_state = Some(update.state.clone());
                record.reconciliation_state = ReconciliationState::Uncertain;
                Err(CoordinatorError::UnknownAuthoritativeStatus(raw.clone()))
            } else if update.cumulative_matched_qty.raw() < record.cumulative_matched_qty.raw() {
                record.reconciliation_state = ReconciliationState::Uncertain;
                Err(CoordinatorError::MatchedQuantityRegressed(local_id.clone()))
            } else if update.cumulative_matched_qty.raw() > record.original_qty.raw()
                || update.cumulative_matched_qty.raw() < 0
            {
                record.reconciliation_state = ReconciliationState::Uncertain;
                Err(CoordinatorError::ImpossibleFill {
                    local_intent_id: local_id.clone(),
                })
            } else if record
                .last_authoritative_update
                .is_some_and(|ts| update.observed_at.as_ms() < ts.as_ms())
            {
                if update.cumulative_matched_qty != record.cumulative_matched_qty {
                    record.reconciliation_state = ReconciliationState::Uncertain;
                    Err(CoordinatorError::MatchedQuantityRegressed(local_id.clone()))
                } else {
                    Ok(())
                }
            } else if state_regresses(record.authoritative_state.as_ref(), &update.state) {
                record.reconciliation_state = ReconciliationState::Uncertain;
                Err(CoordinatorError::StateRegressed(local_id.clone()))
            } else {
                validate_state_quantity(
                    record.original_qty,
                    update.cumulative_matched_qty,
                    &update.state,
                )
                .map_err(|_| CoordinatorError::ImpossibleFill {
                    local_intent_id: local_id.clone(),
                })?;
                record.cumulative_matched_qty = update.cumulative_matched_qty;
                record.authoritative_state = Some(update.state.clone());
                record.last_authoritative_update = Some(update.observed_at);
                record.reconciliation_state = ReconciliationState::Reconciled;
                if update.state == AuthoritativeOrderState::Cancelled {
                    record.cancel_state = CancelState::AuthoritativelyCancelled;
                }
                record.recompute_fill()
            }
        };

        if result.is_err() {
            self.status = RegistryStatus::Uncertain;
        }
        self.persist()?;
        result
    }

    pub fn apply_authoritative_fill(
        &mut self,
        fill: &FillEvent,
    ) -> Result<FillDisposition, CoordinatorError> {
        if self.seen_fill_ids.contains(&fill.fill_id) {
            return Ok(FillDisposition::Duplicate);
        }
        let local_id = match self.venue_to_local.get(&fill.order_id) {
            Some(id) => id.clone(),
            None => {
                self.status = RegistryStatus::Uncertain;
                return Err(CoordinatorError::UnknownVenueOrder(fill.order_id.clone()));
            }
        };
        let result = {
            let record = self.record_mut(&local_id)?;
            if fill.market_id != record.market_id || fill.token_id != record.token_id {
                record.reconciliation_state = ReconciliationState::Uncertain;
                Err(CoordinatorError::FillMismatch(local_id.clone()))
            } else if fill.qty.raw() <= 0 {
                record.reconciliation_state = ReconciliationState::Uncertain;
                Err(CoordinatorError::ImpossibleFill {
                    local_intent_id: local_id.clone(),
                })
            } else {
                let next = record
                    .observed_fill_qty
                    .raw()
                    .checked_add(fill.qty.raw())
                    .ok_or_else(|| CoordinatorError::ImpossibleFill {
                        local_intent_id: local_id.clone(),
                    })?;
                if next > record.original_qty.raw() {
                    record.reconciliation_state = ReconciliationState::Uncertain;
                    Err(CoordinatorError::ImpossibleFill {
                        local_intent_id: local_id.clone(),
                    })
                } else {
                    record.observed_fill_qty = Qty(next);
                    record.recompute_fill()?;
                    if record.filled_qty == record.original_qty {
                        record.authoritative_state = Some(AuthoritativeOrderState::Filled);
                    } else if record.filled_qty.raw() > 0
                        && !record
                            .authoritative_state
                            .as_ref()
                            .is_some_and(AuthoritativeOrderState::terminal)
                    {
                        record.authoritative_state = Some(AuthoritativeOrderState::PartiallyFilled);
                    }
                    record.last_authoritative_update = Some(fill.timestamp);
                    Ok(())
                }
            }
        };
        if result.is_err() {
            self.status = RegistryStatus::Uncertain;
            self.persist()?;
            return result.map(|_| unreachable!());
        }
        self.seen_fill_ids.insert(fill.fill_id.clone());
        self.persist()?;
        Ok(FillDisposition::Applied {
            local_intent_id: local_id,
        })
    }

    pub fn request_cancel(&mut self, local_intent_id: &str) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if !matches!(
            record.authoritative_state,
            Some(AuthoritativeOrderState::Open | AuthoritativeOrderState::PartiallyFilled)
        ) {
            return Err(CoordinatorError::InvalidTransition(
                "cancel requires an authoritatively open or partially-filled order".to_string(),
            ));
        }
        if record.cancel_state != CancelState::NotRequested {
            return Err(CoordinatorError::InvalidTransition(
                "cancel already requested".to_string(),
            ));
        }
        record.cancel_state = CancelState::Requested;
        self.persist()
    }

    pub fn cancel_acknowledged(&mut self, local_intent_id: &str) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if record.cancel_state != CancelState::Requested {
            return Err(CoordinatorError::InvalidTransition(
                "cancel acknowledgement requires requested state".to_string(),
            ));
        }
        record.cancel_state = CancelState::Acknowledged;
        self.persist()
    }

    pub fn cancel_rejected(&mut self, local_intent_id: &str) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if !matches!(
            record.cancel_state,
            CancelState::Requested | CancelState::Acknowledged | CancelState::OutcomeUncertain
        ) {
            return Err(CoordinatorError::InvalidTransition(
                "cancel rejection invalid from current state".to_string(),
            ));
        }
        record.cancel_state = CancelState::Rejected;
        self.persist()
    }

    pub fn cancel_uncertain(&mut self, local_intent_id: &str) -> Result<(), CoordinatorError> {
        let record = self.record_mut(local_intent_id)?;
        if !matches!(
            record.cancel_state,
            CancelState::Requested | CancelState::Acknowledged
        ) {
            return Err(CoordinatorError::InvalidTransition(
                "cancel uncertainty invalid from current state".to_string(),
            ));
        }
        record.cancel_state = CancelState::OutcomeUncertain;
        record.reconciliation_state = ReconciliationState::Uncertain;
        self.status = RegistryStatus::Uncertain;
        self.persist()
    }

    pub fn begin_reconciliation(&mut self) -> Result<(), CoordinatorError> {
        self.status = RegistryStatus::Uncertain;
        for record in self.orders.values_mut() {
            let venue_exposed = record.venue_order_id.is_some()
                || record.submission_state != SubmissionState::NotSubmitted;
            if venue_exposed
                && !record
                    .authoritative_state
                    .as_ref()
                    .is_some_and(AuthoritativeOrderState::terminal)
            {
                record.reconciliation_state = ReconciliationState::Uncertain;
            }
        }
        self.persist()
    }

    pub fn complete_reconciliation(
        &mut self,
        checkpoint: ReconciliationCheckpoint,
    ) -> Result<(), CoordinatorError> {
        let unresolved: Vec<String> = self
            .orders
            .values()
            .filter(|record| {
                matches!(
                    record.submission_state,
                    SubmissionState::Signing
                        | SubmissionState::SubmissionInProgress
                        | SubmissionState::OutcomeUncertain
                ) || matches!(
                    record.cancel_state,
                    CancelState::Requested
                        | CancelState::Acknowledged
                        | CancelState::OutcomeUncertain
                ) || record.reconciliation_state == ReconciliationState::Uncertain
            })
            .map(|record| record.local_intent_id.clone())
            .collect();
        if !unresolved.is_empty() {
            self.status = RegistryStatus::Uncertain;
            self.persist()?;
            return Err(CoordinatorError::ReconciliationIncomplete(
                unresolved.join(","),
            ));
        }
        self.checkpoint = Some(checkpoint);
        self.status = RegistryStatus::Ready;
        self.persist()
    }

    pub fn mark_all_reconciled_for_snapshot(&mut self) {
        for record in self.orders.values_mut() {
            if record.reconciliation_state != ReconciliationState::Uncertain {
                record.reconciliation_state = ReconciliationState::Reconciled;
            }
        }
    }

    pub fn poison(&mut self) -> Result<(), CoordinatorError> {
        self.status = RegistryStatus::Uncertain;
        for record in self.orders.values_mut() {
            record.reconciliation_state = ReconciliationState::Uncertain;
        }
        self.persist()
    }

    pub fn persist(&self) -> Result<(), CoordinatorError> {
        let Some(path) = &self.persistence_path else {
            return Ok(());
        };
        let persisted = PersistedCoordinator {
            version: PERSISTENCE_VERSION,
            orders: self.orders.clone(),
            seen_fill_ids: self.seen_fill_ids.clone(),
            checkpoint: self.checkpoint.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&persisted)
            .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent).map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        let tmp = path.with_extension("tmp");
        {
            let mut file =
                fs::File::create(&tmp).map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
            file.write_all(&bytes)
                .and_then(|_| file.sync_all())
                .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        }
        fs::rename(&tmp, path).map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        Ok(())
    }

    fn record_mut(&mut self, local_intent_id: &str) -> Result<&mut OrderRecord, CoordinatorError> {
        self.orders
            .get_mut(local_intent_id)
            .ok_or_else(|| CoordinatorError::UnknownIntent(local_intent_id.to_string()))
    }
}

fn validate_state_quantity(
    original: Qty,
    matched: Qty,
    state: &AuthoritativeOrderState,
) -> Result<(), ()> {
    match state {
        AuthoritativeOrderState::Filled if matched != original => Err(()),
        AuthoritativeOrderState::PartiallyFilled
            if matched.raw() <= 0 || matched.raw() >= original.raw() =>
        {
            Err(())
        }
        AuthoritativeOrderState::Open if matched.raw() != 0 => Err(()),
        AuthoritativeOrderState::Pending if matched.raw() != 0 => Err(()),
        _ => Ok(()),
    }
}

fn state_rank(state: &AuthoritativeOrderState) -> u8 {
    match state {
        AuthoritativeOrderState::Pending => 0,
        AuthoritativeOrderState::Open => 1,
        AuthoritativeOrderState::PartiallyFilled => 2,
        AuthoritativeOrderState::Filled
        | AuthoritativeOrderState::Cancelled
        | AuthoritativeOrderState::Rejected
        | AuthoritativeOrderState::Expired => 3,
        AuthoritativeOrderState::Unknown(_) => 255,
    }
}

fn state_regresses(
    current: Option<&AuthoritativeOrderState>,
    next: &AuthoritativeOrderState,
) -> bool {
    let Some(current) = current else {
        return false;
    };
    if current == next {
        return false;
    }
    if current.terminal() {
        return true;
    }
    state_rank(next) < state_rank(current)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LiquidityIntent, TimeInForce};
    use core_types::numeric::Price;

    fn intent(id: &str) -> OrderIntent {
        OrderIntent {
            client_order_id: id.to_string(),
            market_id: MarketId::new("market"),
            token_id: TokenId::new("token"),
            side: Side::Bid,
            price: Price::from_f64(0.55),
            qty: Qty::from_f64(2.0),
            liquidity: LiquidityIntent::Maker,
            time_in_force: TimeInForce::GoodTilCancelled,
            created_at: Timestamp(1),
            expires_at: None,
        }
    }

    fn fill(id: &str, qty: f64) -> FillEvent {
        FillEvent {
            fill_id: id.to_string(),
            order_id: "venue-1".to_string(),
            market_id: MarketId::new("market"),
            token_id: TokenId::new("token"),
            side: Side::Bid,
            price: Price::from_f64(0.55),
            qty: Qty::from_f64(qty),
            fee_rate_bps: Some(Qty::ZERO),
            timestamp: Timestamp(20),
            trader_side: Some("TAKER".to_string()),
            is_taker: true,
        }
    }

    fn accepted() -> ExecutionCoordinator {
        let mut c = ExecutionCoordinator::new();
        c.register_intent(intent("local-1")).unwrap();
        c.begin_submission("local-1").unwrap();
        c.record_signed_submission("local-1", "fingerprint".to_string(), Timestamp(2))
            .unwrap();
        c.bind_authoritative_acceptance("local-1", "venue-1".to_string(), Timestamp(3))
            .unwrap();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::Open,
            cumulative_matched_qty: Qty::ZERO,
            observed_at: Timestamp(4),
        })
        .unwrap();
        c
    }

    #[test]
    fn stable_local_identity_rejects_duplicate() {
        let mut c = ExecutionCoordinator::new();
        c.register_intent(intent("same")).unwrap();
        assert!(matches!(
            c.register_intent(intent("same")),
            Err(CoordinatorError::DuplicateIntent(_))
        ));
    }

    #[test]
    fn duplicate_submission_is_blocked() {
        let mut c = ExecutionCoordinator::new();
        c.register_intent(intent("local-1")).unwrap();
        c.begin_submission("local-1").unwrap();
        assert!(matches!(
            c.begin_submission("local-1"),
            Err(CoordinatorError::DuplicateSubmission(_))
        ));
    }

    #[test]
    fn ambiguous_submission_blocks_retry_and_poison_registry() {
        let mut c = ExecutionCoordinator::new();
        c.register_intent(intent("local-1")).unwrap();
        c.begin_submission("local-1").unwrap();
        c.record_signed_submission("local-1", "fp".to_string(), Timestamp(2))
            .unwrap();
        c.mark_submission_uncertain("local-1").unwrap();
        assert_eq!(c.status(), RegistryStatus::Uncertain);
        assert!(matches!(
            c.begin_submission("local-1"),
            Err(CoordinatorError::DuplicateSubmission(_))
        ));
    }

    #[test]
    fn authoritative_acknowledgement_binds_venue_id() {
        let c = accepted();
        assert_eq!(
            c.order("local-1").unwrap().venue_order_id.as_deref(),
            Some("venue-1")
        );
        assert_eq!(
            c.order("local-1").unwrap().submission_state,
            SubmissionState::AuthoritativelyAccepted
        );
    }

    #[test]
    fn duplicate_order_event_is_idempotent() {
        let mut c = accepted();
        let update = AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::Open,
            cumulative_matched_qty: Qty::ZERO,
            observed_at: Timestamp(4),
        };
        c.apply_authoritative_order_update(update.clone()).unwrap();
        c.apply_authoritative_order_update(update).unwrap();
        assert_eq!(c.order("local-1").unwrap().filled_qty, Qty::ZERO);
    }

    #[test]
    fn partial_fill_then_full_fill_is_monotonic() {
        let mut c = accepted();
        assert!(matches!(
            c.apply_authoritative_fill(&fill("f1", 0.5)).unwrap(),
            FillDisposition::Applied { .. }
        ));
        assert_eq!(
            c.order("local-1").unwrap().authoritative_state,
            Some(AuthoritativeOrderState::PartiallyFilled)
        );
        c.apply_authoritative_fill(&fill("f2", 1.5)).unwrap();
        let record = c.order("local-1").unwrap();
        assert_eq!(record.filled_qty, Qty::from_f64(2.0));
        assert_eq!(record.remaining_qty, Qty::ZERO);
        assert_eq!(
            record.authoritative_state,
            Some(AuthoritativeOrderState::Filled)
        );
    }

    #[test]
    fn order_cumulative_and_fill_event_do_not_double_count() {
        let mut c = accepted();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::PartiallyFilled,
            cumulative_matched_qty: Qty::from_f64(0.5),
            observed_at: Timestamp(5),
        })
        .unwrap();
        c.apply_authoritative_fill(&fill("f1", 0.5)).unwrap();
        assert_eq!(c.order("local-1").unwrap().filled_qty, Qty::from_f64(0.5));
    }

    #[test]
    fn duplicate_fill_is_idempotent() {
        let mut c = accepted();
        c.apply_authoritative_fill(&fill("f1", 0.5)).unwrap();
        assert_eq!(
            c.apply_authoritative_fill(&fill("f1", 0.5)).unwrap(),
            FillDisposition::Duplicate
        );
        assert_eq!(c.order("local-1").unwrap().filled_qty, Qty::from_f64(0.5));
    }

    #[test]
    fn impossible_overfill_poison_registry() {
        let mut c = accepted();
        assert!(matches!(
            c.apply_authoritative_fill(&fill("f1", 3.0)),
            Err(CoordinatorError::ImpossibleFill { .. })
        ));
        assert_eq!(c.status(), RegistryStatus::Uncertain);
    }

    #[test]
    fn matched_quantity_cannot_decrease() {
        let mut c = accepted();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::PartiallyFilled,
            cumulative_matched_qty: Qty::from_f64(1.0),
            observed_at: Timestamp(6),
        })
        .unwrap();
        assert!(matches!(
            c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
                venue_order_id: "venue-1".to_string(),
                state: AuthoritativeOrderState::PartiallyFilled,
                cumulative_matched_qty: Qty::from_f64(0.5),
                observed_at: Timestamp(7),
            }),
            Err(CoordinatorError::MatchedQuantityRegressed(_))
        ));
    }

    #[test]
    fn older_same_quantity_update_is_ignored() {
        let mut c = accepted();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::PartiallyFilled,
            cumulative_matched_qty: Qty::from_f64(0.5),
            observed_at: Timestamp(10),
        })
        .unwrap();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::Open,
            cumulative_matched_qty: Qty::from_f64(0.5),
            observed_at: Timestamp(9),
        })
        .unwrap();
        assert_eq!(
            c.order("local-1").unwrap().authoritative_state,
            Some(AuthoritativeOrderState::PartiallyFilled)
        );
    }

    #[test]
    fn unknown_venue_status_fails_closed() {
        let mut c = accepted();
        assert!(matches!(
            c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
                venue_order_id: "venue-1".to_string(),
                state: AuthoritativeOrderState::Unknown("MYSTERY".to_string()),
                cumulative_matched_qty: Qty::ZERO,
                observed_at: Timestamp(5),
            }),
            Err(CoordinatorError::UnknownAuthoritativeStatus(_))
        ));
        assert_eq!(c.status(), RegistryStatus::Uncertain);
    }

    #[test]
    fn partial_then_cancel_preserves_fill() {
        let mut c = accepted();
        c.apply_authoritative_fill(&fill("f1", 0.5)).unwrap();
        c.request_cancel("local-1").unwrap();
        c.cancel_acknowledged("local-1").unwrap();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::Cancelled,
            cumulative_matched_qty: Qty::from_f64(0.5),
            observed_at: Timestamp(30),
        })
        .unwrap();
        let r = c.order("local-1").unwrap();
        assert_eq!(r.filled_qty, Qty::from_f64(0.5));
        assert_eq!(r.cancel_state, CancelState::AuthoritativelyCancelled);
    }

    #[test]
    fn fill_during_cancel_race_is_accepted_before_cancel_confirmation() {
        let mut c = accepted();
        c.request_cancel("local-1").unwrap();
        c.apply_authoritative_fill(&fill("f1", 0.5)).unwrap();
        assert_eq!(c.order("local-1").unwrap().filled_qty, Qty::from_f64(0.5));
        assert_eq!(
            c.order("local-1").unwrap().cancel_state,
            CancelState::Requested
        );
    }

    #[test]
    fn incomplete_reconciliation_stays_uncertain() {
        let mut c = accepted();
        c.begin_reconciliation().unwrap();
        assert!(c
            .complete_reconciliation(ReconciliationCheckpoint {
                reconciled_at: Timestamp(100),
                trade_after_secs: 10,
                boundary_trade_ids: vec![],
            })
            .is_err());
        assert_eq!(c.status(), RegistryStatus::Uncertain);
    }

    #[test]
    fn successful_reconciliation_can_become_ready() {
        let mut c = accepted();
        c.begin_reconciliation().unwrap();
        c.apply_authoritative_order_update(AuthoritativeOrderUpdate {
            venue_order_id: "venue-1".to_string(),
            state: AuthoritativeOrderState::Open,
            cumulative_matched_qty: Qty::ZERO,
            observed_at: Timestamp(100),
        })
        .unwrap();
        c.complete_reconciliation(ReconciliationCheckpoint {
            reconciled_at: Timestamp(101),
            trade_after_secs: 10,
            boundary_trade_ids: vec!["t".to_string()],
        })
        .unwrap();
        assert_eq!(c.status(), RegistryStatus::Ready);
    }

    #[test]
    fn restart_loads_state_but_forces_uncertain() {
        let path = std::env::temp_dir().join(format!(
            "phase4-coordinator-{}-{}.json",
            std::process::id(),
            Timestamp::now_ms().as_ms()
        ));
        {
            let mut c = ExecutionCoordinator::with_persistence_path(path.clone());
            c.register_intent(intent("local-1")).unwrap();
        }
        let loaded = ExecutionCoordinator::load(&path).unwrap();
        assert_eq!(loaded.status(), RegistryStatus::Uncertain);
        assert!(loaded.order("local-1").is_some());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn corrupt_restart_state_fails_closed() {
        let path = std::env::temp_dir().join(format!(
            "phase4-corrupt-{}-{}.json",
            std::process::id(),
            Timestamp::now_ms().as_ms()
        ));
        fs::write(&path, b"{not-json").unwrap();
        assert!(matches!(
            ExecutionCoordinator::load(&path),
            Err(CoordinatorError::Persistence(_))
        ));
        let _ = fs::remove_file(path);
    }
}
