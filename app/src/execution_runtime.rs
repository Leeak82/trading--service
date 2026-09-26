use core_types::{book::BookSnapshot, numeric::Timestamp};
use execution_engine::{
    evaluate_execution_gate, AuthoritativeOrderState, CancelState, ExecutionCoordinator,
    ExecutionGateDecision, ExecutionGateReason, ExecutionPrerequisites, OrderIntent,
    PortfolioSnapshot, RegistryStatus, SubmissionState,
};
use market_polymarket::{ExecutionPreflight, PolymarketSdkExecution};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::sync::{watch, Mutex};
use tracing::{info, warn};

#[derive(Debug, Clone, Copy)]
pub struct ExecutionSignals {
    pub account_ready: bool,
    pub ledger_ready: bool,
    pub daily_pnl_known: bool,
    pub daily_loss_limit_reached: bool,
    pub market_feed_healthy: bool,
    pub reference_feed_healthy: bool,
    pub book_valid: bool,
    pub book_fresh: bool,
    pub risk_accepted: bool,
    pub accounting_fill_epoch: u64,
    pub reference_book_update_id: u64,
    pub market_book_update_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionAttempt {
    Blocked(ExecutionGateReason),
    Accepted { venue_order_id: String },
    Rejected,
    OutcomeUncertain,
    PreparationFailed(String),
}

pub struct ExecutionRuntime {
    live_execution_enabled: bool,
    kill_switch: Arc<AtomicBool>,
    coordinator: Arc<Mutex<ExecutionCoordinator>>,
    client: Option<Arc<PolymarketSdkExecution>>,
    accounting_rx: Option<watch::Receiver<PortfolioSnapshot>>,
    reference_book_rx: watch::Receiver<Option<BookSnapshot>>,
    market_book_rx: watch::Receiver<Option<BookSnapshot>>,
}

impl ExecutionRuntime {
    pub fn new(
        live_execution_enabled: bool,
        initial_kill_switch: bool,
        coordinator: Arc<Mutex<ExecutionCoordinator>>,
        client: Option<Arc<PolymarketSdkExecution>>,
        accounting_rx: Option<watch::Receiver<PortfolioSnapshot>>,
        reference_book_rx: watch::Receiver<Option<BookSnapshot>>,
        market_book_rx: watch::Receiver<Option<BookSnapshot>>,
    ) -> Self {
        Self {
            live_execution_enabled,
            kill_switch: Arc::new(AtomicBool::new(initial_kill_switch)),
            coordinator,
            client,
            accounting_rx,
            reference_book_rx,
            market_book_rx,
        }
    }

    pub fn kill_switch(&self) -> bool {
        self.kill_switch.load(Ordering::SeqCst)
    }

    pub fn activate_kill_switch(&self) {
        self.kill_switch.store(true, Ordering::SeqCst);
        warn!("[phase4-execution] kill switch activated; new submissions blocked");
    }

    pub async fn consider_decision(
        &self,
        intent: OrderIntent,
        signals: ExecutionSignals,
    ) -> ExecutionAttempt {
        self.attempt(intent, signals, false).await
    }

    async fn attempt(
        &self,
        intent: OrderIntent,
        signals: ExecutionSignals,
        explicit_transport_authorization: bool,
    ) -> ExecutionAttempt {
        let live_allowed = self.live_execution_enabled && explicit_transport_authorization;
        let preflight = if live_allowed {
            match &self.client {
                Some(client) => match client.preflight(&intent.token_id).await {
                    Ok(value) => Some(value),
                    Err(error) => {
                        warn!(
                            local_intent_id = %intent.client_order_id,
                            error = %error,
                            "[phase4-execution] preflight unavailable"
                        );
                        None
                    }
                },
                None => None,
            }
        } else {
            None
        };

        let gate = self
            .evaluate_gate(live_allowed, &intent, signals, preflight.as_ref())
            .await;
        if let ExecutionGateDecision::Rejected(reason) = gate {
            info!(
                local_intent_id = %intent.client_order_id,
                rejection_reason = ?reason,
                "[phase4-execution] execution gate rejected intent"
            );
            return ExecutionAttempt::Blocked(reason);
        }

        {
            let mut coordinator = self.coordinator.lock().await;
            if let Err(error) = coordinator.register_intent(intent.clone()) {
                warn!(
                    local_intent_id = %intent.client_order_id,
                    error = %error,
                    "[phase4-execution] local intent registration failed"
                );
                return ExecutionAttempt::Blocked(ExecutionGateReason::IntentSubmissionUnresolved);
            }
            if let Err(error) = coordinator.begin_submission(&intent.client_order_id) {
                warn!(
                    local_intent_id = %intent.client_order_id,
                    error = %error,
                    "[phase4-execution] submission start blocked"
                );
                return ExecutionAttempt::Blocked(ExecutionGateReason::IntentSubmissionUnresolved);
            }
        }

        let Some(client) = &self.client else {
            self.abort_signing(&intent.client_order_id).await;
            return ExecutionAttempt::Blocked(ExecutionGateReason::SignerNotReady);
        };

        let prepared = match client.prepare_limit_order(&intent).await {
            Ok(value) => value,
            Err(error) => {
                self.abort_signing(&intent.client_order_id).await;
                return ExecutionAttempt::PreparationFailed(error.to_string());
            }
        };

        if self.kill_switch() || !self.state_epoch_unchanged(signals) {
            self.abort_signing(&intent.client_order_id).await;
            return ExecutionAttempt::Blocked(ExecutionGateReason::StateChangedDuringPreparation);
        }

        let second_preflight = match client.preflight(&intent.token_id).await {
            Ok(value) => value,
            Err(error) => {
                warn!(
                    local_intent_id = %intent.client_order_id,
                    error = %error,
                    "[phase4-execution] second preflight unavailable"
                );
                self.abort_signing(&intent.client_order_id).await;
                return ExecutionAttempt::Blocked(ExecutionGateReason::BalanceUnknown);
            }
        };
        let second_gate = self
            .evaluate_gate(true, &intent, signals, Some(&second_preflight))
            .await;
        if let ExecutionGateDecision::Rejected(reason) = second_gate {
            self.abort_signing(&intent.client_order_id).await;
            return ExecutionAttempt::Blocked(reason);
        }

        {
            let mut coordinator = self.coordinator.lock().await;
            if let Err(error) = coordinator.record_signed_submission(
                &intent.client_order_id,
                prepared.fingerprint.clone(),
                Timestamp::now_ms(),
            ) {
                warn!(
                    local_intent_id = %intent.client_order_id,
                    error = %error,
                    "[phase4-execution] could not persist signed submission identity"
                );
                return ExecutionAttempt::Blocked(ExecutionGateReason::IntentSubmissionUnresolved);
            }
        }

        info!(
            local_intent_id = %intent.client_order_id,
            submission_state = ?SubmissionState::SubmissionInProgress,
            "[phase4-execution] posting one previously signed order"
        );
        match client.submit_prepared_order(prepared).await {
            Ok(receipt) if receipt.success && !receipt.order_id.trim().is_empty() => {
                let venue_order_id = receipt.order_id.clone();
                let mut coordinator = self.coordinator.lock().await;
                if let Err(error) = coordinator.bind_authoritative_acceptance(
                    &intent.client_order_id,
                    venue_order_id.clone(),
                    Timestamp::now_ms(),
                ) {
                    let _ = coordinator.mark_submission_uncertain(&intent.client_order_id);
                    warn!(
                        local_intent_id = %intent.client_order_id,
                        venue_order_id = %venue_order_id,
                        error = %error,
                        "[phase4-execution] acknowledgement could not be reconciled"
                    );
                    return ExecutionAttempt::OutcomeUncertain;
                }
                info!(
                    local_intent_id = %intent.client_order_id,
                    venue_order_id = %venue_order_id,
                    submission_state = ?SubmissionState::AuthoritativelyAccepted,
                    "[phase4-execution] venue accepted order"
                );
                ExecutionAttempt::Accepted { venue_order_id }
            }
            Ok(receipt) => {
                let mut coordinator = self.coordinator.lock().await;
                if receipt.order_id.trim().is_empty() && receipt.error_message.is_none() {
                    let _ = coordinator.mark_submission_uncertain(&intent.client_order_id);
                    ExecutionAttempt::OutcomeUncertain
                } else {
                    let _ = coordinator
                        .mark_submission_rejected(&intent.client_order_id, Timestamp::now_ms());
                    info!(
                        local_intent_id = %intent.client_order_id,
                        venue_order_id = %receipt.order_id,
                        submission_state = ?SubmissionState::AuthoritativelyRejected,
                        "[phase4-execution] venue rejected order"
                    );
                    ExecutionAttempt::Rejected
                }
            }
            Err(error) => {
                let mut coordinator = self.coordinator.lock().await;
                let _ = coordinator.mark_submission_uncertain(&intent.client_order_id);
                warn!(
                    local_intent_id = %intent.client_order_id,
                    error = %error,
                    submission_state = ?SubmissionState::OutcomeUncertain,
                    "[phase4-execution] POST outcome ambiguous; blind retry prohibited"
                );
                ExecutionAttempt::OutcomeUncertain
            }
        }
    }

    async fn evaluate_gate(
        &self,
        live_execution_enabled: bool,
        intent: &OrderIntent,
        signals: ExecutionSignals,
        preflight: Option<&ExecutionPreflight>,
    ) -> ExecutionGateDecision {
        let (registry_ready, intent_submission_clear) = {
            let coordinator = self.coordinator.lock().await;
            (
                coordinator.status() == RegistryStatus::Ready,
                coordinator.order(&intent.client_order_id).is_none(),
            )
        };
        let client_ready = self.client.is_some();
        let balance_available = preflight.map(|value| value.balance_sufficient_for(intent));
        let allowance_available = preflight.map(|value| value.allowance_sufficient_for(intent));
        let closed_only = preflight.map(|value| value.closed_only);
        evaluate_execution_gate(
            live_execution_enabled,
            ExecutionPrerequisites {
                account_ready: signals.account_ready,
                ledger_ready: signals.ledger_ready,
                signer_ready: client_ready,
                auth_ready: client_ready,
                kill_switch: self.kill_switch(),
                balance_available,
                allowance_available,
                closed_only,
                daily_loss_clear: signals
                    .daily_pnl_known
                    .then_some(!signals.daily_loss_limit_reached),
                market_feed_healthy: signals.market_feed_healthy,
                reference_feed_healthy: signals.reference_feed_healthy,
                book_valid: signals.book_valid,
                book_fresh: signals.book_fresh,
                risk_accepted: signals.risk_accepted,
                order_intent_valid: intent.validate().is_ok(),
                registry_ready,
                intent_submission_clear,
            },
        )
    }

    fn state_epoch_unchanged(&self, signals: ExecutionSignals) -> bool {
        let accounting_same = self
            .accounting_rx
            .as_ref()
            .map(|rx| rx.borrow().fills_applied == signals.accounting_fill_epoch)
            .unwrap_or(false);
        let reference_same = self
            .reference_book_rx
            .borrow()
            .as_ref()
            .map(|book| book.last_update_id == signals.reference_book_update_id)
            .unwrap_or(false);
        let market_same = self
            .market_book_rx
            .borrow()
            .as_ref()
            .map(|book| book.last_update_id == signals.market_book_update_id)
            .unwrap_or(false);
        accounting_same && reference_same && market_same
    }

    async fn abort_signing(&self, local_intent_id: &str) {
        let mut coordinator = self.coordinator.lock().await;
        if let Err(error) = coordinator.abort_signing(local_intent_id) {
            let _ = coordinator.poison();
            warn!(
                local_intent_id = %local_intent_id,
                error = %error,
                "[phase4-execution] failed to abort pre-transport signing state"
            );
        }
    }

    pub async fn cancel_managed_open_orders(&self) {
        self.activate_kill_switch();
        let open: Vec<(String, String)> = {
            let coordinator = self.coordinator.lock().await;
            coordinator
                .managed_orders()
                .filter(|record| {
                    matches!(
                        record.authoritative_state,
                        Some(
                            AuthoritativeOrderState::Open
                                | AuthoritativeOrderState::PartiallyFilled
                        )
                    ) && record.cancel_state == CancelState::NotRequested
                })
                .filter_map(|record| {
                    record
                        .venue_order_id
                        .as_ref()
                        .map(|venue| (record.local_intent_id.clone(), venue.clone()))
                })
                .collect()
        };

        let Some(client) = &self.client else {
            let mut coordinator = self.coordinator.lock().await;
            if !open.is_empty() {
                let _ = coordinator.poison();
            }
            return;
        };

        for (local_id, venue_id) in open {
            {
                let mut coordinator = self.coordinator.lock().await;
                if let Err(error) = coordinator.request_cancel(&local_id) {
                    warn!(
                        local_intent_id = %local_id,
                        venue_order_id = %venue_id,
                        error = %error,
                        "[phase4-execution] kill-switch cancel request could not be registered"
                    );
                    let _ = coordinator.poison();
                    continue;
                }
            }
            match client.cancel_order(&venue_id).await {
                Ok(receipt) if receipt.canceled => {
                    let mut coordinator = self.coordinator.lock().await;
                    if let Err(error) = coordinator.cancel_acknowledged(&local_id) {
                        warn!(
                            local_intent_id = %local_id,
                            venue_order_id = %venue_id,
                            error = %error,
                            "[phase4-execution] cancel acknowledgement reconciliation failed"
                        );
                        let _ = coordinator.poison();
                    } else {
                        info!(
                            local_intent_id = %local_id,
                            venue_order_id = %venue_id,
                            cancel_state = ?CancelState::Acknowledged,
                            "[phase4-execution] cancel acknowledged; awaiting authoritative final state"
                        );
                    }
                }
                Ok(receipt) => {
                    let mut coordinator = self.coordinator.lock().await;
                    let _ = coordinator.cancel_rejected(&local_id);
                    warn!(
                        local_intent_id = %local_id,
                        venue_order_id = %venue_id,
                        reason = ?receipt.reason,
                        "[phase4-execution] venue did not acknowledge cancel"
                    );
                }
                Err(error) => {
                    let mut coordinator = self.coordinator.lock().await;
                    let _ = coordinator.cancel_uncertain(&local_id);
                    warn!(
                        local_intent_id = %local_id,
                        venue_order_id = %venue_id,
                        error = %error,
                        "[phase4-execution] cancel outcome uncertain"
                    );
                }
            }
        }
    }

    pub async fn shutdown(&self, cancel_open_orders: bool) {
        self.activate_kill_switch();
        if cancel_open_orders {
            self.cancel_managed_open_orders().await;
        }
        let coordinator = self.coordinator.lock().await;
        if let Err(error) = coordinator.persist() {
            warn!(error = %error, "[phase4-execution] final recovery-state persistence failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::{
        book::BookSnapshot,
        numeric::{Price, Qty},
        order::{MarketId, Side, TokenId},
    };
    use execution_engine::{LiquidityIntent, TimeInForce};

    fn intent() -> OrderIntent {
        OrderIntent {
            client_order_id: "local-canary".to_string(),
            market_id: MarketId::new("market"),
            token_id: TokenId::new("123"),
            side: Side::Bid,
            price: Price::from_f64(0.5),
            qty: Qty::from_f64(1.0),
            liquidity: LiquidityIntent::Taker,
            time_in_force: TimeInForce::FillOrKill,
            created_at: Timestamp(1),
            expires_at: None,
        }
    }

    #[tokio::test]
    async fn ordinary_decision_cannot_reach_transport() {
        let coordinator = Arc::new(Mutex::new(ExecutionCoordinator::new()));
        {
            let mut guard = coordinator.lock().await;
            guard
                .complete_reconciliation(execution_engine::ReconciliationCheckpoint {
                    reconciled_at: Timestamp(1),
                    trade_after_secs: 0,
                    boundary_trade_ids: vec![],
                })
                .unwrap();
        }
        let (_, accounting_rx) = watch::channel(PortfolioSnapshot::default());
        let (_, reference_book_rx) = watch::channel(Some(BookSnapshot {
            last_update_id: 7,
            ..BookSnapshot::default()
        }));
        let (_, market_book_rx) = watch::channel(Some(BookSnapshot {
            last_update_id: 9,
            ..BookSnapshot::default()
        }));
        let runtime = ExecutionRuntime::new(
            false,
            false,
            coordinator,
            None,
            Some(accounting_rx),
            reference_book_rx,
            market_book_rx,
        );
        let result = runtime
            .consider_decision(
                intent(),
                ExecutionSignals {
                    account_ready: true,
                    ledger_ready: true,
                    daily_pnl_known: true,
                    daily_loss_limit_reached: false,
                    market_feed_healthy: true,
                    reference_feed_healthy: true,
                    book_valid: true,
                    book_fresh: true,
                    risk_accepted: true,
                    accounting_fill_epoch: 0,
                    reference_book_update_id: 7,
                    market_book_update_id: 9,
                },
            )
            .await;
        assert_eq!(
            result,
            ExecutionAttempt::Blocked(ExecutionGateReason::LiveExecutionDisabled)
        );
    }
}
