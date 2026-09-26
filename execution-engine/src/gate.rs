use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPrerequisites {
    pub account_ready: bool,
    pub ledger_ready: bool,
    pub signer_ready: bool,
    pub auth_ready: bool,
    pub kill_switch: bool,
    pub balance_available: Option<bool>,
    pub allowance_available: Option<bool>,
    pub closed_only: Option<bool>,
    pub daily_loss_clear: Option<bool>,
    pub market_feed_healthy: bool,
    pub reference_feed_healthy: bool,
    pub book_valid: bool,
    pub book_fresh: bool,
    pub risk_accepted: bool,
    pub order_intent_valid: bool,
    pub registry_ready: bool,
    pub intent_submission_clear: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionGateDecision {
    Allowed,
    Rejected(ExecutionGateReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionGateReason {
    LiveExecutionDisabled,
    KillSwitch,
    AccountNotReady,
    LedgerNotReady,
    SignerNotReady,
    AuthNotReady,
    BalanceUnknown,
    BalanceInsufficient,
    AllowanceUnknown,
    AllowanceInsufficient,
    ClosedOnlyUnknown,
    ClosedOnly,
    DailyLossUnknown,
    DailyLossGuard,
    MarketFeedUnhealthy,
    ReferenceFeedUnhealthy,
    BookInvalid,
    BookStale,
    RiskRejected,
    InvalidOrderIntent,
    RegistryUncertain,
    IntentSubmissionUnresolved,
    StateChangedDuringPreparation,
}

pub fn evaluate_execution_gate(
    live_execution_enabled: bool,
    prerequisites: ExecutionPrerequisites,
) -> ExecutionGateDecision {
    use ExecutionGateDecision::{Allowed, Rejected};
    use ExecutionGateReason::*;

    if !live_execution_enabled {
        return Rejected(LiveExecutionDisabled);
    }
    if prerequisites.kill_switch {
        return Rejected(KillSwitch);
    }
    if !prerequisites.account_ready {
        return Rejected(AccountNotReady);
    }
    if !prerequisites.ledger_ready {
        return Rejected(LedgerNotReady);
    }
    if !prerequisites.signer_ready {
        return Rejected(SignerNotReady);
    }
    if !prerequisites.auth_ready {
        return Rejected(AuthNotReady);
    }
    match prerequisites.balance_available {
        None => return Rejected(BalanceUnknown),
        Some(false) => return Rejected(BalanceInsufficient),
        Some(true) => {}
    }
    match prerequisites.allowance_available {
        None => return Rejected(AllowanceUnknown),
        Some(false) => return Rejected(AllowanceInsufficient),
        Some(true) => {}
    }
    match prerequisites.closed_only {
        None => return Rejected(ClosedOnlyUnknown),
        Some(true) => return Rejected(ClosedOnly),
        Some(false) => {}
    }
    match prerequisites.daily_loss_clear {
        None => return Rejected(DailyLossUnknown),
        Some(false) => return Rejected(DailyLossGuard),
        Some(true) => {}
    }
    if !prerequisites.market_feed_healthy {
        return Rejected(MarketFeedUnhealthy);
    }
    if !prerequisites.reference_feed_healthy {
        return Rejected(ReferenceFeedUnhealthy);
    }
    if !prerequisites.book_valid {
        return Rejected(BookInvalid);
    }
    if !prerequisites.book_fresh {
        return Rejected(BookStale);
    }
    if !prerequisites.risk_accepted {
        return Rejected(RiskRejected);
    }
    if !prerequisites.order_intent_valid {
        return Rejected(InvalidOrderIntent);
    }
    if !prerequisites.registry_ready {
        return Rejected(RegistryUncertain);
    }
    if !prerequisites.intent_submission_clear {
        return Rejected(IntentSubmissionUnresolved);
    }
    Allowed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready() -> ExecutionPrerequisites {
        ExecutionPrerequisites {
            account_ready: true,
            ledger_ready: true,
            signer_ready: true,
            auth_ready: true,
            kill_switch: false,
            balance_available: Some(true),
            allowance_available: Some(true),
            closed_only: Some(false),
            daily_loss_clear: Some(true),
            market_feed_healthy: true,
            reference_feed_healthy: true,
            book_valid: true,
            book_fresh: true,
            risk_accepted: true,
            order_intent_valid: true,
            registry_ready: true,
            intent_submission_clear: true,
        }
    }

    fn rejected(input: ExecutionPrerequisites, reason: ExecutionGateReason) {
        assert_eq!(
            evaluate_execution_gate(true, input),
            ExecutionGateDecision::Rejected(reason)
        );
    }

    #[test]
    fn live_execution_disabled_fails_closed() {
        assert_eq!(
            evaluate_execution_gate(false, ready()),
            ExecutionGateDecision::Rejected(ExecutionGateReason::LiveExecutionDisabled)
        );
    }

    #[test]
    fn required_readiness_checks_fail_closed() {
        let mut input = ready();
        input.account_ready = false;
        rejected(input, ExecutionGateReason::AccountNotReady);

        let mut input = ready();
        input.ledger_ready = false;
        rejected(input, ExecutionGateReason::LedgerNotReady);

        let mut input = ready();
        input.signer_ready = false;
        rejected(input, ExecutionGateReason::SignerNotReady);

        let mut input = ready();
        input.auth_ready = false;
        rejected(input, ExecutionGateReason::AuthNotReady);
    }

    #[test]
    fn missing_or_insufficient_balance_blocks() {
        let mut input = ready();
        input.balance_available = None;
        rejected(input, ExecutionGateReason::BalanceUnknown);

        let mut input = ready();
        input.balance_available = Some(false);
        rejected(input, ExecutionGateReason::BalanceInsufficient);
    }

    #[test]
    fn missing_or_insufficient_allowance_blocks() {
        let mut input = ready();
        input.allowance_available = None;
        rejected(input, ExecutionGateReason::AllowanceUnknown);

        let mut input = ready();
        input.allowance_available = Some(false);
        rejected(input, ExecutionGateReason::AllowanceInsufficient);
    }

    #[test]
    fn closed_only_unknown_or_enabled_blocks() {
        let mut input = ready();
        input.closed_only = None;
        rejected(input, ExecutionGateReason::ClosedOnlyUnknown);

        let mut input = ready();
        input.closed_only = Some(true);
        rejected(input, ExecutionGateReason::ClosedOnly);
    }

    #[test]
    fn unknown_daily_pnl_or_loss_guard_blocks() {
        let mut input = ready();
        input.daily_loss_clear = None;
        rejected(input, ExecutionGateReason::DailyLossUnknown);

        let mut input = ready();
        input.daily_loss_clear = Some(false);
        rejected(input, ExecutionGateReason::DailyLossGuard);
    }

    #[test]
    fn market_and_reference_health_are_independent_gates() {
        let mut input = ready();
        input.market_feed_healthy = false;
        rejected(input, ExecutionGateReason::MarketFeedUnhealthy);

        let mut input = ready();
        input.reference_feed_healthy = false;
        rejected(input, ExecutionGateReason::ReferenceFeedUnhealthy);
    }

    #[test]
    fn book_risk_intent_and_registry_are_required() {
        let mut input = ready();
        input.book_valid = false;
        rejected(input, ExecutionGateReason::BookInvalid);

        let mut input = ready();
        input.book_fresh = false;
        rejected(input, ExecutionGateReason::BookStale);

        let mut input = ready();
        input.risk_accepted = false;
        rejected(input, ExecutionGateReason::RiskRejected);

        let mut input = ready();
        input.order_intent_valid = false;
        rejected(input, ExecutionGateReason::InvalidOrderIntent);

        let mut input = ready();
        input.registry_ready = false;
        rejected(input, ExecutionGateReason::RegistryUncertain);

        let mut input = ready();
        input.intent_submission_clear = false;
        rejected(input, ExecutionGateReason::IntentSubmissionUnresolved);
    }

    #[test]
    fn kill_switch_blocks_execution() {
        let input = ExecutionPrerequisites {
            kill_switch: true,
            ..ready()
        };
        rejected(input, ExecutionGateReason::KillSwitch);
    }

    #[test]
    fn all_checks_must_pass() {
        assert_eq!(
            evaluate_execution_gate(true, ready()),
            ExecutionGateDecision::Allowed
        );
    }
}
