use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPrerequisites {
    pub account_ready: bool,
    pub ledger_ready: bool,
    pub signer_ready: bool,
    pub auth_ready: bool,
    pub kill_switch: bool,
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
        }
    }

    #[test]
    fn live_execution_disabled_fails_closed() {
        assert_eq!(
            evaluate_execution_gate(false, ready()),
            ExecutionGateDecision::Rejected(ExecutionGateReason::LiveExecutionDisabled)
        );
    }

    #[test]
    fn each_missing_prerequisite_fails_closed() {
        let cases = [
            (
                ExecutionPrerequisites {
                    account_ready: false,
                    ..ready()
                },
                ExecutionGateReason::AccountNotReady,
            ),
            (
                ExecutionPrerequisites {
                    ledger_ready: false,
                    ..ready()
                },
                ExecutionGateReason::LedgerNotReady,
            ),
            (
                ExecutionPrerequisites {
                    signer_ready: false,
                    ..ready()
                },
                ExecutionGateReason::SignerNotReady,
            ),
            (
                ExecutionPrerequisites {
                    auth_ready: false,
                    ..ready()
                },
                ExecutionGateReason::AuthNotReady,
            ),
        ];
        for (input, reason) in cases {
            assert_eq!(
                evaluate_execution_gate(true, input),
                ExecutionGateDecision::Rejected(reason)
            );
        }
    }

    #[test]
    fn kill_switch_blocks_execution() {
        let input = ExecutionPrerequisites {
            kill_switch: true,
            ..ready()
        };
        assert_eq!(
            evaluate_execution_gate(true, input),
            ExecutionGateDecision::Rejected(ExecutionGateReason::KillSwitch)
        );
    }
}
