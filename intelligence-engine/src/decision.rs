use crate::{
    economics::{calculate_executable_edge, ActionSide, CostBreakdown, EconError},
    model::{ModelError, ModelOutput, ProbabilityModel},
    probability::Edge,
    risk::{evaluate_risk, RiskCheckInput, RiskConfig, RiskDecision, RiskRejectionReason},
    shadow::ShadowRecord,
    state::{PolymarketState, ReferenceState},
};
use core_types::numeric::{Price, Qty, Timestamp};

pub struct DecisionRequest<'a> {
    pub now_ms: u64,
    pub reference: &'a ReferenceState,
    pub market: &'a PolymarketState,
    pub account_ready: bool,
    pub daily_loss_limit_reached: bool,
    pub side: ActionSide,
    pub qty: Qty,
    pub market_exposure: Qty,
    pub total_exposure: Qty,
    pub latency_allowance: Price,
    pub safety_buffer: Price,
}

#[derive(Debug, Clone)]
pub struct DecisionResult {
    pub risk: RiskDecision,
    pub model: Option<ModelOutput>,
    pub costs: Option<CostBreakdown>,
    pub shadow: ShadowRecord,
}

pub struct DecisionEngine<M: ProbabilityModel> {
    model: M,
    risk: RiskConfig,
}

impl<M: ProbabilityModel> DecisionEngine<M> {
    pub fn new(model: M, risk: RiskConfig) -> Self {
        Self { model, risk }
    }

    pub fn evaluate(&self, req: DecisionRequest<'_>) -> DecisionResult {
        // Fail closed before invoking the model: stale, unhealthy, or invalid state
        // is never allowed into model logic.
        let states_usable_for_model = req
            .reference
            .is_usable_at(req.now_ms, self.risk.max_reference_age_ms)
            && req
                .market
                .is_usable_at(req.now_ms, self.risk.max_market_age_ms);

        let model_result =
            states_usable_for_model.then(|| self.model.evaluate(req.reference, req.market));
        let (model, model_error, model_available, invalid_probability) = match model_result {
            Some(Ok(m)) => (Some(m), None, true, false),
            Some(Err(err)) => (
                None,
                Some(err),
                false,
                matches!(err, ModelError::OutOfRange),
            ),
            None => (None, None, false, false),
        };

        let cost_result = if req.market.fee_schedule.known {
            model.as_ref().map(|m| {
                calculate_executable_edge(
                    m.fair_probability,
                    &req.market.book,
                    req.market.fee_schedule,
                    req.side,
                    req.qty,
                    req.latency_allowance,
                    req.safety_buffer,
                )
            })
        } else {
            None
        };

        let (costs, depth_available) = match cost_result {
            Some(Ok(c)) => (Some(c), true),
            Some(Err(
                EconError::InsufficientLiquidity { .. }
                | EconError::InvalidBook
                | EconError::InvalidQuantity,
            )) => (None, false),
            None => (None, false),
        };

        let net_edge = costs
            .map(|c| c.net_edge)
            .unwrap_or_else(|| Edge::from_raw(0));
        let mut risk = evaluate_risk(
            &self.risk,
            RiskCheckInput {
                now_ms: req.now_ms,
                reference: req.reference,
                market: req.market,
                account_ready: req.account_ready,
                fee_schedule_known: req.market.fee_schedule.known,
                depth_available,
                model_available,
                invalid_probability,
                daily_loss_limit_reached: req.daily_loss_limit_reached,
                net_edge,
                slippage_per_share: costs.map(|c| c.slippage_per_share).unwrap_or(Price::MAX),
                proposed_qty: req.qty,
                market_exposure: req.market_exposure,
                total_exposure: req.total_exposure,
            },
        );

        if req.market.fee_schedule.known && model_available && !depth_available {
            risk = RiskDecision::Rejected(RiskRejectionReason::InsufficientDepth);
        }

        let rejection_reason = match risk {
            RiskDecision::Allowed => None,
            RiskDecision::Rejected(reason) => Some(reason),
        };
        let shadow = ShadowRecord {
            recorded_at: Timestamp(req.now_ms),
            reference: req.reference.clone(),
            reference_age_ms: req.reference.age_ms(req.now_ms),
            market: req.market.clone(),
            market_age_ms: req.market.age_ms(req.now_ms),
            model: model.clone(),
            model_error,
            side: req.side,
            requested_qty: req.qty,
            costs,
            risk_decision: risk,
            rejection_reason,
        };

        DecisionResult {
            risk,
            model,
            costs,
            shadow,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{economics::FeeSchedule, model::ReturnLinearModel, probability::Probability};
    use core_types::{
        book::{BookLevel, BookSnapshot},
        feed::FeedStatus,
        numeric::Price,
        order::{MarketId, TokenId},
    };

    fn book(qty: f64) -> BookSnapshot {
        BookSnapshot {
            bids: vec![BookLevel::new(Price::from_f64(0.49), Qty::from_f64(qty))],
            asks: vec![BookLevel::new(Price::from_f64(0.51), Qty::from_f64(qty))],
            last_update_id: 1,
            captured_at_ms: 100,
        }
    }

    fn engine() -> DecisionEngine<ReturnLinearModel> {
        DecisionEngine::new(
            ReturnLinearModel::new(Probability::from_raw(600_000_000).unwrap(), 0),
            RiskConfig {
                max_reference_age_ms: 100,
                max_market_age_ms: 100,
                min_net_edge: Edge::from_raw(10_000_000),
                max_slippage_per_share: Price::from_f64(0.02),
                max_order_qty: Qty::from_f64(10.0),
                max_market_exposure: Qty::from_f64(20.0),
                max_total_exposure: Qty::from_f64(30.0),
                kill_switch: false,
            },
        )
    }

    fn states(qty: f64) -> (ReferenceState, PolymarketState) {
        let b = book(qty);
        let r = ReferenceState::from_book("BTCUSDT", &b, FeedStatus::Live, 0, 0).unwrap();
        let p = PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            b,
            FeedStatus::Live,
            None,
            FeeSchedule::fee_free(),
        )
        .unwrap();
        (r, p)
    }

    #[test]
    fn accepted_decision_creates_shadow_record() {
        let (r, p) = states(100.0);
        let result = engine().evaluate(DecisionRequest {
            now_ms: 150,
            reference: &r,
            market: &p,
            account_ready: true,
            daily_loss_limit_reached: false,
            side: ActionSide::BuyYes,
            qty: Qty::from_f64(5.0),
            market_exposure: Qty::ZERO,
            total_exposure: Qty::ZERO,
            latency_allowance: Price::ZERO,
            safety_buffer: Price::ZERO,
        });
        assert_eq!(result.risk, RiskDecision::Allowed);
        assert!(result.shadow.model.is_some());
        assert!(result.shadow.model_error.is_none());
        assert!(result.shadow.costs.is_some());
        assert!(result.shadow.rejection_reason.is_none());
        assert_eq!(result.shadow.reference_age_ms, 50);
        assert_eq!(result.shadow.market_age_ms, 50);
    }

    #[test]
    fn rejected_decision_records_reason() {
        let (r, p) = states(1.0);
        let result = engine().evaluate(DecisionRequest {
            now_ms: 150,
            reference: &r,
            market: &p,
            account_ready: true,
            daily_loss_limit_reached: false,
            side: ActionSide::BuyYes,
            qty: Qty::from_f64(5.0),
            market_exposure: Qty::ZERO,
            total_exposure: Qty::ZERO,
            latency_allowance: Price::ZERO,
            safety_buffer: Price::ZERO,
        });
        assert_eq!(
            result.risk,
            RiskDecision::Rejected(RiskRejectionReason::InsufficientDepth)
        );
        assert_eq!(result.shadow.risk_decision, result.risk);
        assert_eq!(
            result.shadow.rejection_reason,
            Some(RiskRejectionReason::InsufficientDepth)
        );
    }

    struct PanicModel;

    impl ProbabilityModel for PanicModel {
        fn version(&self) -> &str {
            "panic-if-called"
        }

        fn evaluate(
            &self,
            _reference: &ReferenceState,
            _market: &PolymarketState,
        ) -> Result<ModelOutput, ModelError> {
            panic!("stale/unusable state entered model");
        }
    }

    #[test]
    fn stale_state_never_enters_model() {
        let (mut r, p) = states(100.0);
        r.timestamp = Timestamp(1);
        let e = DecisionEngine::new(
            PanicModel,
            RiskConfig {
                max_reference_age_ms: 100,
                max_market_age_ms: 100,
                min_net_edge: Edge::from_raw(10_000_000),
                max_slippage_per_share: Price::from_f64(0.02),
                max_order_qty: Qty::from_f64(10.0),
                max_market_exposure: Qty::from_f64(20.0),
                max_total_exposure: Qty::from_f64(30.0),
                kill_switch: false,
            },
        );
        let result = e.evaluate(DecisionRequest {
            now_ms: 500,
            reference: &r,
            market: &p,
            account_ready: true,
            daily_loss_limit_reached: false,
            side: ActionSide::BuyYes,
            qty: Qty::from_f64(5.0),
            market_exposure: Qty::ZERO,
            total_exposure: Qty::ZERO,
            latency_allowance: Price::ZERO,
            safety_buffer: Price::ZERO,
        });
        assert_eq!(
            result.risk,
            RiskDecision::Rejected(RiskRejectionReason::ReferenceStateStale)
        );
        assert!(result.model.is_none());
    }
}
