use crate::{
    probability::Edge,
    state::{PolymarketState, ReferenceState},
};
use core_types::numeric::{Price, Qty};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskConfig {
    pub max_reference_age_ms: u64,
    pub max_market_age_ms: u64,
    pub min_net_edge: Edge,
    pub max_slippage_per_share: Price,
    pub max_order_qty: Qty,
    pub max_market_exposure: Qty,
    pub max_total_exposure: Qty,
    pub kill_switch: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct RiskCheckInput<'a> {
    pub now_ms: u64,
    pub reference: &'a ReferenceState,
    pub market: &'a PolymarketState,
    pub account_ready: bool,
    pub fee_schedule_known: bool,
    pub depth_available: bool,
    pub model_available: bool,
    pub invalid_probability: bool,
    pub daily_loss_limit_reached: bool,
    pub net_edge: Edge,
    pub slippage_per_share: Price,
    pub proposed_qty: Qty,
    pub market_exposure: Qty,
    pub total_exposure: Qty,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RiskRejectionReason {
    KillSwitch,
    ReferenceFeedUnhealthy,
    ReferenceStateStale,
    ReferenceBookInvalid,
    MarketFeedUnhealthy,
    MarketStateStale,
    MarketBookInvalid,
    AccountNotReady,
    FeeScheduleUnavailable,
    InvalidProbability,
    ModelUnavailable,
    DailyLossGuard,
    InsufficientDepth,
    SlippageLimit,
    EdgeBelowMinimum,
    OrderSizeLimit,
    MarketExposureLimit,
    TotalExposureLimit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RiskDecision {
    Allowed,
    Rejected(RiskRejectionReason),
}

pub fn evaluate_risk(cfg: &RiskConfig, input: RiskCheckInput<'_>) -> RiskDecision {
    use RiskRejectionReason::*;
    if cfg.kill_switch {
        return RiskDecision::Rejected(KillSwitch);
    }
    if !input.reference.feed_status.is_usable() {
        return RiskDecision::Rejected(ReferenceFeedUnhealthy);
    }
    if !input.reference.book_valid {
        return RiskDecision::Rejected(ReferenceBookInvalid);
    }
    if input.reference.timestamp.as_ms() > input.now_ms
        || input
            .now_ms
            .saturating_sub(input.reference.timestamp.as_ms())
            > cfg.max_reference_age_ms
    {
        return RiskDecision::Rejected(ReferenceStateStale);
    }

    if !input.market.feed_status.is_usable() {
        return RiskDecision::Rejected(MarketFeedUnhealthy);
    }
    if !input.market.book_valid {
        return RiskDecision::Rejected(MarketBookInvalid);
    }
    if input.market.timestamp.as_ms() > input.now_ms
        || input.now_ms.saturating_sub(input.market.timestamp.as_ms()) > cfg.max_market_age_ms
    {
        return RiskDecision::Rejected(MarketStateStale);
    }
    if !input.account_ready {
        return RiskDecision::Rejected(AccountNotReady);
    }
    if !input.fee_schedule_known {
        return RiskDecision::Rejected(FeeScheduleUnavailable);
    }
    if input.invalid_probability {
        return RiskDecision::Rejected(InvalidProbability);
    }
    if !input.model_available {
        return RiskDecision::Rejected(ModelUnavailable);
    }
    if input.daily_loss_limit_reached {
        return RiskDecision::Rejected(DailyLossGuard);
    }
    if !input.depth_available {
        return RiskDecision::Rejected(InsufficientDepth);
    }
    if input.slippage_per_share.raw() > cfg.max_slippage_per_share.raw() {
        return RiskDecision::Rejected(SlippageLimit);
    }
    if input.net_edge.raw() < cfg.min_net_edge.raw() {
        return RiskDecision::Rejected(EdgeBelowMinimum);
    }
    if input.proposed_qty.raw() > cfg.max_order_qty.raw() {
        return RiskDecision::Rejected(OrderSizeLimit);
    }
    if input
        .market_exposure
        .raw()
        .saturating_add(input.proposed_qty.raw())
        > cfg.max_market_exposure.raw()
    {
        return RiskDecision::Rejected(MarketExposureLimit);
    }
    if input
        .total_exposure
        .raw()
        .saturating_add(input.proposed_qty.raw())
        > cfg.max_total_exposure.raw()
    {
        return RiskDecision::Rejected(TotalExposureLimit);
    }
    RiskDecision::Allowed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{economics::FeeSchedule, probability::Edge};
    use core_types::{
        book::{BookLevel, BookSnapshot},
        feed::FeedStatus,
        numeric::Price,
        order::{MarketId, TokenId},
    };

    fn states(ts: u64) -> (ReferenceState, PolymarketState) {
        let book = BookSnapshot {
            bids: vec![BookLevel::new(Price::from_f64(0.49), Qty::from_f64(100.0))],
            asks: vec![BookLevel::new(Price::from_f64(0.51), Qty::from_f64(100.0))],
            last_update_id: 1,
            captured_at_ms: ts,
        };
        let r = ReferenceState::from_book("BTCUSDT", &book, FeedStatus::Live, 0, 0).unwrap();
        let p = PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            book,
            FeedStatus::Live,
            None,
            FeeSchedule::fee_free(),
        )
        .unwrap();
        (r, p)
    }

    fn cfg() -> RiskConfig {
        RiskConfig {
            max_reference_age_ms: 100,
            max_market_age_ms: 100,
            min_net_edge: Edge::from_raw(10_000_000),
            max_slippage_per_share: Price::from_f64(0.02),
            max_order_qty: Qty::from_f64(10.0),
            max_market_exposure: Qty::from_f64(20.0),
            max_total_exposure: Qty::from_f64(30.0),
            kill_switch: false,
        }
    }

    fn input<'a>(r: &'a ReferenceState, p: &'a PolymarketState, now: u64) -> RiskCheckInput<'a> {
        RiskCheckInput {
            now_ms: now,
            reference: r,
            market: p,
            account_ready: true,
            fee_schedule_known: true,
            depth_available: true,
            model_available: true,
            invalid_probability: false,
            daily_loss_limit_reached: false,
            net_edge: Edge::from_raw(20_000_000),
            slippage_per_share: Price::ZERO,
            proposed_qty: Qty::from_f64(5.0),
            market_exposure: Qty::ZERO,
            total_exposure: Qty::ZERO,
        }
    }

    #[test]
    fn stale_reference_rejected() {
        let (r, p) = states(100);
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 250)),
            RiskDecision::Rejected(RiskRejectionReason::ReferenceStateStale)
        );
    }
    #[test]
    fn account_not_ready_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.account_ready = false;
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::AccountNotReady)
        );
    }
    #[test]
    fn low_edge_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.net_edge = Edge::from_raw(1);
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::EdgeBelowMinimum)
        );
    }

    #[test]
    fn size_limit_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.proposed_qty = Qty::from_f64(11.0);
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::OrderSizeLimit)
        );
    }
    #[test]
    fn exposure_limit_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.market_exposure = Qty::from_f64(19.0);
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::MarketExposureLimit)
        );
    }
    #[test]
    fn valid_case_allowed() {
        let (r, p) = states(100);
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Allowed
        );
    }

    #[test]
    fn invalid_book_rejected() {
        let (mut r, p) = states(100);
        r.book_valid = false;
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::ReferenceBookInvalid)
        );
    }

    #[test]
    fn unhealthy_feed_rejected() {
        let (mut r, p) = states(100);
        r.feed_status = FeedStatus::Stale;
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::ReferenceFeedUnhealthy)
        );
    }
    #[test]
    fn stale_market_rejected() {
        let (r, p) = states(200);
        let mut stale = p.clone();
        stale.timestamp = core_types::numeric::Timestamp(50);
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &stale, 200)),
            RiskDecision::Rejected(RiskRejectionReason::MarketStateStale)
        );
    }
    #[test]
    fn future_dated_states_are_rejected() {
        let (mut r, mut p) = states(100);
        r.timestamp = core_types::numeric::Timestamp(200);
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::ReferenceStateStale)
        );

        r.timestamp = core_types::numeric::Timestamp(100);
        p.timestamp = core_types::numeric::Timestamp(200);
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::MarketStateStale)
        );
    }

    #[test]
    fn market_feed_unhealthy_rejected() {
        let (r, mut p) = states(100);
        p.feed_status = FeedStatus::Stale;
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::MarketFeedUnhealthy)
        );
    }
    #[test]
    fn market_book_invalid_rejected() {
        let (r, mut p) = states(100);
        p.book_valid = false;
        assert_eq!(
            evaluate_risk(&cfg(), input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::MarketBookInvalid)
        );
    }
    #[test]
    fn unknown_fee_schedule_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.fee_schedule_known = false;
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::FeeScheduleUnavailable)
        );
    }
    #[test]
    fn unavailable_model_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.model_available = false;
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::ModelUnavailable)
        );
    }

    #[test]
    fn invalid_probability_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.model_available = false;
        i.invalid_probability = true;
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::InvalidProbability)
        );
    }
    #[test]
    fn insufficient_depth_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.depth_available = false;
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::InsufficientDepth)
        );
    }
    #[test]
    fn daily_loss_guard_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.daily_loss_limit_reached = true;
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::DailyLossGuard)
        );
    }
    #[test]
    fn slippage_limit_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.slippage_per_share = Price::from_f64(0.03);
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::SlippageLimit)
        );
    }
    #[test]
    fn total_exposure_limit_rejected() {
        let (r, p) = states(100);
        let mut i = input(&r, &p, 150);
        i.total_exposure = Qty::from_f64(29.0);
        assert_eq!(
            evaluate_risk(&cfg(), i),
            RiskDecision::Rejected(RiskRejectionReason::TotalExposureLimit)
        );
    }
    #[test]
    fn kill_switch_rejected() {
        let (r, p) = states(100);
        let mut c = cfg();
        c.kill_switch = true;
        assert_eq!(
            evaluate_risk(&c, input(&r, &p, 150)),
            RiskDecision::Rejected(RiskRejectionReason::KillSwitch)
        );
    }
}
