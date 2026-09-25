use crate::{config::Phase2Config, orchestrator::Orchestrator};
use core_types::order::{MarketId, TokenId};
use intelligence_engine::{
    ActionSide, DecisionEngine, DecisionRequest, PolymarketState, ReferenceTracker,
    ReturnLinearModel, RiskDecision, ShadowRecorder,
};
use market_polymarket::user_feed::AccountState;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::Notify,
    task::JoinHandle,
    time::{interval, MissedTickBehavior},
};
use tracing::{debug, info};

pub fn spawn_shadow_runtime(
    cfg: Phase2Config,
    binance_symbol: String,
    market_id: String,
    token_id: String,
    orchestrator: &Orchestrator,
    shutdown: Arc<Notify>,
) -> JoinHandle<()> {
    let binance_book_rx = orchestrator.binance_book_rx.clone();
    let binance_health_rx = orchestrator.binance_health_rx.clone();
    let poly_book_rx = orchestrator.poly_book_rx.clone();
    let poly_tick_size_rx = orchestrator.poly_tick_size_rx.clone();
    let poly_health_rx = orchestrator.poly_health_rx.clone();
    let poly_account_state_rx = orchestrator.poly_account_state_rx.clone();

    tokio::spawn(async move {
        let model =
            ReturnLinearModel::new(cfg.base_probability, cfg.probability_raw_per_return_ppm);
        let engine = DecisionEngine::new(model, cfg.risk);
        let mut tracker = ReferenceTracker::new(cfg.reference_window);
        let mut recorder = ShadowRecorder::default();
        let mut ticker = interval(Duration::from_millis(cfg.decision_interval_ms.max(10)));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker.tick().await;

        info!(
            "[phase2-shadow] started interval_ms={} fee_known={}",
            cfg.decision_interval_ms, cfg.fee_schedule.known
        );

        loop {
            tokio::select! {
                _ = shutdown.notified() => {
                    info!("[phase2-shadow] stopped records={}", recorder.len());
                    break;
                }
                _ = ticker.tick() => {
                    let binance_book = match binance_book_rx.borrow().clone() {
                        Some(book) => book,
                        None => continue,
                    };
                    let poly_book = match poly_book_rx.borrow().clone() {
                        Some(book) => book,
                        None => continue,
                    };

                    let now_ms = core_types::numeric::Timestamp::now_ms().as_ms();
                    let reference = match tracker.observe(
                        binance_symbol.clone(),
                        &binance_book,
                        binance_health_rx.borrow().status,
                        now_ms,
                        cfg.risk.max_reference_age_ms,
                    ) {
                        Ok(state) => state,
                        Err(err) => {
                            debug!("[phase2-shadow] reference unavailable: {}", err);
                            continue;
                        }
                    };

                    let tick_size = *poly_tick_size_rx.borrow();
                    let market = match PolymarketState::from_book(
                        MarketId::new(market_id.clone()),
                        TokenId::new(token_id.clone()),
                        poly_book,
                        poly_health_rx.borrow().status,
                        tick_size,
                        cfg.fee_schedule,
                    ) {
                        Ok(state) => state,
                        Err(err) => {
                            debug!("[phase2-shadow] market unavailable: {}", err);
                            continue;
                        }
                    };

                    let account_ready = poly_account_state_rx
                        .as_ref()
                        .map(|rx| *rx.borrow() == AccountState::Ready)
                        .unwrap_or(false);

                    for side in [ActionSide::BuyYes, ActionSide::SellYes] {
                        let result = engine.evaluate(DecisionRequest {
                            now_ms,
                            reference: &reference,
                            market: &market,
                            account_ready,
                            daily_loss_limit_reached: false,
                            side,
                            qty: cfg.shadow_qty,
                            market_exposure: core_types::numeric::Qty::ZERO,
                            total_exposure: core_types::numeric::Qty::ZERO,
                            latency_allowance: cfg.latency_allowance,
                            safety_buffer: cfg.safety_buffer,
                        });

                        let model_version = result.model.as_ref()
                            .map(|m| m.model_version.as_str())
                            .unwrap_or("unavailable");
                        let fair_raw = result.model.as_ref().map(|m| m.fair_probability.raw());
                        let confidence_raw = result.model.as_ref().map(|m| m.confidence.raw());
                        let economics = result.costs.map(|c| (
                            c.gross_edge.raw(),
                            c.fee_total.raw(),
                            c.fee_per_share.raw(),
                            c.slippage_per_share.raw(),
                            c.latency_allowance.raw(),
                            c.safety_buffer.raw(),
                            c.net_edge.raw(),
                        ));
                        debug!(
                            side = ?side,
                            model_version = model_version,
                            fair_probability_raw = ?fair_raw,
                            confidence_raw = ?confidence_raw,
                            model_error = ?result.shadow.model_error,
                            reference_age_ms = result.shadow.reference_age_ms,
                            market_age_ms = result.shadow.market_age_ms,
                            risk = ?result.risk,
                            rejection_reason = ?result.shadow.rejection_reason,
                            economics = ?economics,
                            "phase2 shadow decision"
                        );
                        recorder.push(result.shadow);

                        if recorder.len() % 100 == 0 {
                            let allowed = matches!(result.risk, RiskDecision::Allowed);
                            info!(
                                shadow_decision_count = recorder.len(),
                                last_allowed = allowed,
                                fee_known = cfg.fee_schedule.known,
                                "phase2 shadow decision count"
                            );
                        }
                    }
                }
            }
        }
    })
}
