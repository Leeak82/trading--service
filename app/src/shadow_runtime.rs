use crate::{
    config::{Phase2Config, Phase3Config},
    execution_runtime::{ExecutionRuntime, ExecutionSignals},
    orchestrator::Orchestrator,
};
use core_types::{
    numeric::Timestamp,
    order::{MarketId, Side, TokenId},
};
use execution_engine::{
    LedgerStatus, LiquidityIntent, OrderIntent, PortfolioSnapshot, TimeInForce,
};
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

pub struct ShadowRuntimeConfig {
    pub phase2: Phase2Config,
    pub phase3: Phase3Config,
    pub binance_symbol: String,
    pub market_id: String,
    pub token_id: String,
}

pub fn spawn_shadow_runtime(
    runtime_cfg: ShadowRuntimeConfig,
    orchestrator: &Orchestrator,
    accounting_rx: Option<tokio::sync::watch::Receiver<PortfolioSnapshot>>,
    execution_runtime: Arc<ExecutionRuntime>,
    shutdown: Arc<Notify>,
) -> JoinHandle<()> {
    let ShadowRuntimeConfig {
        phase2: cfg,
        phase3: phase3_cfg,
        binance_symbol,
        market_id,
        token_id,
    } = runtime_cfg;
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

                    let user_account_ready = poly_account_state_rx
                        .as_ref()
                        .map(|rx| *rx.borrow() == AccountState::Ready)
                        .unwrap_or(false);
                    let accounting = accounting_rx
                        .as_ref()
                        .map(|rx| rx.borrow().clone())
                        .unwrap_or_default();
                    let accounting_ready = accounting.status == LedgerStatus::Ready;
                    let account_ready = user_account_ready && accounting_ready;
                    let target_market = MarketId::new(market_id.clone());
                    let market_exposure = accounting.market_exposure(&target_market);
                    let total_exposure = accounting.gross_exposure;
                    let daily_loss_limit_reached =
                        accounting.daily_loss_limit_reached(phase3_cfg.max_daily_loss);

                    for side in [ActionSide::BuyYes, ActionSide::SellYes] {
                        let result = engine.evaluate(DecisionRequest {
                            now_ms,
                            reference: &reference,
                            market: &market,
                            account_ready,
                            daily_loss_limit_reached,
                            side,
                            qty: cfg.shadow_qty,
                            market_exposure,
                            total_exposure,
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
                        if matches!(result.risk, RiskDecision::Allowed) {
                            if let Some(costs) = result.costs {
                                let (order_side, side_label) = match side {
                                    ActionSide::BuyYes => (Side::Bid, "buy"),
                                    ActionSide::SellYes => (Side::Ask, "sell"),
                                };
                                let intent = OrderIntent {
                                    client_order_id: format!(
                                        "decision-{now_ms}-{side_label}-{}-{}",
                                        binance_book.last_update_id,
                                        market.book.last_update_id
                                    ),
                                    market_id: MarketId::new(market_id.clone()),
                                    token_id: TokenId::new(token_id.clone()),
                                    side: order_side,
                                    price: costs.execution.worst_price,
                                    qty: cfg.shadow_qty,
                                    liquidity: LiquidityIntent::Taker,
                                    time_in_force: TimeInForce::FillOrKill,
                                    created_at: Timestamp(now_ms),
                                    expires_at: None,
                                };
                                let book_fresh = reference.timestamp.as_ms() <= now_ms
                                    && market.timestamp.as_ms() <= now_ms
                                    && reference.age_ms(now_ms) <= cfg.risk.max_reference_age_ms
                                    && market.age_ms(now_ms) <= cfg.risk.max_market_age_ms;
                                let attempt = execution_runtime
                                    .consider_decision(
                                        intent,
                                        ExecutionSignals {
                                            account_ready,
                                            ledger_ready: accounting_ready,
                                            daily_pnl_known: accounting.daily_pnl_known,
                                            daily_loss_limit_reached,
                                            market_feed_healthy: market.feed_status.is_usable(),
                                            reference_feed_healthy: reference.feed_status.is_usable(),
                                            book_valid: market.book_valid && reference.book_valid,
                                            book_fresh,
                                            risk_accepted: true,
                                            accounting_fill_epoch: accounting.fills_applied,
                                            reference_book_update_id: binance_book.last_update_id,
                                            market_book_update_id: market.book.last_update_id,
                                        },
                                    )
                                    .await;
                                debug!(
                                    side = ?side,
                                    execution_attempt = ?attempt,
                                    "[phase4-execution] allowed decision reached execution gate"
                                );
                            }
                        }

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
