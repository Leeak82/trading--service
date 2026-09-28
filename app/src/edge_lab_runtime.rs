use crate::{
    config::{Config, Phase2Config, Phase5Config},
    orchestrator::Orchestrator,
};
use core_types::{
    feed::{FeedHealth, FeedStatus},
    numeric::{Price, Qty, Timestamp},
    order::{MarketId, TokenId},
    TimedBookSnapshot, TopOfBookSource,
};
use edge_lab::{
    config_hash, Completion, CostStatus, DetectorError, ExecutionDelayMeasurement, ExperimentLock,
    ExperimentSession, ExperimentStore, ObservationRecord, OutcomeFollowupRecord,
    OutcomeMeasurement, ReactionDetector, ReferenceMoveDetector, SCHEMA_VERSION,
};
use intelligence_engine::{
    calculate_executable_edge, ActionSide, EconError, PolymarketState, ProbabilityModel,
    ReferenceTracker, ReturnLinearModel,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::Notify,
    task::JoinHandle,
    time::{interval, MissedTickBehavior},
};
use tracing::{debug, info};
use uuid::Uuid;

const EXECUTION_DELAY_TARGETS_MS: [u64; 6] = [25, 50, 100, 250, 500, 1_000];
const OUTCOME_TARGETS_MS: [u64; 7] = [100, 250, 500, 1_000, 2_000, 5_000, 10_000];
const OUTCOME_FINAL_GRACE_MS: u64 = 500;

pub struct EdgeLabRuntime {
    pub session_id: String,
    pub records_path: String,
    pub outcomes_path: String,
    pub shutdown: Arc<Notify>,
    pub task: JoinHandle<Result<(), String>>,
}

struct PendingObservation {
    record: ObservationRecord,
    reaction: ReactionDetector,
    started: Instant,
    guard: ObservationGuard,
    reference_guard: ReferenceObservationGuard,
    reaction_complete: bool,
    outcome_followup: PendingOutcomeFollowup,
}

struct PendingOutcomeFollowup {
    record: OutcomeFollowupRecord,
    started: Instant,
    detection_update_id: u64,
    guard: ObservationGuard,
    reference_guard: ReferenceObservationGuard,
}

#[derive(Debug, Clone)]
struct ObservationGuard {
    market_id: String,
    token_id: String,
    reconnect_count: u32,
    resync_count: u32,
}

#[derive(Debug, Clone)]
struct ReferenceObservationGuard {
    reconnect_count: u32,
    resync_count: u32,
    errors: u32,
}

impl ReferenceObservationGuard {
    fn new(health: &FeedHealth) -> Self {
        Self {
            reconnect_count: health.reconnect_count,
            resync_count: health.resync_count,
            errors: health.errors,
        }
    }

    fn invalidation_reason(&self, health: &FeedHealth) -> Option<&'static str> {
        if health.resync_count != self.resync_count {
            return Some("reference_resync_during_horizon");
        }
        if health.reconnect_count != self.reconnect_count {
            return Some("reference_reconnect_during_horizon");
        }
        if health.errors != self.errors {
            return Some("reference_error_during_horizon");
        }
        match health.status {
            FeedStatus::Live => None,
            FeedStatus::Stale => Some("reference_stale_during_horizon"),
            FeedStatus::Reconnecting => Some("reference_reconnect_during_horizon"),
            FeedStatus::Resyncing => Some("reference_resync_during_horizon"),
            _ => Some("reference_feed_unusable_during_horizon"),
        }
    }
}

impl ObservationGuard {
    fn new(market_id: &str, token_id: &str, health: &FeedHealth) -> Self {
        Self {
            market_id: market_id.to_string(),
            token_id: token_id.to_string(),
            reconnect_count: health.reconnect_count,
            resync_count: health.resync_count,
        }
    }

    fn invalidation_reason(
        &self,
        health: &FeedHealth,
        market_id: &str,
        token_id: &str,
    ) -> Option<&'static str> {
        if self.market_id != market_id || self.token_id != token_id {
            return Some("market_changed_during_horizon");
        }
        if health.resync_count != self.resync_count {
            return Some("market_resync_during_horizon");
        }
        if health.reconnect_count != self.reconnect_count {
            return Some("market_reconnect_during_horizon");
        }
        match health.status {
            FeedStatus::Live => None,
            FeedStatus::Stale => Some("market_stale_during_horizon"),
            FeedStatus::Reconnecting => Some("market_reconnect_during_horizon"),
            FeedStatus::Resyncing => Some("market_resync_during_horizon"),
            _ => Some("market_feed_unusable_during_horizon"),
        }
    }
}

pub fn spawn_edge_lab_runtime(
    cfg: &Config,
    orchestrator: &Orchestrator,
) -> Result<EdgeLabRuntime, String> {
    if !cfg.phase5.enabled {
        return Err("Phase 5 edge lab is disabled".to_string());
    }
    let (git_commit, git_tree, source_fingerprint, working_tree_dirty) = git_identity()?;
    let session_id = Uuid::new_v4().to_string();
    let experiment_lock =
        ExperimentLock::acquire(&cfg.phase5.state_dir, &session_id).map_err(|e| e.to_string())?;
    let mut store =
        ExperimentStore::open(&cfg.phase5.state_dir, &session_id).map_err(|e| e.to_string())?;
    let model = ReturnLinearModel::new(
        cfg.phase2.base_probability,
        cfg.phase2.probability_raw_per_return_ppm,
    );
    let model_version = model.version().to_string();
    let config_fingerprint = experiment_config_fingerprint(&cfg.phase2, &cfg.phase5);
    let start_time_ms = Timestamp::now_ms().as_ms();
    let machine = format!(
        "{}-{} host={}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string())
    );
    let mut session = ExperimentSession {
        schema_version: SCHEMA_VERSION,
        session_id: session_id.clone(),
        git_commit,
        git_tree,
        source_fingerprint,
        working_tree_dirty,
        model_version: model_version.clone(),
        config_hash: config_hash(&config_fingerprint),
        reference_symbol: cfg.binance_symbol.clone(),
        market_id: cfg.polymarket_market_id.clone(),
        token_id: cfg.polymarket_token_id.clone(),
        start_time_ms,
        stop_time_ms: None,
        software_version: env!("CARGO_PKG_VERSION").to_string(),
        observation_count: 0,
        invalid_excluded_count: 0,
        exclusion_counts: BTreeMap::new(),
        machine,
    };
    store.write_session(&session).map_err(|e| e.to_string())?;
    let records_path = store.records_path().display().to_string();
    let outcomes_path = store.outcomes_path().display().to_string();

    let phase2 = cfg.phase2.clone();
    let phase5 = cfg.phase5.clone();
    let binance_symbol = cfg.binance_symbol.clone();
    let market_id = cfg.polymarket_market_id.clone();
    let token_id = cfg.polymarket_token_id.clone();
    let mut binance_rx = orchestrator.binance_timed_book_rx.clone();
    let mut binance_health_rx = orchestrator.binance_health_rx.clone();
    let mut poly_rx = orchestrator.poly_timed_book_rx.clone();
    let mut poly_top_rx = orchestrator.poly_top_of_book_rx.clone();
    let mut poly_health_rx = orchestrator.poly_health_rx.clone();
    let poly_tick_size_rx = orchestrator.poly_tick_size_rx.clone();
    let shutdown = Arc::new(Notify::new());
    let task_shutdown = Arc::clone(&shutdown);

    let task = tokio::spawn(async move {
        let _experiment_lock = experiment_lock;
        let model = ReturnLinearModel::new(
            phase2.base_probability,
            phase2.probability_raw_per_return_ppm,
        );
        let mut reference_tracker = ReferenceTracker::new(phase2.reference_window);
        let mut move_detector =
            ReferenceMoveDetector::new(phase5.reference_move_ppm, phase5.min_event_separation_ms);
        let mut pending: Option<PendingObservation> = None;
        let mut outcome_followups: Vec<PendingOutcomeFollowup> = Vec::new();
        let mut timeout_tick = interval(Duration::from_millis(5));
        timeout_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        timeout_tick.tick().await;
        let mut outcome_tick = interval(Duration::from_millis(5));
        outcome_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        outcome_tick.tick().await;

        info!(
            session_id = %session.session_id,
            records_path = %store.records_path().display(),
            model_version = %model_version,
            "phase5 edge lab started in read-only mode"
        );

        loop {
            tokio::select! {
                _ = task_shutdown.notified() => {
                    if let Some(mut item) = pending.take() {
                        item.record.completion = Completion::Shutdown;
                        item.record.analysis_eligible = false;
                        item.record.exclusion_reason =
                            Some("observation horizon interrupted by shutdown".to_string());
                        session.record_exclusion("shutdown_interrupted_horizon");
                        persist(&mut store, &mut session, item.record)?;
                    }
                    finalize_outcome_followups(
                        &mut store,
                        &mut outcome_followups,
                        "shutdown_interrupted_outcomes",
                    )?;
                    session.stop_time_ms = Some(Timestamp::now_ms().as_ms());
                    store.write_session(&session).map_err(|e| e.to_string())?;
                    info!(
                        session_id = %session.session_id,
                        observations = session.observation_count,
                        excluded = session.invalid_excluded_count,
                        "phase5 edge lab stopped"
                    );
                    return Ok(());
                }
                changed = binance_rx.changed() => {
                    if changed.is_err() {
                        invalidate_pending(
                            &mut pending,
                            &mut store,
                            &mut session,
                            "reference_feed_channel_closed",
                        )?;
                        finalize_outcome_followups(
                            &mut store,
                            &mut outcome_followups,
                            "reference_feed_channel_closed",
                        )?;
                        return Err("Binance timed-book channel closed".to_string());
                    }
                    let timed = match binance_rx.borrow_and_update().clone() {
                        Some(value) => value,
                        None => continue,
                    };
                    let feed_status = binance_health_rx.borrow().status;
                    if !feed_status.is_usable() {
                        continue;
                    }
                    let now_ms = Timestamp::now_ms().as_ms();
                    let reference = match reference_tracker.observe(
                        binance_symbol.clone(),
                        &timed.book,
                        feed_status,
                        now_ms,
                        phase2.risk.max_reference_age_ms,
                    ) {
                        Ok(value) => value,
                        Err(error) => {
                            debug!(?error, "phase5 reference state excluded");
                            continue;
                        }
                    };
                    let move_event = match move_detector.observe(&timed) {
                        Ok(Some(value)) => value,
                        Ok(None) => continue,
                        Err(error) => {
                            session.record_exclusion(format!("reference_detector:{error}"));
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    if pending.is_some() {
                        session.record_exclusion("overlapping_reference_event");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    if !move_event.source.timing.wall_ordering_valid() {
                        session.record_exclusion("reference_timestamp_ordering");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let market_timed = match poly_rx.borrow_and_update().clone() {
                        Some(value) => value,
                        None => {
                            session.record_exclusion("market_snapshot_missing");
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let market_feed_status = poly_health_rx.borrow().status;
                    if !market_feed_status.is_usable()
                        || !market_timed.update_id_matches()
                        || !market_timed.timing.wall_ordering_valid()
                    {
                        session.record_exclusion("market_snapshot_unusable");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let market_quote = match poly_top_rx.borrow_and_update().clone() {
                        Some(value) => value,
                        None => {
                            session.record_exclusion("market_quote_missing");
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let quote_now_ms = Timestamp::now_ms().as_ms();
                    if !market_quote.is_valid()
                        || !market_quote.timing.wall_ordering_valid()
                        || market_quote.timing.venue_event_timestamp_ms.is_none()
                        || (market_quote.venue_update_id.is_none()
                            && market_quote.source != TopOfBookSource::BestBidAsk)
                        || market_quote.requires_resync
                        || quote_now_ms.saturating_sub(market_quote.timing.received_at_ms)
                            > phase2.risk.max_market_age_ms
                    {
                        session.record_exclusion("market_quote_unusable");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let depth_bid = market_timed.book.best_bid().map(|level| level.price);
                    let depth_ask = market_timed.book.best_ask().map(|level| level.price);
                    if depth_bid != Some(market_quote.best_bid)
                        || depth_ask != Some(market_quote.best_ask)
                    {
                        session.record_exclusion("market_quote_depth_mismatch");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let tick_size = match *poly_tick_size_rx.borrow() {
                        Some(value) if value.raw() > 0 => value,
                        _ => {
                            session.record_exclusion("tick_size_unknown");
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let market = match PolymarketState::from_book(
                        MarketId::new(market_id.clone()),
                        TokenId::new(token_id.clone()),
                        market_timed.book.clone(),
                        market_feed_status,
                        Some(tick_size),
                        phase2.fee_schedule,
                    ) {
                        Ok(value) if value.is_usable_at(now_ms, phase2.risk.max_market_age_ms) => value,
                        Ok(_) => {
                            session.record_exclusion("market_snapshot_stale");
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                        Err(error) => {
                            session.record_exclusion(format!("market_state:{error}"));
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let model_output = match model.evaluate(&reference, &market) {
                        Ok(value) => value,
                        Err(error) => {
                            session.record_exclusion(format!("model:{error}"));
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let action_side = best_candidate_side(model_output.fair_probability.raw(), &market);
                    let (costs, cost_status) = if !market.fee_schedule.known {
                        (None, CostStatus::FeeScheduleUnknown)
                    } else {
                        match calculate_executable_edge(
                            model_output.fair_probability,
                            &market.book,
                            market.fee_schedule,
                            action_side,
                            phase2.shadow_qty,
                            phase2.latency_allowance,
                            phase2.safety_buffer,
                        ) {
                            Ok(value) => (Some(value), CostStatus::FullyCosted),
                            Err(EconError::InsufficientLiquidity { .. } | EconError::InvalidBook) => {
                                (None, CostStatus::InsufficientDepth)
                            }
                            Err(EconError::InvalidQuantity) => {
                                session.record_exclusion("invalid_shadow_quantity");
                                store.write_session(&session).map_err(|e| e.to_string())?;
                                continue;
                            }
                        }
                    };
                    if let Some(reason) = cost_exclusion_reason(&cost_status) {
                        session.record_exclusion(reason);
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let min_move_raw = match tick_size
                        .raw()
                        .checked_mul(i64::try_from(phase5.reprice_ticks).unwrap_or(i64::MAX))
                    {
                        Some(value) if value > 0 => value,
                        _ => {
                            session.record_exclusion("reprice_threshold_overflow");
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let reaction = match ReactionDetector::new(
                        &move_event.source,
                        &market_quote,
                        min_move_raw,
                        phase5.max_reaction_horizon_ms,
                    ) {
                        Ok(value) => value,
                        Err(error) => {
                            session.record_exclusion(format!("reaction_detector:{error}"));
                            store.write_session(&session).map_err(|e| e.to_string())?;
                            continue;
                        }
                    };
                    let reference_health_at_start = binance_health_rx.borrow_and_update().clone();
                    if !reference_health_at_start.status.is_usable() {
                        session.record_exclusion("reference_feed_unusable_at_observation_start");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let health_at_start = poly_health_rx.borrow_and_update().clone();
                    if !health_at_start.status.is_usable() {
                        session.record_exclusion("market_feed_unusable_at_observation_start");
                        store.write_session(&session).map_err(|e| e.to_string())?;
                        continue;
                    }
                    let guard = ObservationGuard::new(&market_id, &token_id, &health_at_start);
                    let reference_guard = ReferenceObservationGuard::new(&reference_health_at_start);
                    let observation_id = Uuid::new_v4().to_string();
                    let detected_at_ms = Timestamp::now_ms().as_ms();
                    let started = Instant::now();
                    let outcome_followup = PendingOutcomeFollowup {
                        record: OutcomeFollowupRecord {
                            schema_version: SCHEMA_VERSION,
                            observation_id: observation_id.clone(),
                            session_id: session.session_id.clone(),
                            detected_at_ms,
                            completed_at_ms: 0,
                            measurements: Vec::new(),
                        },
                        started,
                        detection_update_id: market_timed.book.last_update_id,
                        guard: guard.clone(),
                        reference_guard: reference_guard.clone(),
                    };
                    let record = ObservationRecord {
                        schema_version: SCHEMA_VERSION,
                        observation_id,
                        session_id: session.session_id.clone(),
                        detected_at_ms,
                        reference_direction: move_event.direction,
                        reference_move_ppm: move_event.move_ppm,
                        reference_event: move_event.source,
                        reference_state: reference,
                        market_at_detection: market_timed,
                        market_quote_at_detection: market_quote,
                        market_state: market,
                        model: model_output,
                        action_side,
                        requested_qty: phase2.shadow_qty,
                        costs,
                        cost_status,
                        reaction: None,
                        execution_delay_scenarios: Vec::new(),
                        execution_delay_missing_ms: Vec::new(),
                        completion: Completion::TimedOut,
                        analysis_eligible: true,
                        exclusion_reason: None,
                    };
                    pending = Some(PendingObservation {
                        record,
                        reaction,
                        started,
                        guard,
                        reference_guard,
                        reaction_complete: false,
                        outcome_followup,
                    });
                }
                changed = binance_health_rx.changed(), if pending.is_some() || !outcome_followups.is_empty() => {
                    if changed.is_err() {
                        invalidate_pending(
                            &mut pending,
                            &mut store,
                            &mut session,
                            "reference_health_channel_closed",
                        )?;
                        finalize_outcome_followups(
                            &mut store,
                            &mut outcome_followups,
                            "reference_health_channel_closed",
                        )?;
                        return Err("Binance health channel closed".to_string());
                    }
                    let health = binance_health_rx.borrow_and_update().clone();
                    let reason = pending
                        .as_ref()
                        .and_then(|item| item.reference_guard.invalidation_reason(&health));
                    if let Some(reason) = reason {
                        invalidate_pending(&mut pending, &mut store, &mut session, reason)?;
                    }
                }
                changed = poly_health_rx.changed(), if pending.is_some() || !outcome_followups.is_empty() => {
                    if changed.is_err() {
                        invalidate_pending(
                            &mut pending,
                            &mut store,
                            &mut session,
                            "market_health_channel_closed",
                        )?;
                        finalize_outcome_followups(
                            &mut store,
                            &mut outcome_followups,
                            "market_health_channel_closed",
                        )?;
                        return Err("Polymarket health channel closed".to_string());
                    }
                    let health = poly_health_rx.borrow_and_update().clone();
                    let reason = pending
                        .as_ref()
                        .and_then(|item| item.guard.invalidation_reason(&health, &market_id, &token_id));
                    if let Some(reason) = reason {
                        invalidate_pending(&mut pending, &mut store, &mut session, reason)?;
                    }
                }
                changed = poly_top_rx.changed(), if pending.as_ref().is_some_and(|item| !item.reaction_complete) => {
                    if changed.is_err() {
                        invalidate_pending(
                            &mut pending,
                            &mut store,
                            &mut session,
                            "market_quote_channel_closed",
                        )?;
                        return Err("Polymarket top-of-book channel closed".to_string());
                    }
                    let quote = match poly_top_rx.borrow_and_update().clone() {
                        Some(value) => value,
                        None => {
                            invalidate_pending(
                                &mut pending,
                                &mut store,
                                &mut session,
                                "market_quote_missing_during_horizon",
                            )?;
                            continue;
                        }
                    };
                    let reference_health = binance_health_rx.borrow().clone();
                    let reference_guard_reason = pending
                        .as_ref()
                        .and_then(|item| item.reference_guard.invalidation_reason(&reference_health));
                    if let Some(reason) = reference_guard_reason {
                        invalidate_pending(&mut pending, &mut store, &mut session, reason)?;
                        continue;
                    }
                    let health = poly_health_rx.borrow().clone();
                    let guard_reason = pending
                        .as_ref()
                        .and_then(|item| item.guard.invalidation_reason(&health, &market_id, &token_id));
                    if let Some(reason) = guard_reason {
                        invalidate_pending(&mut pending, &mut store, &mut session, reason)?;
                        continue;
                    }
                    if !quote.is_valid()
                        || !quote.timing.wall_ordering_valid()
                        || quote.requires_resync
                    {
                        invalidate_pending(
                            &mut pending,
                            &mut store,
                            &mut session,
                            "market_quote_invalid_during_horizon",
                        )?;
                        continue;
                    }
                    let elapsed_us = pending
                        .as_ref()
                        .expect("select guard")
                        .started
                        .elapsed()
                        .as_micros() as u64;
                    let result = pending
                        .as_ref()
                        .expect("select guard")
                        .reaction
                        .observe(elapsed_us, &quote);
                    match result {
                        Ok(Some(reaction)) => {
                            let clock_disagreement = clock_disagreement_exceeds_tolerance(
                                reaction.wall_vs_monotonic_disagreement_ms,
                                phase5.clock_disagreement_tolerance_ms,
                            );
                            let should_persist = {
                                let item = pending.as_mut().expect("select guard");
                                if clock_disagreement {
                                    item.record.analysis_eligible = false;
                                    item.record.exclusion_reason =
                                        Some("wall/monotonic clock disagreement".to_string());
                                    session.record_exclusion("clock_disagreement");
                                }
                                item.record.reaction = Some(reaction);
                                item.record.completion = Completion::Repriced;
                                item.reaction_complete = true;
                                clock_disagreement || execution_delays_complete(&item.record)
                            };
                            if should_persist {
                                let item = pending.take().expect("select guard");
                                persist_completed_pending(
                                    &mut store,
                                    &mut session,
                                    item,
                                    &mut outcome_followups,
                                )?;
                            }
                        }
                        Ok(None) => {}
                        Err(DetectorError::MissingVenueUpdateId) => {
                            debug!("phase5 quote ignored because venue update id is unavailable");
                        }
                        Err(error) => {
                            let mut item = pending.take().expect("select guard");
                            item.record.completion =
                                Completion::DataInvalidated(error.to_string());
                            item.record.analysis_eligible = false;
                            item.record.exclusion_reason = Some(error.to_string());
                            session.record_exclusion(format!("reaction:{error}"));
                            persist(&mut store, &mut session, item.record)?;
                        }
                    }
                }
                _ = timeout_tick.tick(), if pending.is_some() => {
                    let reference_health = binance_health_rx.borrow().clone();
                    let reference_guard_reason = pending
                        .as_ref()
                        .and_then(|item| item.reference_guard.invalidation_reason(&reference_health));
                    if let Some(reason) = reference_guard_reason {
                        invalidate_pending(&mut pending, &mut store, &mut session, reason)?;
                        continue;
                    }

                    let health = poly_health_rx.borrow().clone();
                    let guard_reason = pending
                        .as_ref()
                        .and_then(|item| item.guard.invalidation_reason(&health, &market_id, &token_id));
                    if let Some(reason) = guard_reason {
                        invalidate_pending(&mut pending, &mut store, &mut session, reason)?;
                        continue;
                    }

                    let elapsed_us = pending
                        .as_ref()
                        .expect("select guard")
                        .started
                        .elapsed()
                        .as_micros() as u64;
                    let elapsed_ms = elapsed_us / 1_000;
                    let market_snapshot = poly_rx.borrow().clone();
                    let tick_size = *poly_tick_size_rx.borrow();
                    if let Some(item) = pending.as_mut() {
                        capture_due_outcomes(
                            &mut item.outcome_followup,
                            OutcomeCaptureContext {
                                market_snapshot: market_snapshot.clone(),
                                reference_health: &reference_health,
                                market_health: &health,
                                market_id: &market_id,
                                token_id: &token_id,
                                elapsed_ms,
                            },
                        );
                        capture_due_execution_delays(
                            item,
                            ExecutionDelayCaptureContext {
                                market_snapshot,
                                market_feed_status: health.status,
                                tick_size,
                                market_id: &market_id,
                                token_id: &token_id,
                                phase2: &phase2,
                                elapsed_ms,
                                final_horizon_ms: phase5.max_reaction_horizon_ms,
                            },
                        );
                    }

                    let timed_out = pending.as_ref().is_some_and(|item| {
                        !item.reaction_complete && item.reaction.timed_out(elapsed_us)
                    });
                    if timed_out {
                        let item = pending.as_mut().expect("select guard");
                        item.record.completion = Completion::TimedOut;
                        item.reaction_complete = true;
                    }

                    let should_persist = pending.as_ref().is_some_and(|item| {
                        item.reaction_complete && execution_delays_complete(&item.record)
                    });
                    if should_persist {
                        let item = pending.take().expect("select guard");
                        persist_completed_pending(
                            &mut store,
                            &mut session,
                            item,
                            &mut outcome_followups,
                        )?;
                    }
                }
                _ = outcome_tick.tick(), if !outcome_followups.is_empty() => {
                    let reference_health = binance_health_rx.borrow().clone();
                    let market_health = poly_health_rx.borrow().clone();
                    let market_snapshot = poly_rx.borrow().clone();
                    let mut index = 0;
                    while index < outcome_followups.len() {
                        let elapsed_ms = outcome_followups[index].started.elapsed().as_millis() as u64;
                        capture_due_outcomes(
                            &mut outcome_followups[index],
                            OutcomeCaptureContext {
                                market_snapshot: market_snapshot.clone(),
                                reference_health: &reference_health,
                                market_health: &market_health,
                                market_id: &market_id,
                                token_id: &token_id,
                                elapsed_ms,
                            },
                        );

                        if outcomes_complete(&outcome_followups[index]) {
                            let mut followup = outcome_followups.remove(index);
                            followup.record.completed_at_ms = Timestamp::now_ms().as_ms();
                            store
                                .append_outcome(&followup.record)
                                .map_err(|error| error.to_string())?;
                            info!(
                                observation_id = %followup.record.observation_id,
                                outcome_points = followup.record.measurements.len(),
                                "phase5 outcome follow-up persisted"
                            );
                        } else {
                            index += 1;
                        }
                    }
                }
            }
        }
    });

    Ok(EdgeLabRuntime {
        session_id,
        records_path,
        outcomes_path,
        shutdown,
        task,
    })
}

fn best_candidate_side(fair_raw: i64, market: &PolymarketState) -> ActionSide {
    let buy_gross = fair_raw.saturating_sub(market.ask.raw());
    let sell_gross = market.bid.raw().saturating_sub(fair_raw);
    if buy_gross >= sell_gross {
        ActionSide::BuyYes
    } else {
        ActionSide::SellYes
    }
}

fn cost_exclusion_reason(status: &CostStatus) -> Option<&'static str> {
    match status {
        CostStatus::FullyCosted => None,
        CostStatus::FeeScheduleUnknown => Some("unknown_fee_state"),
        CostStatus::InsufficientDepth => Some("insufficient_displayed_depth"),
    }
}

fn clock_disagreement_exceeds_tolerance(disagreement_ms: i64, tolerance_ms: u64) -> bool {
    disagreement_ms.unsigned_abs() > tolerance_ms
}

fn execution_delays_complete(record: &ObservationRecord) -> bool {
    EXECUTION_DELAY_TARGETS_MS.iter().all(|target| {
        record
            .execution_delay_scenarios
            .iter()
            .any(|measurement| measurement.target_delay_ms == *target)
            || record.execution_delay_missing_ms.contains(target)
    })
}

struct ExecutionDelayCaptureContext<'a> {
    market_snapshot: Option<TimedBookSnapshot>,
    market_feed_status: FeedStatus,
    tick_size: Option<Price>,
    market_id: &'a str,
    token_id: &'a str,
    phase2: &'a Phase2Config,
    elapsed_ms: u64,
    final_horizon_ms: u64,
}

fn capture_due_execution_delays(
    item: &mut PendingObservation,
    context: ExecutionDelayCaptureContext<'_>,
) {
    let ExecutionDelayCaptureContext {
        market_snapshot,
        market_feed_status,
        tick_size,
        market_id,
        token_id,
        phase2,
        elapsed_ms,
        final_horizon_ms,
    } = context;
    let sampled_at_ms = Timestamp::now_ms().as_ms();

    for target_delay_ms in EXECUTION_DELAY_TARGETS_MS {
        let already_recorded = item
            .record
            .execution_delay_scenarios
            .iter()
            .any(|measurement| measurement.target_delay_ms == target_delay_ms)
            || item
                .record
                .execution_delay_missing_ms
                .contains(&target_delay_ms);
        if already_recorded || elapsed_ms < target_delay_ms {
            continue;
        }

        let Some(snapshot) = market_snapshot.as_ref() else {
            continue;
        };

        let sampled_delay_ms = snapshot
            .timing
            .received_at_ms
            .saturating_sub(item.record.detected_at_ms);

        let is_post_signal_update = snapshot.timing.received_at_ms > item.record.detected_at_ms
            && snapshot.book.last_update_id != item.record.market_at_detection.book.last_update_id;
        if !is_post_signal_update || sampled_delay_ms < target_delay_ms {
            continue;
        }

        let best_bid = snapshot.book.best_bid().map(|level| level.price);
        let best_ask = snapshot.book.best_ask().map(|level| level.price);
        let mut measurement = ExecutionDelayMeasurement {
            target_delay_ms,
            sampled_delay_ms,
            sampled_at_ms,
            market_timing: Some(snapshot.timing),
            book_last_update_id: Some(snapshot.book.last_update_id),
            best_bid,
            best_ask,
            bid_depth: None,
            ask_depth: None,
            cost_status: None,
            costs: None,
            analysis_eligible: false,
            exclusion_reason: None,
        };

        let exclusion = if !market_feed_status.is_usable() {
            Some("delay_market_feed_unusable")
        } else if !snapshot.update_id_matches() {
            Some("delay_update_id_mismatch")
        } else if !snapshot.timing.wall_ordering_valid() {
            Some("delay_timestamp_ordering")
        } else if snapshot.timing.venue_event_timestamp_ms.is_none() {
            Some("delay_missing_venue_timestamp")
        } else if tick_size.is_none_or(|value| value.raw() <= 0) {
            Some("delay_tick_size_unknown")
        } else {
            None
        };

        if let Some(reason) = exclusion {
            measurement.exclusion_reason = Some(reason.to_string());
            item.record.execution_delay_scenarios.push(measurement);
            continue;
        }

        let market = match PolymarketState::from_book(
            MarketId::new(market_id.to_string()),
            TokenId::new(token_id.to_string()),
            snapshot.book.clone(),
            market_feed_status,
            tick_size,
            phase2.fee_schedule,
        ) {
            Ok(value) => value,
            Err(error) => {
                measurement.exclusion_reason = Some(format!("delay_market_state:{error}"));
                item.record.execution_delay_scenarios.push(measurement);
                continue;
            }
        };

        measurement.bid_depth = Some(market.bid_depth);
        measurement.ask_depth = Some(market.ask_depth);

        if !market.is_usable_at(sampled_at_ms, phase2.risk.max_market_age_ms) {
            measurement.exclusion_reason = Some("delay_market_snapshot_stale".to_string());
            item.record.execution_delay_scenarios.push(measurement);
            continue;
        }

        if !market.fee_schedule.known {
            measurement.cost_status = Some(CostStatus::FeeScheduleUnknown);
            measurement.exclusion_reason = Some("delay_unknown_fee_state".to_string());
            item.record.execution_delay_scenarios.push(measurement);
            continue;
        }

        match calculate_executable_edge(
            item.record.model.fair_probability,
            &market.book,
            market.fee_schedule,
            item.record.action_side,
            item.record.requested_qty,
            phase2.latency_allowance,
            phase2.safety_buffer,
        ) {
            Ok(costs) => {
                measurement.cost_status = Some(CostStatus::FullyCosted);
                measurement.costs = Some(costs);
                measurement.analysis_eligible = true;
            }
            Err(EconError::InsufficientLiquidity { .. }) => {
                measurement.cost_status = Some(CostStatus::InsufficientDepth);
                measurement.exclusion_reason =
                    Some("delay_insufficient_displayed_depth".to_string());
            }
            Err(EconError::InvalidBook) => {
                measurement.cost_status = Some(CostStatus::InsufficientDepth);
                measurement.exclusion_reason = Some("delay_invalid_book".to_string());
            }
            Err(EconError::InvalidQuantity) => {
                measurement.exclusion_reason = Some("delay_invalid_shadow_quantity".to_string());
            }
        }

        item.record.execution_delay_scenarios.push(measurement);
    }

    if elapsed_ms >= final_horizon_ms {
        for target_delay_ms in EXECUTION_DELAY_TARGETS_MS {
            let present = item
                .record
                .execution_delay_scenarios
                .iter()
                .any(|measurement| measurement.target_delay_ms == target_delay_ms)
                || item
                    .record
                    .execution_delay_missing_ms
                    .contains(&target_delay_ms);
            if !present {
                item.record.execution_delay_missing_ms.push(target_delay_ms);
            }
        }
    }

    item.record
        .execution_delay_scenarios
        .sort_by_key(|measurement| measurement.target_delay_ms);
    item.record.execution_delay_missing_ms.sort_unstable();
    item.record.execution_delay_missing_ms.dedup();
}

struct OutcomeCaptureContext<'a> {
    market_snapshot: Option<TimedBookSnapshot>,
    reference_health: &'a FeedHealth,
    market_health: &'a FeedHealth,
    market_id: &'a str,
    token_id: &'a str,
    elapsed_ms: u64,
}

fn outcomes_complete(followup: &PendingOutcomeFollowup) -> bool {
    OUTCOME_TARGETS_MS.iter().all(|target| {
        followup
            .record
            .measurements
            .iter()
            .any(|measurement| measurement.target_horizon_ms == *target)
    })
}

fn outcome_exclusion(
    target_horizon_ms: u64,
    sampled_at_ms: u64,
    reason: impl Into<String>,
) -> OutcomeMeasurement {
    OutcomeMeasurement {
        target_horizon_ms,
        sampled_delay_ms: None,
        sampled_at_ms,
        market_timing: None,
        book_last_update_id: None,
        best_bid: None,
        best_ask: None,
        bid_depth: None,
        ask_depth: None,
        analysis_eligible: false,
        exclusion_reason: Some(reason.into()),
    }
}

fn capture_due_outcomes(followup: &mut PendingOutcomeFollowup, context: OutcomeCaptureContext<'_>) {
    let sampled_at_ms = Timestamp::now_ms().as_ms();
    let OutcomeCaptureContext {
        market_snapshot,
        reference_health,
        market_health,
        market_id,
        token_id,
        elapsed_ms,
    } = context;

    for target_horizon_ms in OUTCOME_TARGETS_MS {
        if followup
            .record
            .measurements
            .iter()
            .any(|measurement| measurement.target_horizon_ms == target_horizon_ms)
            || elapsed_ms < target_horizon_ms
        {
            continue;
        }

        if let Some(reason) = followup
            .reference_guard
            .invalidation_reason(reference_health)
        {
            followup.record.measurements.push(outcome_exclusion(
                target_horizon_ms,
                sampled_at_ms,
                reason,
            ));
            continue;
        }
        if let Some(reason) = followup
            .guard
            .invalidation_reason(market_health, market_id, token_id)
        {
            followup.record.measurements.push(outcome_exclusion(
                target_horizon_ms,
                sampled_at_ms,
                reason,
            ));
            continue;
        }

        let Some(snapshot) = market_snapshot.as_ref() else {
            if elapsed_ms
                >= OUTCOME_TARGETS_MS[OUTCOME_TARGETS_MS.len() - 1] + OUTCOME_FINAL_GRACE_MS
            {
                followup.record.measurements.push(outcome_exclusion(
                    target_horizon_ms,
                    sampled_at_ms,
                    "outcome_snapshot_missing",
                ));
            }
            continue;
        };

        let sampled_delay_ms = snapshot
            .timing
            .received_at_ms
            .saturating_sub(followup.record.detected_at_ms);
        let is_post_signal_update = snapshot.timing.received_at_ms > followup.record.detected_at_ms
            && snapshot.book.last_update_id != followup.detection_update_id;
        if !is_post_signal_update || sampled_delay_ms < target_horizon_ms {
            if elapsed_ms
                >= OUTCOME_TARGETS_MS[OUTCOME_TARGETS_MS.len() - 1] + OUTCOME_FINAL_GRACE_MS
            {
                followup.record.measurements.push(outcome_exclusion(
                    target_horizon_ms,
                    sampled_at_ms,
                    "outcome_snapshot_missing",
                ));
            }
            continue;
        }

        let best_bid = snapshot.book.best_bid().map(|level| level.price);
        let best_ask = snapshot.book.best_ask().map(|level| level.price);
        let valid_bbo = best_bid
            .zip(best_ask)
            .is_some_and(|(bid, ask)| bid.is_positive() && ask.is_positive() && bid < ask);
        let exclusion_reason = if !snapshot.update_id_matches() {
            Some("outcome_update_id_mismatch")
        } else if !snapshot.timing.wall_ordering_valid() {
            Some("outcome_timestamp_ordering")
        } else if snapshot.timing.venue_event_timestamp_ms.is_none() {
            Some("outcome_missing_venue_timestamp")
        } else if !valid_bbo {
            Some("outcome_invalid_bbo")
        } else {
            None
        };

        if let Some(reason) = exclusion_reason {
            let mut measurement = outcome_exclusion(target_horizon_ms, sampled_at_ms, reason);
            measurement.sampled_delay_ms = Some(sampled_delay_ms);
            measurement.market_timing = Some(snapshot.timing);
            measurement.book_last_update_id = Some(snapshot.book.last_update_id);
            measurement.best_bid = best_bid;
            measurement.best_ask = best_ask;
            followup.record.measurements.push(measurement);
            continue;
        }

        let bid_depth_raw = snapshot
            .book
            .bids
            .iter()
            .fold(0_i64, |sum, level| sum.saturating_add(level.qty.raw()));
        let ask_depth_raw = snapshot
            .book
            .asks
            .iter()
            .fold(0_i64, |sum, level| sum.saturating_add(level.qty.raw()));
        followup.record.measurements.push(OutcomeMeasurement {
            target_horizon_ms,
            sampled_delay_ms: Some(sampled_delay_ms),
            sampled_at_ms,
            market_timing: Some(snapshot.timing),
            book_last_update_id: Some(snapshot.book.last_update_id),
            best_bid,
            best_ask,
            bid_depth: Some(Qty(bid_depth_raw)),
            ask_depth: Some(Qty(ask_depth_raw)),
            analysis_eligible: true,
            exclusion_reason: None,
        });
    }

    followup
        .record
        .measurements
        .sort_by_key(|measurement| measurement.target_horizon_ms);
}

fn finalize_outcome_followup(followup: &mut PendingOutcomeFollowup, reason: &str) {
    let sampled_at_ms = Timestamp::now_ms().as_ms();
    for target_horizon_ms in OUTCOME_TARGETS_MS {
        if !followup
            .record
            .measurements
            .iter()
            .any(|measurement| measurement.target_horizon_ms == target_horizon_ms)
        {
            followup.record.measurements.push(outcome_exclusion(
                target_horizon_ms,
                sampled_at_ms,
                reason,
            ));
        }
    }
    followup
        .record
        .measurements
        .sort_by_key(|measurement| measurement.target_horizon_ms);
    followup.record.completed_at_ms = sampled_at_ms;
}

fn finalize_outcome_followups(
    store: &mut ExperimentStore,
    outcome_followups: &mut Vec<PendingOutcomeFollowup>,
    reason: &str,
) -> Result<(), String> {
    for mut followup in outcome_followups.drain(..) {
        finalize_outcome_followup(&mut followup, reason);
        store
            .append_outcome(&followup.record)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn persist_completed_pending(
    store: &mut ExperimentStore,
    session: &mut ExperimentSession,
    item: PendingObservation,
    outcome_followups: &mut Vec<PendingOutcomeFollowup>,
) -> Result<(), String> {
    if item.record.analysis_eligible {
        outcome_followups.push(item.outcome_followup);
    }
    persist(store, session, item.record)
}

fn enforce_parent_ineligibility(record: &mut ObservationRecord) {
    if record.analysis_eligible {
        return;
    }

    let parent_reason = record
        .exclusion_reason
        .as_deref()
        .unwrap_or("parent_observation_ineligible");

    for measurement in &mut record.execution_delay_scenarios {
        measurement.analysis_eligible = false;
        if measurement.exclusion_reason.is_none() {
            measurement.exclusion_reason =
                Some(format!("parent_observation_ineligible:{parent_reason}"));
        }
    }

    for target_delay_ms in EXECUTION_DELAY_TARGETS_MS {
        let present = record
            .execution_delay_scenarios
            .iter()
            .any(|measurement| measurement.target_delay_ms == target_delay_ms)
            || record.execution_delay_missing_ms.contains(&target_delay_ms);
        if !present {
            record.execution_delay_missing_ms.push(target_delay_ms);
        }
    }

    record.execution_delay_missing_ms.sort_unstable();
    record.execution_delay_missing_ms.dedup();
}

fn persist(
    store: &mut ExperimentStore,
    session: &mut ExperimentSession,
    mut record: ObservationRecord,
) -> Result<(), String> {
    enforce_parent_ineligibility(&mut record);
    store.append(&record).map_err(|e| e.to_string())?;
    session.observation_count = session.observation_count.saturating_add(1);
    store.write_session(session).map_err(|e| e.to_string())?;
    info!(
        observation_id = %record.observation_id,
        completion = ?record.completion,
        cost_status = ?record.cost_status,
        eligible = record.analysis_eligible,
        "phase5 observation persisted"
    );
    Ok(())
}

fn invalidate_pending(
    pending: &mut Option<PendingObservation>,
    store: &mut ExperimentStore,
    session: &mut ExperimentSession,
    reason: &str,
) -> Result<(), String> {
    let Some(mut item) = pending.take() else {
        return Ok(());
    };
    item.record.completion = Completion::DataInvalidated(reason.to_string());
    item.record.analysis_eligible = false;
    item.record.exclusion_reason = Some(reason.to_string());
    session.record_exclusion(reason);
    persist(store, session, item.record)
}

fn experiment_config_fingerprint(phase2: &Phase2Config, phase5: &Phase5Config) -> String {
    format!(
        concat!(
            "phase5_enabled={};state_dir={};reference_move_ppm={};",
            "min_event_separation_ms={};max_reaction_horizon_ms={};reprice_ticks={};",
            "clock_tolerance_ms={};reference_window={};base_probability_raw={};",
            "prob_raw_per_return_ppm={};max_reference_age_ms={};max_market_age_ms={};",
            "latency_allowance_raw={};safety_buffer_raw={};shadow_qty_raw={};",
            "fee_known={};fees_enabled={};taker_fee_rate_raw={}"
        ),
        phase5.enabled,
        phase5.state_dir,
        phase5.reference_move_ppm,
        phase5.min_event_separation_ms,
        phase5.max_reaction_horizon_ms,
        phase5.reprice_ticks,
        phase5.clock_disagreement_tolerance_ms,
        phase2.reference_window,
        phase2.base_probability.raw(),
        phase2.probability_raw_per_return_ppm,
        phase2.risk.max_reference_age_ms,
        phase2.risk.max_market_age_ms,
        phase2.latency_allowance.raw(),
        phase2.safety_buffer.raw(),
        phase2.shadow_qty.raw(),
        phase2.fee_schedule.known,
        phase2.fee_schedule.fees_enabled,
        phase2.fee_schedule.taker_fee_rate.raw(),
    )
}

fn git_identity() -> Result<(String, String, String, bool), String> {
    fn git_bytes(args: &[&str]) -> Result<Vec<u8>, String> {
        let output = Command::new("git")
            .args(args)
            .output()
            .map_err(|e| format!("run git {:?}: {e}", args))?;
        if !output.status.success() {
            return Err(format!(
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(output.stdout)
    }

    fn git_text(args: &[&str]) -> Result<String, String> {
        let bytes = git_bytes(args)?;
        Ok(String::from_utf8_lossy(&bytes).trim().to_string())
    }

    let git_commit = git_text(&["rev-parse", "HEAD"])?;
    let git_tree = git_text(&["rev-parse", "HEAD^{tree}"])?;
    let tracked_diff = git_bytes(&[
        "diff",
        "--binary",
        "--no-ext-diff",
        "--no-textconv",
        "HEAD",
        "--",
    ])?;
    let untracked_raw = git_bytes(&["ls-files", "--others", "--exclude-standard", "-z"])?;
    let mut untracked = Vec::new();
    for raw_path in untracked_raw
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
    {
        let path = String::from_utf8(raw_path.to_vec())
            .map_err(|_| "untracked git path is not valid UTF-8".to_string())?;
        let bytes = fs::read(&path).map_err(|e| format!("read untracked source {path}: {e}"))?;
        untracked.push((path, bytes));
    }
    let working_tree_dirty = !tracked_diff.is_empty() || !untracked.is_empty();
    let source_fingerprint = source_fingerprint(&git_commit, &tracked_diff, &untracked);
    Ok((git_commit, git_tree, source_fingerprint, working_tree_dirty))
}

fn source_fingerprint(
    git_commit: &str,
    tracked_diff: &[u8],
    untracked: &[(String, Vec<u8>)],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"phase5-source-fingerprint-v1\0");
    hasher.update(git_commit.as_bytes());
    hasher.update([0]);
    hasher.update((tracked_diff.len() as u64).to_le_bytes());
    hasher.update(tracked_diff);

    let mut ordered: Vec<_> = untracked.iter().collect();
    ordered.sort_by(|left, right| left.0.cmp(&right.0));
    for (path, bytes) in ordered {
        hasher.update([0xff]);
        hasher.update((path.len() as u64).to_le_bytes());
        hasher.update(path.as_bytes());
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::{
        book::{BookLevel, BookSnapshot},
        feed::FeedStatus,
        numeric::{Price, Qty},
        EventTiming, TimedBookSnapshot, TimedTopOfBook, TopOfBookSource,
    };
    use intelligence_engine::{
        FeeSchedule, ModelOutput, ModelQuality, Probability, Rate, ReferenceState,
    };

    fn market() -> PolymarketState {
        let book = BookSnapshot {
            bids: vec![BookLevel::new(Price::from_f64(0.49), Qty::from_f64(10.0))],
            asks: vec![BookLevel::new(Price::from_f64(0.51), Qty::from_f64(10.0))],
            last_update_id: 1,
            captured_at_ms: 1,
        };
        PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            book,
            FeedStatus::Live,
            Some(Price::from_f64(0.01)),
            FeeSchedule::fee_free(),
        )
        .unwrap()
    }

    #[test]
    fn candidate_side_uses_better_top_of_book_gross_edge() {
        let market = market();
        assert_eq!(
            best_candidate_side(600_000_000, &market),
            ActionSide::BuyYes
        );
        assert_eq!(
            best_candidate_side(400_000_000, &market),
            ActionSide::SellYes
        );
    }

    #[test]
    fn source_fingerprint_is_order_stable_and_content_sensitive() {
        let first = vec![
            ("b.rs".to_string(), b"beta".to_vec()),
            ("a.rs".to_string(), b"alpha".to_vec()),
        ];
        let reordered = vec![
            ("a.rs".to_string(), b"alpha".to_vec()),
            ("b.rs".to_string(), b"beta".to_vec()),
        ];
        let baseline = source_fingerprint("commit", b"tracked-diff", &first);
        assert_eq!(
            baseline,
            source_fingerprint("commit", b"tracked-diff", &reordered)
        );
        assert_ne!(
            baseline,
            source_fingerprint("commit", b"changed-diff", &reordered)
        );
        assert_ne!(
            baseline,
            source_fingerprint(
                "commit",
                b"tracked-diff",
                &[("a.rs".to_string(), b"changed".to_vec())]
            )
        );
    }

    #[test]
    fn fingerprint_changes_with_latency_assumption() {
        let phase2 = Phase2Config::default();
        let phase5 = Phase5Config::default();
        let first = experiment_config_fingerprint(&phase2, &phase5);
        let mut changed = phase2.clone();
        changed.latency_allowance = Price::from_f64(0.02);
        let second = experiment_config_fingerprint(&changed, &phase5);
        assert_ne!(config_hash(&first), config_hash(&second));
    }

    fn live_health() -> FeedHealth {
        let mut health = FeedHealth::new();
        health.status = FeedStatus::Live;
        health
    }

    fn timed_book_at(bid: f64, ask: f64, update_id: u64, received_at_ms: u64) -> TimedBookSnapshot {
        TimedBookSnapshot {
            book: BookSnapshot {
                bids: vec![BookLevel::new(Price::from_f64(bid), Qty::from_f64(10.0))],
                asks: vec![BookLevel::new(Price::from_f64(ask), Qty::from_f64(10.0))],
                last_update_id: update_id,
                captured_at_ms: received_at_ms,
            },
            timing: EventTiming {
                venue_event_timestamp_ms: Some(received_at_ms.saturating_sub(1)),
                received_at_ms,
                processed_at_ms: received_at_ms,
                internal_processing_us: 0,
                update_id,
            },
        }
    }

    fn timed_quote_at(bid: f64, ask: f64, update_id: u64, received_at_ms: u64) -> TimedTopOfBook {
        TimedTopOfBook {
            best_bid: Price::from_f64(bid),
            best_ask: Price::from_f64(ask),
            timing: EventTiming {
                venue_event_timestamp_ms: Some(received_at_ms.saturating_sub(1)),
                received_at_ms,
                processed_at_ms: received_at_ms,
                internal_processing_us: 0,
                update_id,
            },
            venue_update_id: Some(format!("venue-{update_id}")),
            source: TopOfBookSource::PriceChange,
            requires_resync: false,
        }
    }

    fn pending_for_delay_test(detected_at_ms: u64) -> PendingObservation {
        let reference_event = timed_book_at(99.0, 101.0, 10, detected_at_ms);
        let reference_state =
            ReferenceState::from_book("BTCUSDT", &reference_event.book, FeedStatus::Live, 100, 10)
                .unwrap();
        let market_at_detection = timed_book_at(0.49, 0.51, 1, detected_at_ms);
        let market_quote_at_detection = timed_quote_at(0.49, 0.51, 1, detected_at_ms);
        let market_state = PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            market_at_detection.book.clone(),
            FeedStatus::Live,
            Some(Price::from_f64(0.01)),
            FeeSchedule::fee_free(),
        )
        .unwrap();
        let reaction = ReactionDetector::new(
            &reference_event,
            &market_quote_at_detection,
            Price::from_f64(0.01).raw(),
            5_000,
        )
        .unwrap();
        let health = live_health();
        let guard = ObservationGuard::new("m", "t", &health);
        let reference_guard = ReferenceObservationGuard::new(&health);
        let started = Instant::now();
        let outcome_followup = PendingOutcomeFollowup {
            record: OutcomeFollowupRecord {
                schema_version: SCHEMA_VERSION,
                observation_id: "delay-test".to_string(),
                session_id: "session".to_string(),
                detected_at_ms,
                completed_at_ms: 0,
                measurements: Vec::new(),
            },
            started,
            detection_update_id: market_at_detection.book.last_update_id,
            guard: guard.clone(),
            reference_guard: reference_guard.clone(),
        };

        PendingObservation {
            record: ObservationRecord {
                schema_version: SCHEMA_VERSION,
                observation_id: "delay-test".to_string(),
                session_id: "session".to_string(),
                detected_at_ms,
                reference_direction: edge_lab::ReferenceDirection::Up,
                reference_move_ppm: 100,
                reference_event,
                reference_state,
                market_at_detection,
                market_quote_at_detection,
                market_state,
                model: ModelOutput {
                    fair_probability: Probability::from_raw(600_000_000).unwrap(),
                    model_timestamp: Timestamp(detected_at_ms),
                    model_version: "test".to_string(),
                    quality: ModelQuality::UncalibratedHeuristic,
                    confidence: Rate::ZERO,
                    calibrated: false,
                },
                action_side: ActionSide::BuyYes,
                requested_qty: Qty::from_f64(1.0),
                costs: None,
                cost_status: CostStatus::FullyCosted,
                reaction: None,
                execution_delay_scenarios: Vec::new(),
                execution_delay_missing_ms: Vec::new(),
                completion: Completion::TimedOut,
                analysis_eligible: true,
                exclusion_reason: None,
            },
            reaction,
            started,
            guard,
            reference_guard,
            reaction_complete: false,
            outcome_followup,
        }
    }

    #[test]
    fn outcome_capture_uses_actual_post_signal_book() {
        let detected_at_ms = Timestamp::now_ms().as_ms().saturating_sub(1_000);
        let mut item = pending_for_delay_test(detected_at_ms);
        let reference_health = live_health();
        let market_health = live_health();

        capture_due_outcomes(
            &mut item.outcome_followup,
            OutcomeCaptureContext {
                market_snapshot: Some(timed_book_at(0.52, 0.53, 2, detected_at_ms + 120)),
                reference_health: &reference_health,
                market_health: &market_health,
                market_id: "m",
                token_id: "t",
                elapsed_ms: 120,
            },
        );

        assert_eq!(item.outcome_followup.record.measurements.len(), 1);
        let point = &item.outcome_followup.record.measurements[0];
        assert_eq!(point.target_horizon_ms, 100);
        assert_eq!(point.sampled_delay_ms, Some(120));
        assert_eq!(point.best_bid, Some(Price::from_f64(0.52)));
        assert_eq!(point.best_ask, Some(Price::from_f64(0.53)));
        assert!(point.analysis_eligible);
        assert!(point.exclusion_reason.is_none());
    }

    #[test]
    fn outcome_resync_invalidates_only_later_points() {
        let detected_at_ms = Timestamp::now_ms().as_ms().saturating_sub(1_000);
        let mut item = pending_for_delay_test(detected_at_ms);
        let reference_health = live_health();
        let baseline_market_health = live_health();

        capture_due_outcomes(
            &mut item.outcome_followup,
            OutcomeCaptureContext {
                market_snapshot: Some(timed_book_at(0.52, 0.53, 2, detected_at_ms + 120)),
                reference_health: &reference_health,
                market_health: &baseline_market_health,
                market_id: "m",
                token_id: "t",
                elapsed_ms: 120,
            },
        );

        let mut resynced_market_health = baseline_market_health.clone();
        resynced_market_health.resync_count += 1;
        resynced_market_health.status = FeedStatus::Live;
        capture_due_outcomes(
            &mut item.outcome_followup,
            OutcomeCaptureContext {
                market_snapshot: Some(timed_book_at(0.54, 0.55, 3, detected_at_ms + 260)),
                reference_health: &reference_health,
                market_health: &resynced_market_health,
                market_id: "m",
                token_id: "t",
                elapsed_ms: 260,
            },
        );

        let first = item
            .outcome_followup
            .record
            .measurements
            .iter()
            .find(|point| point.target_horizon_ms == 100)
            .unwrap();
        let second = item
            .outcome_followup
            .record
            .measurements
            .iter()
            .find(|point| point.target_horizon_ms == 250)
            .unwrap();
        assert!(first.analysis_eligible);
        assert!(!second.analysis_eligible);
        assert_eq!(
            second.exclusion_reason.as_deref(),
            Some("market_resync_during_horizon")
        );
        assert!(item.record.analysis_eligible);
    }

    #[test]
    fn outcome_missing_points_are_explicit_after_grace() {
        let detected_at_ms = Timestamp::now_ms().as_ms().saturating_sub(11_000);
        let mut item = pending_for_delay_test(detected_at_ms);
        let reference_health = live_health();
        let market_health = live_health();

        capture_due_outcomes(
            &mut item.outcome_followup,
            OutcomeCaptureContext {
                market_snapshot: None,
                reference_health: &reference_health,
                market_health: &market_health,
                market_id: "m",
                token_id: "t",
                elapsed_ms: 10_500,
            },
        );

        assert!(outcomes_complete(&item.outcome_followup));
        assert_eq!(
            item.outcome_followup.record.measurements.len(),
            OUTCOME_TARGETS_MS.len()
        );
        assert!(item
            .outcome_followup
            .record
            .measurements
            .iter()
            .all(|point| !point.analysis_eligible
                && point.exclusion_reason.as_deref() == Some("outcome_snapshot_missing")));
    }

    #[test]
    fn execution_delay_capture_uses_actual_later_book() {
        let detected_at_ms = Timestamp::now_ms().as_ms().saturating_sub(1_000);
        let mut item = pending_for_delay_test(detected_at_ms);
        let phase2 = Phase2Config {
            fee_schedule: FeeSchedule::fee_free(),
            latency_allowance: Price::ZERO,
            safety_buffer: Price::ZERO,
            ..Phase2Config::default()
        };

        let later = timed_book_at(0.54, 0.55, 2, detected_at_ms + 100);
        capture_due_execution_delays(
            &mut item,
            ExecutionDelayCaptureContext {
                market_snapshot: Some(later),
                market_feed_status: FeedStatus::Live,
                tick_size: Some(Price::from_f64(0.01)),
                market_id: "m",
                token_id: "t",
                phase2: &phase2,
                elapsed_ms: 100,
                final_horizon_ms: 5_000,
            },
        );

        let measurement = item
            .record
            .execution_delay_scenarios
            .iter()
            .find(|measurement| measurement.target_delay_ms == 100)
            .expect("100ms scenario");
        assert_eq!(measurement.sampled_delay_ms, 100);
        assert_eq!(measurement.best_ask, Some(Price::from_f64(0.55)));
        assert!(measurement.analysis_eligible);
        assert_eq!(measurement.cost_status, Some(CostStatus::FullyCosted));
        assert_eq!(
            measurement.costs.as_ref().unwrap().execution.average_price,
            Price::from_f64(0.55)
        );
    }

    #[test]
    fn execution_delay_capture_never_reuses_detection_book() {
        let detected_at_ms = Timestamp::now_ms().as_ms().saturating_sub(1_000);
        let mut item = pending_for_delay_test(detected_at_ms);
        let phase2 = Phase2Config {
            fee_schedule: FeeSchedule::fee_free(),
            ..Phase2Config::default()
        };

        let original = item.record.market_at_detection.clone();
        capture_due_execution_delays(
            &mut item,
            ExecutionDelayCaptureContext {
                market_snapshot: Some(original),
                market_feed_status: FeedStatus::Live,
                tick_size: Some(Price::from_f64(0.01)),
                market_id: "m",
                token_id: "t",
                phase2: &phase2,
                elapsed_ms: 5_000,
                final_horizon_ms: 5_000,
            },
        );

        assert!(item.record.execution_delay_scenarios.is_empty());
        assert_eq!(
            item.record.execution_delay_missing_ms,
            EXECUTION_DELAY_TARGETS_MS.to_vec()
        );
        assert!(execution_delays_complete(&item.record));
    }

    #[test]
    fn ineligible_parent_invalidates_delay_scenarios_and_marks_missing_targets() {
        let detected_at_ms = Timestamp::now_ms().as_ms().saturating_sub(1_000);
        let mut item = pending_for_delay_test(detected_at_ms);
        let phase2 = Phase2Config {
            fee_schedule: FeeSchedule::fee_free(),
            latency_allowance: Price::ZERO,
            safety_buffer: Price::ZERO,
            ..Phase2Config::default()
        };

        capture_due_execution_delays(
            &mut item,
            ExecutionDelayCaptureContext {
                market_snapshot: Some(timed_book_at(0.54, 0.55, 2, detected_at_ms + 100)),
                market_feed_status: FeedStatus::Live,
                tick_size: Some(Price::from_f64(0.01)),
                market_id: "m",
                token_id: "t",
                phase2: &phase2,
                elapsed_ms: 100,
                final_horizon_ms: 5_000,
            },
        );
        assert!(item
            .record
            .execution_delay_scenarios
            .iter()
            .all(|measurement| measurement.analysis_eligible));

        item.record.analysis_eligible = false;
        item.record.exclusion_reason = Some("market_resync_during_horizon".to_string());
        enforce_parent_ineligibility(&mut item.record);

        assert!(item
            .record
            .execution_delay_scenarios
            .iter()
            .all(|measurement| !measurement.analysis_eligible));
        assert!(item
            .record
            .execution_delay_scenarios
            .iter()
            .all(|measurement| measurement.exclusion_reason.as_deref()
                == Some("parent_observation_ineligible:market_resync_during_horizon")));
        assert_eq!(
            item.record.execution_delay_missing_ms,
            vec![250, 500, 1_000]
        );
    }

    #[test]
    fn observation_guard_rejects_stale_disconnect_and_resync() {
        let baseline = live_health();
        let guard = ObservationGuard::new("m", "t", &baseline);
        let mut stale = baseline.clone();
        stale.status = FeedStatus::Stale;
        assert_eq!(
            guard.invalidation_reason(&stale, "m", "t"),
            Some("market_stale_during_horizon")
        );
        let mut reconnect = baseline.clone();
        reconnect.reconnect_count += 1;
        reconnect.status = FeedStatus::Live;
        assert_eq!(
            guard.invalidation_reason(&reconnect, "m", "t"),
            Some("market_reconnect_during_horizon")
        );
        let mut resync = baseline.clone();
        resync.resync_count += 1;
        resync.status = FeedStatus::Live;
        assert_eq!(
            guard.invalidation_reason(&resync, "m", "t"),
            Some("market_resync_during_horizon")
        );
    }

    #[test]
    fn reference_guard_rejects_stale_error_reconnect_and_resync() {
        let baseline = live_health();
        let guard = ReferenceObservationGuard::new(&baseline);

        let mut stale = baseline.clone();
        stale.status = FeedStatus::Stale;
        assert_eq!(
            guard.invalidation_reason(&stale),
            Some("reference_stale_during_horizon")
        );

        let mut error = baseline.clone();
        error.errors += 1;
        assert_eq!(
            guard.invalidation_reason(&error),
            Some("reference_error_during_horizon")
        );

        let mut reconnect = baseline.clone();
        reconnect.reconnect_count += 1;
        reconnect.status = FeedStatus::Live;
        assert_eq!(
            guard.invalidation_reason(&reconnect),
            Some("reference_reconnect_during_horizon")
        );

        let mut resync = baseline.clone();
        resync.resync_count += 1;
        resync.status = FeedStatus::Live;
        assert_eq!(
            guard.invalidation_reason(&resync),
            Some("reference_resync_during_horizon")
        );
    }

    #[test]
    fn observation_guard_rejects_market_change_and_book_epoch_change() {
        let baseline = live_health();
        let guard = ObservationGuard::new("m", "t", &baseline);
        assert_eq!(
            guard.invalidation_reason(&baseline, "m2", "t"),
            Some("market_changed_during_horizon")
        );
        let mut reset = baseline.clone();
        reset.resync_count += 1;
        assert_eq!(
            guard.invalidation_reason(&reset, "m", "t"),
            Some("market_resync_during_horizon")
        );
    }

    #[test]
    fn phase5_costs_fail_closed_and_fully_costed_remains_eligible() {
        assert_eq!(
            cost_exclusion_reason(&CostStatus::FeeScheduleUnknown),
            Some("unknown_fee_state")
        );
        assert_eq!(
            cost_exclusion_reason(&CostStatus::InsufficientDepth),
            Some("insufficient_displayed_depth")
        );
        assert_eq!(cost_exclusion_reason(&CostStatus::FullyCosted), None);
    }

    #[test]
    fn clock_disagreement_uses_strict_configured_tolerance() {
        assert!(!clock_disagreement_exceeds_tolerance(25, 25));
        assert!(clock_disagreement_exceeds_tolerance(26, 25));
        assert!(clock_disagreement_exceeds_tolerance(-26, 25));
    }
}
