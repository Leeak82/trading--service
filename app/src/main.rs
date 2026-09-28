mod accounting_runtime;
mod config;
mod edge_lab_runtime;
mod execution_runtime;
mod orchestrator;
mod shadow_runtime;

use config::Config;
use core_types::order::TokenId;
use execution_runtime::ExecutionRuntime;
use orchestrator::Orchestrator;
use std::{sync::Arc, time::Duration};
use tokio::{
    signal::unix::{signal, SignalKind},
    sync::Notify,
    time::interval,
};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[fatal] configuration error: {}", e);
            std::process::exit(1);
        }
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&cfg.log_level)),
        )
        .with_target(true)
        .compact()
        .init();

    info!("trading-service starting");
    info!("  binance_symbol       = {}", cfg.binance_symbol);
    info!("  polymarket_market_id = {}", cfg.polymarket_market_id);
    info!(
        "  user_feed            = {}",
        if cfg.has_polymarket_credentials() {
            "enabled"
        } else {
            "disabled"
        }
    );
    info!(
        "  phase3_live_execution = {}",
        if cfg.phase3.live_execution_enabled {
            "enabled"
        } else {
            "disabled"
        }
    );

    let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
    let mut sigint = signal(SignalKind::interrupt()).expect("SIGINT handler");

    let mut orchestrator = match Orchestrator::start(&cfg).await {
        Ok(value) => value,
        Err(error) => {
            eprintln!("[fatal] Phase 4 recovery initialization failed: {error}");
            std::process::exit(1);
        }
    };
    let edge_lab_runtime = if cfg.phase5.enabled {
        match edge_lab_runtime::spawn_edge_lab_runtime(&cfg, &orchestrator) {
            Ok(runtime) => {
                info!(
                    session_id = %runtime.session_id,
                    records_path = %runtime.records_path,
                    outcomes_path = %runtime.outcomes_path,
                    "[phase5] edge lab capture enabled; live execution remains disabled"
                );
                Some(runtime)
            }
            Err(error) => {
                eprintln!("[fatal] Phase 5 edge lab initialization failed: {error}");
                orchestrator.shutdown().await;
                std::process::exit(1);
            }
        }
    } else {
        info!("[phase5] edge lab disabled by configuration");
        None
    };

    let accounting_shutdown = Arc::new(Notify::new());
    let accounting_runtime = orchestrator.take_poly_fill_rx().map(|fill_rx| {
        accounting_runtime::spawn_accounting_runtime(fill_rx, Arc::clone(&accounting_shutdown))
    });
    let accounting_rx = accounting_runtime
        .as_ref()
        .map(|runtime| runtime.snapshot_rx.clone());

    let mut accounting_address = cfg.accounting_address_hint();
    let execution_client = if let Some(sdk_cfg) = cfg.sdk_execution_config() {
        match market_polymarket::PolymarketSdkExecution::connect(sdk_cfg).await {
            Ok(client) => {
                accounting_address = Some(client.account_address());
                match client
                    .preflight(&TokenId::new(cfg.polymarket_token_id.clone()))
                    .await
                {
                    Ok(preflight) => info!(
                        account = %preflight.account_address,
                        buy_ready = preflight.buy_ready(),
                        sell_ready = preflight.sell_ready(),
                        closed_only = preflight.closed_only,
                        "[phase3-execution] read-only preflight complete"
                    ),
                    Err(error) => warn!("[phase3-execution] preflight unavailable: {error}"),
                }
                Some(Arc::new(client))
            }
            Err(error) => {
                warn!("[phase3-execution] signer/auth validation unavailable: {error}");
                None
            }
        }
    } else {
        info!(
            "[phase3-execution] signing client not configured; live execution remains unavailable"
        );
        None
    };

    if let (Some(runtime), Some(account)) = (&accounting_runtime, accounting_address) {
        match market_polymarket::fetch_position_bootstrap(&account).await {
            Ok(bootstrap) => {
                let position_count = bootstrap.positions.len();
                match runtime.bootstrap_tx.send(bootstrap).await {
                    Ok(()) => info!(
                        positions = position_count,
                        daily_pnl_known = false,
                        "[phase3-accounting] authoritative position bootstrap submitted"
                    ),
                    Err(_) => warn!("[phase3-accounting] bootstrap channel closed before seed"),
                }
            }
            Err(error) => warn!("[phase3-accounting] position bootstrap unavailable: {error}"),
        }
    } else if accounting_runtime.is_some() {
        warn!("[phase3-accounting] no trustworthy account/funder address; ledger remains uninitialized");
    }

    let execution_runtime = Arc::new(ExecutionRuntime::new(
        cfg.phase3.live_execution_enabled,
        cfg.phase2.risk.kill_switch,
        Arc::clone(&orchestrator.execution_coordinator),
        execution_client,
        accounting_rx.clone(),
        orchestrator.binance_book_rx.clone(),
        orchestrator.poly_book_rx.clone(),
    ));

    let shadow_shutdown = Arc::new(Notify::new());
    let shadow_task = if cfg.phase2.shadow_enabled {
        Some(shadow_runtime::spawn_shadow_runtime(
            shadow_runtime::ShadowRuntimeConfig {
                phase2: cfg.phase2.clone(),
                phase3: cfg.phase3.clone(),
                binance_symbol: cfg.binance_symbol.clone(),
                market_id: cfg.polymarket_market_id.clone(),
                token_id: cfg.polymarket_token_id.clone(),
            },
            &orchestrator,
            accounting_rx,
            Arc::clone(&execution_runtime),
            Arc::clone(&shadow_shutdown),
        ))
    } else {
        info!("[phase2-shadow] disabled by configuration");
        None
    };
    let mut health_tick = interval(Duration::from_secs(30));
    health_tick.tick().await;

    loop {
        tokio::select! {
            _ = sigterm.recv() => {
                info!("SIGTERM — shutting down");
                execution_runtime.activate_kill_switch();
                break;
            }
            _ = sigint.recv()  => {
                info!("SIGINT — shutting down");
                execution_runtime.activate_kill_switch();
                break;
            }
            _ = health_tick.tick() => { orchestrator.log_health(); }
        }
    }

    shadow_shutdown.notify_one();
    if let Some(task) = shadow_task {
        if let Err(e) = task.await {
            warn!("[phase2-shadow] task join error: {:?}", e);
        }
    }

    if let Some(runtime) = edge_lab_runtime {
        runtime.shutdown.notify_one();
        match runtime.task.await {
            Ok(Ok(())) => info!("[phase5] edge lab stopped cleanly"),
            Ok(Err(error)) => warn!("[phase5] edge lab stopped with error: {error}"),
            Err(error) => warn!("[phase5] edge lab task join error: {error}"),
        }
    }

    execution_runtime.shutdown(true).await;

    accounting_shutdown.notify_one();
    if let Some(runtime) = accounting_runtime {
        drop(runtime.bootstrap_tx);
        if let Err(e) = runtime.task.await {
            warn!("[phase3-accounting] task join error: {:?}", e);
        }
    }

    orchestrator.shutdown().await;
    info!("trading-service stopped cleanly");
}
