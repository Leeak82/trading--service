mod accounting_runtime;
mod config;
mod orchestrator;
mod shadow_runtime;

use config::Config;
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

    let mut orchestrator = Orchestrator::start(&cfg).await;
    let accounting_shutdown = Arc::new(Notify::new());
    let accounting_runtime = orchestrator.take_poly_fill_rx().map(|fill_rx| {
        accounting_runtime::spawn_accounting_runtime(fill_rx, Arc::clone(&accounting_shutdown))
    });
    let accounting_rx = accounting_runtime
        .as_ref()
        .map(|runtime| runtime.snapshot_rx.clone());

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
            _ = sigterm.recv() => { info!("SIGTERM — shutting down"); break; }
            _ = sigint.recv()  => { info!("SIGINT — shutting down");  break; }
            _ = health_tick.tick() => { orchestrator.log_health(); }
        }
    }

    shadow_shutdown.notify_one();
    if let Some(task) = shadow_task {
        if let Err(e) = task.await {
            warn!("[phase2-shadow] task join error: {:?}", e);
        }
    }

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
