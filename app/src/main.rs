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

    let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
    let mut sigint = signal(SignalKind::interrupt()).expect("SIGINT handler");

    let orchestrator = Orchestrator::start(&cfg).await;
    let shadow_shutdown = Arc::new(Notify::new());
    let shadow_task = if cfg.phase2.shadow_enabled {
        Some(shadow_runtime::spawn_shadow_runtime(
            cfg.phase2.clone(),
            cfg.binance_symbol.clone(),
            cfg.polymarket_market_id.clone(),
            cfg.polymarket_token_id.clone(),
            &orchestrator,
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
    orchestrator.shutdown().await;
    info!("trading-service stopped cleanly");
}
