mod config;
mod orchestrator;

use config::Config;
use orchestrator::Orchestrator;
use std::time::Duration;
use tokio::{
    signal::unix::{signal, SignalKind},
    time::interval,
};
use tracing::info;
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
    let mut health_tick = interval(Duration::from_secs(30));
    health_tick.tick().await;

    loop {
        tokio::select! {
            _ = sigterm.recv() => { info!("SIGTERM — shutting down"); break; }
            _ = sigint.recv()  => { info!("SIGINT — shutting down");  break; }
            _ = health_tick.tick() => { orchestrator.log_health(); }
        }
    }

    orchestrator.shutdown().await;
    info!("trading-service stopped cleanly");
}
