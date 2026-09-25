use core_types::order::FillEvent;
use execution_engine::{LedgerBootstrap, LedgerStatus, PortfolioLedger, PortfolioSnapshot};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, watch, Notify},
    task::JoinHandle,
};
use tracing::{info, warn};

pub struct AccountingRuntime {
    pub snapshot_rx: watch::Receiver<PortfolioSnapshot>,
    pub bootstrap_tx: mpsc::Sender<LedgerBootstrap>,
    pub task: JoinHandle<()>,
}

pub fn spawn_accounting_runtime(
    mut fill_rx: mpsc::Receiver<FillEvent>,
    shutdown: Arc<Notify>,
) -> AccountingRuntime {
    let (snapshot_tx, snapshot_rx) = watch::channel(PortfolioSnapshot::default());
    let (bootstrap_tx, mut bootstrap_rx) = mpsc::channel::<LedgerBootstrap>(4);

    let task = tokio::spawn(async move {
        let mut ledger = PortfolioLedger::new();
        info!("[phase3-accounting] started status=UNINITIALIZED");

        loop {
            tokio::select! {
                _ = shutdown.notified() => {
                    info!(
                        "[phase3-accounting] stopped status={:?} fills_applied={}",
                        ledger.status(),
                        ledger.snapshot().fills_applied
                    );
                    break;
                }
                maybe_bootstrap = bootstrap_rx.recv() => {
                    match maybe_bootstrap {
                        Some(bootstrap) => {
                            if let Err(error) = ledger.bootstrap(bootstrap) {
                                warn!("[phase3-accounting] bootstrap failed: {error}");
                            } else {
                                info!("[phase3-accounting] portfolio bootstrap accepted");
                            }
                            let _ = snapshot_tx.send(ledger.snapshot());
                        }
                        None => {
                            warn!("[phase3-accounting] bootstrap channel closed");
                        }
                    }
                }
                maybe_fill = fill_rx.recv() => {
                    match maybe_fill {
                        Some(fill) => {
                            if let Err(error) = ledger.observe_fill(fill) {
                                warn!("[phase3-accounting] fill reconciliation failed: {error}");
                            }
                            let _ = snapshot_tx.send(ledger.snapshot());
                        }
                        None => {
                            warn!("[phase3-accounting] authoritative fill channel closed");
                            break;
                        }
                    }
                }
            }
        }

        if ledger.status() != LedgerStatus::Ready {
            let _ = snapshot_tx.send(ledger.snapshot());
        }
    });

    AccountingRuntime {
        snapshot_rx,
        bootstrap_tx,
        task,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::{
        numeric::{Price, Qty, Timestamp},
        order::{MarketId, Side, TokenId},
    };
    use execution_engine::{LedgerBootstrap, Value};
    use tokio::time::{sleep, Duration};

    fn fill() -> FillEvent {
        FillEvent {
            fill_id: "fill-1".to_string(),
            order_id: "order-1".to_string(),
            market_id: MarketId::new("market"),
            token_id: TokenId::new("token"),
            side: Side::Bid,
            price: Price::from_f64(0.4),
            qty: Qty::from_f64(2.0),
            fee_rate_bps: Some(Qty::ZERO),
            timestamp: Timestamp(20),
            trader_side: Some("TAKER".to_string()),
            is_taker: true,
        }
    }

    #[tokio::test]
    async fn fill_waits_for_bootstrap_then_replays() {
        let (fill_tx, fill_rx) = mpsc::channel(4);
        let shutdown = Arc::new(Notify::new());
        let runtime = spawn_accounting_runtime(fill_rx, Arc::clone(&shutdown));
        let mut snapshot_rx = runtime.snapshot_rx.clone();

        fill_tx.send(fill()).await.unwrap();
        snapshot_rx.changed().await.unwrap();
        assert_eq!(snapshot_rx.borrow().status, LedgerStatus::Uninitialized);
        assert_eq!(snapshot_rx.borrow().pending_fill_count, 1);

        runtime
            .bootstrap_tx
            .send(LedgerBootstrap {
                as_of: Timestamp(10),
                positions: vec![],
                realized_pnl_today: Value::ZERO,
                daily_pnl_known: true,
                fees_paid_today: Value::ZERO,
            })
            .await
            .unwrap();
        snapshot_rx.changed().await.unwrap();
        assert_eq!(snapshot_rx.borrow().status, LedgerStatus::Ready);
        assert_eq!(snapshot_rx.borrow().gross_exposure, Qty::from_f64(2.0));
        assert_eq!(snapshot_rx.borrow().fills_applied, 1);

        shutdown.notify_one();
        runtime.task.await.unwrap();
        sleep(Duration::from_millis(1)).await;
    }
}
