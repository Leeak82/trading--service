use crate::config::Config;
use core_types::{
    book::BookSnapshot, feed::FeedHealth, numeric::Price, order::FillEvent, TimedBookSnapshot,
    TimedTopOfBook,
};
use execution_engine::ExecutionCoordinator;
use market_binance::feed::BinanceFeed;
use market_polymarket::{
    feed::PolymarketFeed,
    user_feed::{AccountState, PolymarketCredentials, PolymarketUserFeed},
};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, watch, Mutex, Notify},
    task::JoinHandle,
};
use tracing::{info, warn};

pub struct Orchestrator {
    pub binance_book_rx: watch::Receiver<Option<BookSnapshot>>,
    pub binance_timed_book_rx: watch::Receiver<Option<TimedBookSnapshot>>,
    pub binance_health_rx: watch::Receiver<FeedHealth>,
    pub poly_book_rx: watch::Receiver<Option<BookSnapshot>>,
    pub poly_timed_book_rx: watch::Receiver<Option<TimedBookSnapshot>>,
    pub poly_top_of_book_rx: watch::Receiver<Option<TimedTopOfBook>>,
    pub poly_tick_size_rx: watch::Receiver<Option<Price>>,
    pub poly_health_rx: watch::Receiver<FeedHealth>,
    pub poly_fill_rx: Option<mpsc::Receiver<FillEvent>>,
    pub poly_user_health_rx: Option<watch::Receiver<FeedHealth>>,
    pub poly_account_state_rx: Option<watch::Receiver<AccountState>>,
    pub execution_coordinator: Arc<Mutex<ExecutionCoordinator>>,
    binance_shutdown: Arc<Notify>,
    poly_shutdown: Arc<Notify>,
    poly_user_shutdown: Option<Arc<Notify>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Orchestrator {
    pub async fn start(cfg: &Config) -> Result<Self, String> {
        let execution_coordinator = Arc::new(Mutex::new(
            ExecutionCoordinator::load(&cfg.phase3.execution_state_path)
                .map_err(|e| format!("load Phase 4 execution state: {e}"))?,
        ));
        info!("[orchestrator] starting feeds");
        let (binance_feed, binance_handle) = BinanceFeed::new(&cfg.binance_symbol);
        let binance_book_rx = binance_handle.book_rx.clone();
        let binance_timed_book_rx = binance_handle.timed_book_rx.clone();
        let binance_health_rx = binance_handle.health_rx.clone();
        let binance_shutdown = Arc::clone(&binance_handle.shutdown);
        let binance_task = tokio::spawn(async move { binance_feed.run().await });
        info!(
            "[orchestrator] Binance feed started (symbol={})",
            cfg.binance_symbol
        );

        let (poly_feed, poly_handle) =
            PolymarketFeed::new(&cfg.polymarket_market_id, &cfg.polymarket_token_id);
        let poly_book_rx = poly_handle.book_rx.clone();
        let poly_timed_book_rx = poly_handle.timed_book_rx.clone();
        let poly_top_of_book_rx = poly_handle.top_of_book_rx.clone();
        let poly_tick_size_rx = poly_handle.tick_size_rx.clone();
        let poly_health_rx = poly_handle.health_rx.clone();
        let poly_shutdown = Arc::clone(&poly_handle.shutdown);
        let poly_task = tokio::spawn(async move { poly_feed.run().await });
        info!(
            "[orchestrator] Polymarket public feed started (market={})",
            cfg.polymarket_market_id
        );

        let (
            poly_fill_rx,
            poly_user_health_rx,
            poly_account_state_rx,
            poly_user_shutdown,
            user_task,
        ) = if cfg.has_polymarket_credentials() {
            let creds = PolymarketCredentials {
                api_key: cfg.polymarket_api_key.clone().unwrap(),
                api_secret: cfg.polymarket_api_secret.clone().unwrap(),
                api_passphrase: cfg.polymarket_api_passphrase.clone().unwrap(),
                signer_address: cfg.polymarket_signer_address.clone().unwrap(),
            };
            let (user_feed, fill_rx, health_rx, account_state_rx, shutdown) =
                PolymarketUserFeed::new_with_coordinator(
                    creds,
                    &cfg.polymarket_market_id,
                    Arc::clone(&execution_coordinator),
                );
            let sd2 = Arc::clone(&shutdown);
            let task = tokio::spawn(async move { user_feed.run().await });
            info!("[orchestrator] Polymarket user feed started");
            (
                Some(fill_rx),
                Some(health_rx),
                Some(account_state_rx),
                Some(sd2),
                Some(task),
            )
        } else {
            info!("[orchestrator] Polymarket user feed skipped (no credentials)");
            (None, None, None, None, None)
        };

        let mut tasks = vec![binance_task, poly_task];
        if let Some(t) = user_task {
            tasks.push(t);
        }

        Ok(Self {
            binance_book_rx,
            binance_timed_book_rx,
            binance_health_rx,
            poly_book_rx,
            poly_timed_book_rx,
            poly_top_of_book_rx,
            poly_tick_size_rx,
            poly_health_rx,
            poly_fill_rx,
            poly_user_health_rx,
            poly_account_state_rx,
            execution_coordinator,
            binance_shutdown,
            poly_shutdown,
            poly_user_shutdown,
            tasks,
        })
    }
    pub fn take_poly_fill_rx(&mut self) -> Option<mpsc::Receiver<FillEvent>> {
        self.poly_fill_rx.take()
    }

    pub fn binance_book_live(&self) -> bool {
        self.binance_health_rx.borrow().status.is_usable()
    }
    pub fn poly_book_live(&self) -> bool {
        self.poly_health_rx.borrow().status.is_usable()
    }
    pub fn poly_user_live(&self) -> bool {
        let feed_live = self
            .poly_user_health_rx
            .as_ref()
            .map(|rx| rx.borrow().status.is_usable())
            .unwrap_or(false);
        let account_ready = self
            .poly_account_state_rx
            .as_ref()
            .map(|rx| *rx.borrow() == AccountState::Ready)
            .unwrap_or(false);
        feed_live && account_ready
    }

    pub fn log_health(&self) {
        let b = self.binance_health_rx.borrow().status;
        let p = self.poly_health_rx.borrow().status;
        let u = self
            .poly_user_health_rx
            .as_ref()
            .map(|rx| format!("{}", rx.borrow().status))
            .unwrap_or_else(|| "N/A".to_string());
        let b_book = self.binance_book_rx.borrow().is_some();
        let p_book = self.poly_book_rx.borrow().is_some();
        let account_state = self
            .poly_account_state_rx
            .as_ref()
            .map(|rx| rx.borrow().to_string())
            .unwrap_or_else(|| "N/A".to_string());
        let pending_fills = self.poly_fill_rx.as_ref().map(|rx| rx.len()).unwrap_or(0);
        info!(
            "[health] binance={} live={} book={} polymarket-pub={} live={} book={} polymarket-user={} account={} live={} pending-fills={}",
            b, self.binance_book_live(), b_book,
            p, self.poly_book_live(), p_book,
            u, account_state, self.poly_user_live(), pending_fills
        );
    }

    pub async fn shutdown(self) {
        info!("[orchestrator] initiating shutdown");
        self.binance_shutdown.notify_one();
        self.poly_shutdown.notify_one();
        if let Some(s) = &self.poly_user_shutdown {
            s.notify_one();
        }
        for task in self.tasks {
            if let Err(e) = task.await {
                warn!("[orchestrator] task join error: {:?}", e);
            }
        }
        info!("[orchestrator] all feeds stopped");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::feed::FeedStatus;
    use tokio::time::Duration;
    #[tokio::test]
    async fn test_graceful_shutdown_notify_propagates() {
        let shutdown = Arc::new(Notify::new());
        let sd2 = Arc::clone(&shutdown);
        let task = tokio::spawn(async move { sd2.notified().await });
        shutdown.notify_one();
        let result = tokio::time::timeout(Duration::from_millis(500), task).await;
        assert!(result.is_ok());
        assert!(result.unwrap().is_ok());
    }
    #[test]
    fn test_only_live_status_is_usable() {
        assert!(!FeedStatus::Connecting.is_usable());
        assert!(!FeedStatus::Reconnecting.is_usable());
        assert!(!FeedStatus::Resyncing.is_usable());
        assert!(!FeedStatus::Stale.is_usable());
        assert!(!FeedStatus::Stopped.is_usable());
        assert!(!FeedStatus::Error.is_usable());
        assert!(FeedStatus::Live.is_usable());
    }
}
