use crate::{
    snapshot::fetch_snapshot,
    wire::{parse_level, WsDepthEvent},
};
use book_engine::binance::{BinanceBook, BinanceDelta};
use core_types::{
    book::BookSnapshot,
    error::BotError,
    feed::{FeedHealth, FeedStatus},
    numeric::Timestamp,
    EventTiming, TimedBookSnapshot,
};
use futures::{SinkExt, StreamExt};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{watch, Notify},
    time::{interval, sleep, MissedTickBehavior},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

const WS_BASE: &str = "wss://data-stream.binance.vision/ws";
const SNAPSHOT_LIMIT: u32 = 5000;
const STALE_THRESHOLD_MS: u64 = 10_000;
const STALE_CHECK_INTERVAL_SECS: u64 = 2;
const BACKOFF_BASE_MS: u64 = 500;
const BACKOFF_MAX_MS: u64 = 30_000;
const BACKOFF_MULTIPLIER: u64 = 2;

#[derive(Clone)]
pub struct BinanceFeedHandle {
    pub book_rx: watch::Receiver<Option<BookSnapshot>>,
    pub timed_book_rx: watch::Receiver<Option<TimedBookSnapshot>>,
    pub health_rx: watch::Receiver<FeedHealth>,
    pub shutdown: Arc<Notify>,
}

pub struct BinanceFeed {
    symbol: String,
    http: reqwest::Client,
    book_tx: watch::Sender<Option<BookSnapshot>>,
    timed_book_tx: watch::Sender<Option<TimedBookSnapshot>>,
    health_tx: watch::Sender<FeedHealth>,
    shutdown: Arc<Notify>,
}

impl BinanceFeed {
    pub fn new(symbol: impl Into<String>) -> (Self, BinanceFeedHandle) {
        let symbol = symbol.into().to_uppercase();
        let (book_tx, book_rx) = watch::channel(None);
        let (timed_book_tx, timed_book_rx) = watch::channel(None);
        let (health_tx, health_rx) = watch::channel(FeedHealth::new());
        let shutdown = Arc::new(Notify::new());
        let handle = BinanceFeedHandle {
            book_rx,
            timed_book_rx,
            health_rx,
            shutdown: Arc::clone(&shutdown),
        };
        let feed = Self {
            symbol,
            http: reqwest::Client::new(),
            book_tx,
            timed_book_tx,
            health_tx,
            shutdown,
        };
        (feed, handle)
    }

    pub async fn run(self) {
        let mut backoff_ms = BACKOFF_BASE_MS;
        loop {
            self.set_status(FeedStatus::Connecting);
            info!("[binance] connecting");
            match self.run_once().await {
                Ok(()) | Err(BotError::Shutdown) => {
                    self.set_status(FeedStatus::Stopped);
                    return;
                }
                Err(e) => {
                    warn!("[binance] error: {e}");
                    self.record_error();
                    self.record_reconnect();
                    tokio::select! {
                        _ = sleep(Duration::from_millis(backoff_ms)) => {}
                        _ = self.shutdown.notified() => {
                            self.set_status(FeedStatus::Stopped);
                            return;
                        }
                    }
                    backoff_ms = (backoff_ms * BACKOFF_MULTIPLIER).min(BACKOFF_MAX_MS);
                }
            }
        }
    }

    async fn run_once(&self) -> Result<(), BotError> {
        let url = format!("{WS_BASE}/{}@depth@100ms", self.symbol.to_lowercase());
        let (ws_stream, _) = connect_async(&url)
            .await
            .map_err(|e| BotError::WebSocket(e.to_string()))?;
        let (mut ws_sink, mut ws_source) = ws_stream.split();
        let mut book = BinanceBook::new(STALE_THRESHOLD_MS);

        self.set_status(FeedStatus::Resyncing);
        let snapshot_future = self.fetch_with_retry();
        tokio::pin!(snapshot_future);

        let snapshot = loop {
            tokio::select! {
                _ = self.shutdown.notified() => return Err(BotError::Shutdown),
                result = &mut snapshot_future => break result?,
                msg = ws_source.next() => {
                    match msg {
                        None => return Err(BotError::FeedDisconnected),
                        Some(Err(e)) => return Err(BotError::WebSocket(e.to_string())),
                        Some(Ok(Message::Text(text))) => {
                            let (delta, _) = self.parse_delta(&text)?;
                            book.buffer_delta(delta)?;
                            self.record_message();
                        }
                        Some(Ok(Message::Ping(data))) => {
                            ws_sink.send(Message::Pong(data))
                                .await
                                .map_err(|e| BotError::WebSocket(e.to_string()))?;
                        }
                        Some(Ok(Message::Close(_))) => return Err(BotError::FeedDisconnected),
                        Some(Ok(_)) => {}
                    }
                }
            }
        };

        book.apply_snapshot(&snapshot.bids, &snapshot.asks, snapshot.last_update_id)?;
        self.set_status(FeedStatus::Live);
        let initial_now = Timestamp::now_ms().as_ms();
        self.publish_book(
            &book,
            Some(EventTiming {
                venue_event_timestamp_ms: None,
                received_at_ms: initial_now,
                processed_at_ms: initial_now,
                internal_processing_us: 0,
                update_id: book.last_update_id(),
            }),
        );
        info!(
            "[binance] synchronised at lastUpdateId={}",
            snapshot.last_update_id
        );

        let mut stale_tick = interval(Duration::from_secs(STALE_CHECK_INTERVAL_SECS));
        stale_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        stale_tick.tick().await;

        loop {
            tokio::select! {
                _ = self.shutdown.notified() => return Ok(()),
                _ = stale_tick.tick() => {
                    if let Err(e) = book.check_stale() {
                        self.set_status(FeedStatus::Stale);
                        return Err(e);
                    }
                }
                msg = ws_source.next() => {
                    match msg {
                        None => return Err(BotError::FeedDisconnected),
                        Some(Err(e)) => return Err(BotError::WebSocket(e.to_string())),
                        Some(Ok(Message::Text(text))) => {
                            let received_at_ms = Timestamp::now_ms().as_ms();
                            let processing_started = Instant::now();
                            let (delta, venue_event_timestamp_ms) = self.parse_delta(&text)?;
                            let update_id = delta.final_update_id;
                            match book.apply_delta(delta) {
                                Ok(()) => {
                                    let processed_at_ms = Timestamp::now_ms().as_ms();
                                    self.publish_book(
                                        &book,
                                        Some(EventTiming {
                                            venue_event_timestamp_ms: Some(venue_event_timestamp_ms),
                                            received_at_ms,
                                            processed_at_ms,
                                            internal_processing_us: processing_started.elapsed().as_micros() as u64,
                                            update_id,
                                        }),
                                    );
                                    self.record_message();
                                }
                                Err(e @ BotError::BookGap { .. }) => {
                                    warn!("[binance] gap — triggering fail-closed resync");
                                    self.record_resync();
                                    return Err(e);
                                }
                                Err(e) => return Err(e),
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            ws_sink.send(Message::Pong(data))
                                .await
                                .map_err(|e| BotError::WebSocket(e.to_string()))?;
                        }
                        Some(Ok(Message::Close(_))) => return Err(BotError::FeedDisconnected),
                        Some(Ok(_)) => {}
                    }
                }
            }
        }
    }
    fn parse_delta(&self, text: &str) -> Result<(BinanceDelta, u64), BotError> {
        let event: WsDepthEvent =
            serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
                reason: e.to_string(),
            })?;
        if event.event_type != "depthUpdate" {
            return Err(BotError::MalformedMessage {
                reason: format!("unexpected Binance event type: {}", event.event_type),
            });
        }
        if event.symbol != self.symbol {
            return Err(BotError::MalformedMessage {
                reason: format!(
                    "unexpected Binance symbol: expected {}, got {}",
                    self.symbol, event.symbol
                ),
            });
        }

        let bids = event
            .bids
            .iter()
            .map(|pair| {
                parse_level(pair).ok_or_else(|| BotError::MalformedMessage {
                    reason: format!("invalid Binance bid level: {pair:?}"),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let asks = event
            .asks
            .iter()
            .map(|pair| {
                parse_level(pair).ok_or_else(|| BotError::MalformedMessage {
                    reason: format!("invalid Binance ask level: {pair:?}"),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok((
            BinanceDelta {
                first_update_id: event.first_update_id,
                final_update_id: event.final_update_id,
                bids,
                asks,
            },
            event.event_time,
        ))
    }

    async fn fetch_with_retry(&self) -> Result<crate::snapshot::ParsedSnapshot, BotError> {
        let mut attempts = 0u32;
        let mut backoff = BACKOFF_BASE_MS;
        loop {
            match fetch_snapshot(&self.http, &self.symbol, SNAPSHOT_LIMIT).await {
                Ok(snapshot) => return Ok(snapshot),
                Err(e) => {
                    attempts += 1;
                    if attempts >= 5 {
                        return Err(e);
                    }
                    warn!("[binance] snapshot fetch failed (attempt {attempts}): {e}");
                    tokio::select! {
                        _ = sleep(Duration::from_millis(backoff)) => {}
                        _ = self.shutdown.notified() => return Err(BotError::Shutdown),
                    }
                    backoff = (backoff * BACKOFF_MULTIPLIER).min(BACKOFF_MAX_MS);
                }
            }
        }
    }

    fn set_status(&self, status: FeedStatus) {
        self.health_tx.send_modify(|health| health.status = status);
    }

    fn record_message(&self) {
        self.health_tx.send_modify(FeedHealth::record_message);
    }

    fn record_error(&self) {
        self.health_tx.send_modify(FeedHealth::record_error);
    }

    fn record_reconnect(&self) {
        self.health_tx.send_modify(FeedHealth::record_reconnect);
    }

    fn record_resync(&self) {
        self.health_tx.send_modify(FeedHealth::record_resync);
    }

    fn publish_book(&self, book: &BinanceBook, timing: Option<EventTiming>) {
        if book.is_valid() {
            if let Ok(snapshot) = book.snapshot() {
                let _ = self.book_tx.send(Some(snapshot.clone()));
                if let Some(timing) = timing {
                    if timing.update_id == snapshot.last_update_id {
                        let _ = self.timed_book_tx.send(Some(TimedBookSnapshot {
                            book: snapshot,
                            timing,
                        }));
                    }
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use core_types::{
        book::BookLevel,
        numeric::{Price, Qty},
    };

    #[test]
    fn test_coalescing_channel() {
        let (tx, mut rx) = watch::channel::<Option<BookSnapshot>>(None);
        for i in 1u64..=3 {
            let snapshot = BookSnapshot {
                bids: vec![BookLevel::new(
                    Price::from_f64(0.65),
                    Qty::from_f64(i as f64 * 10.0),
                )],
                asks: vec![BookLevel::new(Price::from_f64(0.66), Qty::from_f64(10.0))],
                last_update_id: i,
                captured_at_ms: 0,
            };
            tx.send(Some(snapshot)).unwrap();
        }
        let latest = rx.borrow_and_update().clone();
        assert_eq!(latest.unwrap().last_update_id, 3);
        assert!(!rx.has_changed().unwrap());
    }

    #[test]
    fn test_record_resync_advances_health_epoch() {
        let (feed, handle) = BinanceFeed::new("BTCUSDT");
        assert_eq!(handle.health_rx.borrow().resync_count, 0);
        feed.record_resync();
        let health = handle.health_rx.borrow().clone();
        assert_eq!(health.resync_count, 1);
        assert_eq!(health.status, FeedStatus::Resyncing);
    }

    #[test]
    fn test_parse_delta_rejects_wrong_symbol() {
        let (feed, _) = BinanceFeed::new("BTCUSDT");
        let raw = r#"{"e":"depthUpdate","E":1,"s":"ETHUSDT","U":1,"u":1,"b":[],"a":[]}"#;
        assert!(matches!(
            feed.parse_delta(raw),
            Err(BotError::MalformedMessage { .. })
        ));
    }

    #[test]
    fn test_parse_delta_preserves_update_range() {
        let (feed, _) = BinanceFeed::new("BTCUSDT");
        let raw =
            r#"{"e":"depthUpdate","E":1,"s":"BTCUSDT","U":10,"u":12,"b":[["1.0","2.0"]],"a":[]}"#;
        let (delta, event_time) = feed.parse_delta(raw).unwrap();
        assert_eq!(event_time, 1);
        assert_eq!(delta.first_update_id, 10);
        assert_eq!(delta.final_update_id, 12);
    }
}
