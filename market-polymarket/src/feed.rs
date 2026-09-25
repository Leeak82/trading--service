use crate::wire::{
    parse_price, parse_qty, parse_side, BestBidAskEvent, BookEvent, PriceChangeEvent, SubscribeMsg,
    TradeEvent, WireLevel,
};
use book_engine::polymarket::{
    PolymarketBestBidAsk, PolymarketBook, PolymarketPriceChange, PolymarketSide,
    PolymarketTickSize, PolymarketTrade,
};
use core_types::{
    book::{BookLevel, BookSnapshot},
    error::BotError,
    feed::{FeedHealth, FeedStatus},
    numeric::{Price, Qty, Timestamp},
    order::Side,
};
use futures::{SinkExt, StreamExt};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{watch, Notify},
    time::{interval, sleep, MissedTickBehavior},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, warn};

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const REST_SNAPSHOT_URL: &str = "https://clob.polymarket.com/book";
const STALE_THRESHOLD_MS: u64 = 15_000;
const HEARTBEAT_TIMEOUT_MS: u64 = 30_000;
const HEARTBEAT_INTERVAL_SECS: u64 = 10;
const BACKOFF_BASE_MS: u64 = 500;
const BACKOFF_MAX_MS: u64 = 30_000;
const BACKOFF_MULTIPLIER: u64 = 2;

#[derive(Clone)]
pub struct PolymarketFeedHandle {
    pub book_rx: watch::Receiver<Option<BookSnapshot>>,
    pub tick_size_rx: watch::Receiver<Option<Price>>,
    pub health_rx: watch::Receiver<FeedHealth>,
    pub shutdown: Arc<Notify>,
}

#[derive(serde::Deserialize, Debug)]
struct RestBook {
    bids: Vec<RestLevel>,
    asks: Vec<RestLevel>,
}

#[derive(serde::Deserialize, Debug)]
struct RestLevel {
    price: String,
    size: String,
}

pub struct PolymarketFeed {
    market_id: String,
    token_id: String,
    http: reqwest::Client,
    book_tx: watch::Sender<Option<BookSnapshot>>,
    tick_size_tx: watch::Sender<Option<Price>>,
    health_tx: watch::Sender<FeedHealth>,
    shutdown: Arc<Notify>,
}

impl PolymarketFeed {
    pub fn new(
        market_id: impl Into<String>,
        token_id: impl Into<String>,
    ) -> (Self, PolymarketFeedHandle) {
        let (book_tx, book_rx) = watch::channel(None);
        let (tick_size_tx, tick_size_rx) = watch::channel(None);
        let (health_tx, health_rx) = watch::channel(FeedHealth::new());
        let shutdown = Arc::new(Notify::new());
        let handle = PolymarketFeedHandle {
            book_rx,
            tick_size_rx,
            health_rx,
            shutdown: Arc::clone(&shutdown),
        };
        let feed = Self {
            market_id: market_id.into(),
            token_id: token_id.into(),
            http: reqwest::Client::new(),
            book_tx,
            tick_size_tx,
            health_tx,
            shutdown,
        };
        (feed, handle)
    }

    pub async fn run(self) {
        let mut backoff_ms = BACKOFF_BASE_MS;
        loop {
            self.set_status(FeedStatus::Connecting);
            match self.run_once().await {
                Ok(()) | Err(BotError::Shutdown) => {
                    self.set_status(FeedStatus::Stopped);
                    return;
                }
                Err(e) => {
                    warn!("[polymarket-pub] error: {e}");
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
        let (ws_stream, _) = connect_async(WS_URL)
            .await
            .map_err(|e| BotError::WebSocket(e.to_string()))?;
        let (mut ws_sink, mut ws_source) = ws_stream.split();

        let sub = SubscribeMsg::market_channel(&self.token_id);
        let sub_json = serde_json::to_string(&sub).map_err(|e| BotError::Json(e.to_string()))?;
        ws_sink
            .send(Message::Text(sub_json))
            .await
            .map_err(|e| BotError::WebSocket(e.to_string()))?;

        let mut book = PolymarketBook::new(STALE_THRESHOLD_MS);
        self.set_status(FeedStatus::Resyncing);
        self.load_snapshot(&mut book).await?;
        self.set_status(FeedStatus::Live);
        self.publish_book(&book);

        let mut heartbeat = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        heartbeat.tick().await;
        let mut last_message = Timestamp::now_ms();

        loop {
            tokio::select! {
                _ = self.shutdown.notified() => return Ok(()),
                _ = heartbeat.tick() => {
                    if last_message.elapsed_ms() > HEARTBEAT_TIMEOUT_MS {
                        self.set_status(FeedStatus::Stale);
                        return Err(BotError::FeedStale { elapsed_ms: last_message.elapsed_ms() });
                    }
                    ws_sink
                        .send(Message::Text("PING".to_string()))
                        .await
                        .map_err(|e| BotError::WebSocket(e.to_string()))?;
                }
                msg = ws_source.next() => {
                    match msg {
                        None => return Err(BotError::FeedDisconnected),
                        Some(Err(e)) => return Err(BotError::WebSocket(e.to_string())),
                        Some(Ok(Message::Text(text))) => {
                            last_message = Timestamp::now_ms();
                            self.record_message();
                            if text.trim() == "PONG" {
                                continue;
                            }
                            match self.handle_message(&text, &mut book) {
                                Ok(()) => {}
                                Err(BotError::BookInvalid) => {
                                    self.set_status(FeedStatus::Resyncing);
                                    book.reset();
                                    self.load_snapshot(&mut book).await?;
                                    self.set_status(FeedStatus::Live);
                                }
                                Err(BotError::MalformedMessage { ref reason }) => {
                                    warn!("[polymarket-pub] malformed: {reason}");
                                    self.record_error();
                                    continue;
                                }
                                Err(e) => return Err(e),
                            }
                            self.publish_book(&book);
                            if let Err(e) = book.check_stale() {
                                self.set_status(FeedStatus::Stale);
                                return Err(e);
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            ws_sink
                                .send(Message::Pong(data))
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

    fn handle_message(&self, text: &str, book: &mut PolymarketBook) -> Result<(), BotError> {
        if text.trim_start().starts_with('[') {
            let events: Vec<serde_json::Value> =
                serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            for value in events {
                self.dispatch_value(value, book)?;
            }
        } else {
            let value: serde_json::Value =
                serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            self.dispatch_value(value, book)?;
        }
        Ok(())
    }

    fn matches_subscription(&self, market: &str, asset_id: &str) -> bool {
        market == self.market_id && asset_id == self.token_id
    }
    fn dispatch_value(
        &self,
        val: serde_json::Value,
        book: &mut PolymarketBook,
    ) -> Result<(), BotError> {
        let event_type = val.get("event_type").and_then(|v| v.as_str()).unwrap_or("");

        match event_type {
            "book" => {
                let ev: BookEvent =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if !self.matches_subscription(&ev.market, &ev.asset_id) {
                    return Ok(());
                }
                let bids = parse_wire_levels(&ev.bids)?;
                let asks = parse_wire_levels(&ev.asks)?;
                book.apply_snapshot(&bids, &asks);
            }
            "price_change" => {
                let ev: PriceChangeEvent =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if ev.market != self.market_id {
                    return Ok(());
                }
                for change in ev
                    .price_changes
                    .into_iter()
                    .filter(|change| change.asset_id == self.token_id)
                {
                    book.apply_price_change(&PolymarketPriceChange {
                        side: to_pm_side(parse_side(&change.side)?),
                        price: parse_price(&change.price)?,
                        size: parse_qty(&change.size)?,
                    })?;
                    if change.best_bid.is_some() || change.best_ask.is_some() {
                        book.apply_best_bid_ask(&PolymarketBestBidAsk {
                            best_bid: change.best_bid.as_deref().map(parse_price).transpose()?,
                            best_ask: change.best_ask.as_deref().map(parse_price).transpose()?,
                        })?;
                    }
                }
            }
            "last_trade_price" => {
                let ev: TradeEvent =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if !self.matches_subscription(&ev.market, &ev.asset_id) {
                    return Ok(());
                }
                let size = ev
                    .size
                    .as_deref()
                    .map(parse_qty)
                    .transpose()?
                    .unwrap_or(Qty::ZERO);
                book.record_trade(&PolymarketTrade {
                    price: parse_price(&ev.price)?,
                    size,
                    side: to_pm_side(parse_side(&ev.side)?),
                    timestamp: parse_wire_timestamp(ev.timestamp.as_deref()),
                })?;
            }
            "tick_size_change" => {
                let market = val.get("market").and_then(|v| v.as_str()).unwrap_or("");
                let asset_id = val.get("asset_id").and_then(|v| v.as_str()).unwrap_or("");
                if !self.matches_subscription(market, asset_id) {
                    return Ok(());
                }
                let new_tick = val
                    .get("new_tick_size")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| BotError::MalformedMessage {
                        reason: "missing new_tick_size".to_string(),
                    })?;
                book.apply_tick_size(&PolymarketTickSize {
                    new_tick_size: parse_price(new_tick)?,
                })?;
            }
            "best_bid_ask" => {
                let ev: BestBidAskEvent =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if !self.matches_subscription(&ev.market, &ev.asset_id) {
                    return Ok(());
                }
                book.apply_best_bid_ask(&PolymarketBestBidAsk {
                    best_bid: ev.best_bid.as_deref().map(parse_price).transpose()?,
                    best_ask: ev.best_ask.as_deref().map(parse_price).transpose()?,
                })?;
            }
            "new_market" | "market_resolved" => {
                debug!("[polymarket-pub] lifecycle event: {event_type}");
            }
            other => debug!("[polymarket-pub] unknown event_type: {other}"),
        }
        Ok(())
    }
    async fn load_snapshot(&self, book: &mut PolymarketBook) -> Result<(), BotError> {
        let mut backoff = BACKOFF_BASE_MS;
        let mut attempts = 0u32;
        loop {
            match self.fetch_snapshot().await {
                Ok((bids, asks)) => {
                    book.apply_snapshot(&bids, &asks);
                    return Ok(());
                }
                Err(e) => {
                    attempts += 1;
                    if attempts >= 5 {
                        return Err(e);
                    }
                    tokio::select! {
                        _ = sleep(Duration::from_millis(backoff)) => {}
                        _ = self.shutdown.notified() => return Err(BotError::Shutdown),
                    }
                    backoff = (backoff * BACKOFF_MULTIPLIER).min(BACKOFF_MAX_MS);
                }
            }
        }
    }

    async fn fetch_snapshot(&self) -> Result<(Vec<BookLevel>, Vec<BookLevel>), BotError> {
        let url = format!("{REST_SNAPSHOT_URL}?token_id={}", self.token_id);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| BotError::Http(e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(BotError::Http(format!("HTTP {status}: {body}")));
        }
        let raw: RestBook = resp
            .json()
            .await
            .map_err(|e| BotError::Json(e.to_string()))?;
        let bids = raw
            .bids
            .iter()
            .map(|level| {
                Ok(BookLevel::new(
                    parse_price(&level.price)?,
                    parse_qty(&level.size)?,
                ))
            })
            .collect::<Result<Vec<_>, BotError>>()?;
        let asks = raw
            .asks
            .iter()
            .map(|level| {
                Ok(BookLevel::new(
                    parse_price(&level.price)?,
                    parse_qty(&level.size)?,
                ))
            })
            .collect::<Result<Vec<_>, BotError>>()?;
        Ok((bids, asks))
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

    fn publish_book(&self, book: &PolymarketBook) {
        if book.is_valid() {
            if let Ok(snapshot) = book.snapshot() {
                let _ = self.book_tx.send(Some(snapshot));
            }
            let _ = self.tick_size_tx.send(book.tick_size());
        }
    }
}

fn parse_wire_levels(levels: &[WireLevel]) -> Result<Vec<BookLevel>, BotError> {
    levels
        .iter()
        .map(|level| {
            Ok(BookLevel::new(
                parse_price(&level.price)?,
                parse_qty(&level.size)?,
            ))
        })
        .collect()
}

fn parse_wire_timestamp(value: Option<&str>) -> Timestamp {
    value
        .and_then(|value| value.parse::<u64>().ok())
        .map(Timestamp)
        .unwrap_or_else(Timestamp::now_ms)
}

fn to_pm_side(side: Side) -> PolymarketSide {
    match side {
        Side::Bid => PolymarketSide::Buy,
        Side::Ask => PolymarketSide::Sell,
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use book_engine::polymarket::PolymarketBook;
    use core_types::{
        book::BookLevel,
        numeric::{Price, Qty},
    };

    fn snap_levels(prices: &[(f64, f64)]) -> Vec<BookLevel> {
        prices
            .iter()
            .map(|&(price, qty)| BookLevel::new(Price::from_f64(price), Qty::from_f64(qty)))
            .collect()
    }

    #[test]
    fn test_feed_stale_detection_via_book() {
        let mut book = PolymarketBook::new(0);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(book.check_stale().is_err());
    }

    #[test]
    fn test_to_pm_side_mapping() {
        assert_eq!(to_pm_side(Side::Bid), PolymarketSide::Buy);
        assert_eq!(to_pm_side(Side::Ask), PolymarketSide::Sell);
    }

    #[test]
    fn test_price_change_array_updates_target_token() {
        let (feed, _) = PolymarketFeed::new("0xabc", "t1");
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        let raw = r#"{"event_type":"price_change","market":"0xabc","price_changes":[{"asset_id":"t1","price":"0.65","size":"120","side":"BUY","best_bid":"0.65","best_ask":"0.66"}],"timestamp":"1"}"#;
        feed.handle_message(raw, &mut book).unwrap();
        assert_eq!(book.snapshot().unwrap().bids[0].qty, Qty::from_f64(120.0));
    }
}
