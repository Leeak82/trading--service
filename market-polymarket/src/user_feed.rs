use crate::wire::{FillEventWire, OrderEvent};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE},
    Engine as _,
};
use core_types::{
    error::BotError,
    feed::{FeedHealth, FeedStatus},
    numeric::Timestamp,
    order::{FillEvent, MarketId, TokenId},
};
use futures::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch, Mutex, Notify},
    time::{interval, sleep, MissedTickBehavior},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
const REST_BASE: &str = "https://clob.polymarket.com";
const BACKOFF_BASE_MS: u64 = 500;
const BACKOFF_MAX_MS: u64 = 30_000;
const BACKOFF_MULTIPLIER: u64 = 2;
const FILL_CHANNEL_CAPACITY: usize = 256;
const RECONCILE_LOOKBACK_SECS: u64 = 300;
const HEARTBEAT_INTERVAL_SECS: u64 = 10;
const HEARTBEAT_TIMEOUT_MS: u64 = 30_000;
const MAX_SEEN_TRADE_IDS: usize = 4_096;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountState {
    Uninitialized,
    Uncertain,
    Ready,
}

impl std::fmt::Display for AccountState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AccountState::Uninitialized => write!(f, "UNINITIALIZED"),
            AccountState::Uncertain => write!(f, "UNCERTAIN"),
            AccountState::Ready => write!(f, "READY"),
        }
    }
}

#[derive(Clone)]
pub struct PolymarketCredentials {
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    pub signer_address: String,
}

pub struct PolymarketUserFeed {
    creds: PolymarketCredentials,
    market_id: String,
    http: reqwest::Client,
    fill_tx: mpsc::Sender<FillEvent>,
    health_tx: watch::Sender<FeedHealth>,
    account_state_tx: watch::Sender<AccountState>,
    seen_trade_ids: Mutex<(HashSet<String>, VecDeque<String>)>,
    shutdown: Arc<Notify>,
}

impl PolymarketUserFeed {
    pub fn new(
        creds: PolymarketCredentials,
        market_id: impl Into<String>,
    ) -> (
        Self,
        mpsc::Receiver<FillEvent>,
        watch::Receiver<FeedHealth>,
        watch::Receiver<AccountState>,
        Arc<Notify>,
    ) {
        let (fill_tx, fill_rx) = mpsc::channel(FILL_CHANNEL_CAPACITY);
        let (health_tx, health_rx) = watch::channel(FeedHealth::new());
        let (account_state_tx, account_state_rx) = watch::channel(AccountState::Uninitialized);
        let shutdown = Arc::new(Notify::new());
        let feed = Self {
            creds,
            market_id: market_id.into(),
            http: reqwest::Client::new(),
            fill_tx,
            health_tx,
            account_state_tx,
            seen_trade_ids: Mutex::new((HashSet::new(), VecDeque::new())),
            shutdown: Arc::clone(&shutdown),
        };
        (feed, fill_rx, health_rx, account_state_rx, shutdown)
    }

    pub async fn run(self) {
        let mut backoff_ms = BACKOFF_BASE_MS;
        let mut first = true;
        loop {
            self.set_status(FeedStatus::Connecting);
            if !first {
                self.set_account_state(AccountState::Uncertain);
                warn!("[polymarket-user] reconnecting — account UNCERTAIN");
            }
            first = false;
            match self.run_once().await {
                Ok(()) | Err(BotError::Shutdown) => {
                    self.set_status(FeedStatus::Stopped);
                    return;
                }
                Err(e) => {
                    self.set_account_state(AccountState::Uncertain);
                    warn!("[polymarket-user] error: {e}");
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

        let auth_msg = self.build_ws_subscribe()?;
        ws_sink
            .send(Message::Text(auth_msg))
            .await
            .map_err(|e| BotError::WebSocket(e.to_string()))?;

        self.set_account_state(AccountState::Uncertain);
        self.reconcile_after_connect().await?;
        self.set_account_state(AccountState::Ready);
        self.set_status(FeedStatus::Live);
        info!("[polymarket-user] reconciliation complete — account READY");

        let mut heartbeat = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        heartbeat.tick().await;
        let mut last_message = Timestamp::now_ms();

        loop {
            tokio::select! {
                _ = self.shutdown.notified() => return Ok(()),
                _ = heartbeat.tick() => {
                    if last_message.elapsed_ms() > HEARTBEAT_TIMEOUT_MS {
                        self.set_account_state(AccountState::Uncertain);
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
                        None => {
                            self.set_account_state(AccountState::Uncertain);
                            return Err(BotError::FeedDisconnected);
                        }
                        Some(Err(e)) => {
                            self.set_account_state(AccountState::Uncertain);
                            return Err(BotError::WebSocket(e.to_string()));
                        }
                        Some(Ok(Message::Text(text))) => {
                            last_message = Timestamp::now_ms();
                            self.record_message();
                            if text.trim() == "PONG" {
                                continue;
                            }
                            if let Err(e) = self.handle_message(&text).await {
                                match e {
                                    BotError::MalformedMessage { ref reason } => {
                                        warn!("[polymarket-user] malformed: {reason}");
                                        self.record_error();
                                    }
                                    other => {
                                        self.set_account_state(AccountState::Uncertain);
                                        return Err(other);
                                    }
                                }
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            last_message = Timestamp::now_ms();
                            ws_sink
                                .send(Message::Pong(data))
                                .await
                                .map_err(|e| BotError::WebSocket(e.to_string()))?;
                        }
                        Some(Ok(Message::Close(_))) => {
                            self.set_account_state(AccountState::Uncertain);
                            return Err(BotError::FeedDisconnected);
                        }
                        Some(Ok(_)) => {}
                    }
                }
            }
        }
    }

    async fn reconcile_after_connect(&self) -> Result<(), BotError> {
        info!("[polymarket-user] reconciling account state");

        let orders_resp = self
            .authenticated_get("/data/orders", &[("market", self.market_id.clone())])
            .await?;
        let orders_value: serde_json::Value = orders_resp
            .json()
            .await
            .map_err(|e| BotError::Json(e.to_string()))?;
        let open_order_count = collection_len(&orders_value);
        info!("[polymarket-user] reconcile: {open_order_count} open orders");

        let now_secs = Timestamp::now_ms().as_ms() / 1_000;
        let since = now_secs.saturating_sub(RECONCILE_LOOKBACK_SECS);
        let trades_resp = self
            .authenticated_get(
                "/data/trades",
                &[
                    ("market", self.market_id.clone()),
                    ("after", since.to_string()),
                ],
            )
            .await?;
        let trades_value: serde_json::Value = trades_resp
            .json()
            .await
            .map_err(|e| BotError::Json(e.to_string()))?;
        let raw_fills = parse_trade_collection(trades_value)?;
        info!(
            "[polymarket-user] reconcile: {} recent trades",
            raw_fills.len()
        );
        for wire in raw_fills {
            self.emit_fill(wire).await?;
        }
        Ok(())
    }
    async fn authenticated_get(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<reqwest::Response, BotError> {
        let timestamp = Timestamp::now_ms().as_ms() / 1_000;
        let signature = self.l2_signature(timestamp, "GET", path)?;

        let mut request = self
            .http
            .get(format!("{REST_BASE}{path}"))
            .header("POLY_ADDRESS", &self.creds.signer_address)
            .header("POLY_SIGNATURE", signature)
            .header("POLY_TIMESTAMP", timestamp.to_string())
            .header("POLY_API_KEY", &self.creds.api_key)
            .header("POLY_PASSPHRASE", &self.creds.api_passphrase);
        if !query.is_empty() {
            request = request.query(query);
        }
        let response = request
            .send()
            .await
            .map_err(|e| BotError::Http(e.to_string()))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(BotError::Http(format!("{path} HTTP {status}: {body}")));
        }
        Ok(response)
    }

    fn l2_signature(&self, timestamp: u64, method: &str, path: &str) -> Result<String, BotError> {
        let key = URL_SAFE
            .decode(self.creds.api_secret.as_bytes())
            .or_else(|_| STANDARD.decode(self.creds.api_secret.as_bytes()))
            .map_err(|e| BotError::AuthFailed(format!("invalid API secret encoding: {e}")))?;
        let mut mac = HmacSha256::new_from_slice(&key)
            .map_err(|e| BotError::AuthFailed(format!("invalid HMAC key: {e}")))?;
        let message = format!("{timestamp}{}{path}", method.to_ascii_uppercase());
        mac.update(message.as_bytes());
        Ok(URL_SAFE.encode(mac.finalize().into_bytes()))
    }

    async fn handle_message(&self, text: &str) -> Result<(), BotError> {
        if text.trim_start().starts_with('[') {
            let values: Vec<serde_json::Value> =
                serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            for value in values {
                self.dispatch_value(value).await?;
            }
        } else {
            let value: serde_json::Value =
                serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            self.dispatch_value(value).await?;
        }
        Ok(())
    }

    async fn dispatch_value(&self, val: serde_json::Value) -> Result<(), BotError> {
        let event_type = val
            .get("event_type")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        match event_type {
            "order" => {
                let event: OrderEvent =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if event.market == self.market_id {
                    info!(
                        "[polymarket-user] order {} status={}",
                        event.id, event.status
                    );
                }
            }
            "trade" => {
                let event: FillEventWire =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if event.market == self.market_id {
                    self.emit_fill(event).await?;
                }
            }
            other => debug!("[polymarket-user] unknown event_type: {other}"),
        }
        Ok(())
    }

    async fn emit_fill(&self, event: FillEventWire) -> Result<(), BotError> {
        let mut seen = self.seen_trade_ids.lock().await;
        if seen.0.contains(&event.id) {
            return Ok(());
        }
        let fill = self.parse_fill(&event)?;
        seen.0.insert(event.id.clone());
        seen.1.push_back(event.id.clone());
        while seen.1.len() > MAX_SEEN_TRADE_IDS {
            if let Some(expired) = seen.1.pop_front() {
                seen.0.remove(&expired);
            }
        }
        drop(seen);
        self.fill_tx
            .send(fill)
            .await
            .map_err(|_| BotError::Internal("fill channel closed".to_string()))
    }
    fn parse_fill(&self, event: &FillEventWire) -> Result<FillEvent, BotError> {
        let side = crate::wire::parse_side(&event.side)?;
        let price = crate::wire::parse_price(&event.price)?;
        let qty = crate::wire::parse_qty(&event.size)?;
        let fee_rate_bps = event
            .fee_rate_bps
            .as_deref()
            .map(crate::wire::parse_qty)
            .transpose()?;
        let trader_side = event
            .trader_side
            .as_deref()
            .map(|side| side.to_ascii_uppercase());
        let order_id = self.resolve_order_id(event, trader_side.as_deref())?;

        Ok(FillEvent {
            fill_id: event.id.clone(),
            order_id,
            market_id: MarketId::new(&event.market),
            token_id: TokenId::new(&event.asset_id),
            side,
            price,
            qty,
            fee_rate_bps,
            timestamp: event_timestamp(event),
            trader_side: trader_side.clone(),
            is_taker: trader_side.as_deref() == Some("TAKER"),
        })
    }

    fn resolve_order_id(
        &self,
        event: &FillEventWire,
        trader_side: Option<&str>,
    ) -> Result<String, BotError> {
        if trader_side == Some("TAKER") {
            return Ok(event.taker_order_id.clone());
        }

        let own_maker_order = event.maker_orders.iter().find(|maker| {
            maker.owner == self.creds.api_key
                || maker
                    .maker_address
                    .eq_ignore_ascii_case(&self.creds.signer_address)
        });
        if let Some(maker) = own_maker_order {
            return Ok(maker.order_id.clone());
        }

        if trader_side.is_none() {
            return Ok(event.taker_order_id.clone());
        }

        Err(BotError::MalformedMessage {
            reason: format!(
                "trade {} reports MAKER side but contains no maker order belonging to this account",
                event.id
            ),
        })
    }

    fn build_ws_subscribe(&self) -> Result<String, BotError> {
        let payload = serde_json::json!({
            "auth": {
                "apiKey": self.creds.api_key,
                "secret": self.creds.api_secret,
                "passphrase": self.creds.api_passphrase
            },
            "markets": [self.market_id],
            "type": "user"
        });
        serde_json::to_string(&payload).map_err(|e| BotError::Json(e.to_string()))
    }

    fn set_status(&self, status: FeedStatus) {
        self.health_tx.send_modify(|health| health.status = status);
    }

    fn set_account_state(&self, state: AccountState) {
        let _ = self.account_state_tx.send(state);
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
}

fn collection_len(value: &serde_json::Value) -> usize {
    value
        .as_array()
        .map(Vec::len)
        .or_else(|| {
            value
                .get("items")
                .and_then(serde_json::Value::as_array)
                .map(Vec::len)
        })
        .unwrap_or(0)
}

fn parse_trade_collection(value: serde_json::Value) -> Result<Vec<FillEventWire>, BotError> {
    let values = if let Some(items) = value.as_array() {
        items.clone()
    } else if let Some(items) = value.get("items").and_then(serde_json::Value::as_array) {
        items.clone()
    } else {
        return Err(BotError::MalformedMessage {
            reason: "trade reconciliation response was neither an array nor an items collection"
                .to_string(),
        });
    };
    values
        .into_iter()
        .map(|value| {
            serde_json::from_value(value).map_err(|e| BotError::MalformedMessage {
                reason: e.to_string(),
            })
        })
        .collect()
}

fn event_timestamp(event: &FillEventWire) -> Timestamp {
    for value in [
        event.timestamp.as_deref(),
        event.match_time.as_deref(),
        event.last_update.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(raw) = value.parse::<u64>() {
            return if raw < 10_000_000_000 {
                Timestamp(raw.saturating_mul(1_000))
            } else {
                Timestamp(raw)
            };
        }
    }
    Timestamp::now_ms()
}
#[cfg(test)]
use core_types::order::OrderState;

#[cfg(test)]
fn parse_order_state(status: &str) -> OrderState {
    match status.to_uppercase().as_str() {
        "LIVE" | "OPEN" => OrderState::Open,
        "MATCHED" => OrderState::Filled,
        "CANCELLED" | "CANCELED" => OrderState::Cancelled,
        "EXPIRED" => OrderState::Expired,
        _ => OrderState::Pending,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::order::Side;

    fn make_feed() -> PolymarketUserFeed {
        let secret = STANDARD.encode(b"test-secret");
        let (feed, _, _, _, _) = PolymarketUserFeed::new(
            PolymarketCredentials {
                api_key: "test_key_abcdef".to_string(),
                api_secret: secret,
                api_passphrase: "test_pass".to_string(),
                signer_address: "0x1234".to_string(),
            },
            "0xabc",
        );
        feed
    }

    #[test]
    fn test_ws_subscribe_current_user_shape() {
        let feed = make_feed();
        let json_str = feed.build_ws_subscribe().unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed["type"], "user");
        assert_eq!(parsed["markets"][0], "0xabc");
        assert_eq!(parsed["auth"]["apiKey"], "test_key_abcdef");
        assert_eq!(parsed["auth"]["passphrase"], "test_pass");
        assert!(parsed.get("channel").is_none());
    }

    #[test]
    fn test_account_state_display() {
        assert_eq!(AccountState::Uninitialized.to_string(), "UNINITIALIZED");
        assert_eq!(AccountState::Uncertain.to_string(), "UNCERTAIN");
        assert_eq!(AccountState::Ready.to_string(), "READY");
    }

    #[test]
    fn test_parse_order_state() {
        assert_eq!(parse_order_state("LIVE"), OrderState::Open);
        assert_eq!(parse_order_state("MATCHED"), OrderState::Filled);
        assert_eq!(parse_order_state("CANCELLED"), OrderState::Cancelled);
        assert_eq!(parse_order_state("EXPIRED"), OrderState::Expired);
        assert_eq!(parse_order_state("unknown"), OrderState::Pending);
    }

    #[test]
    fn test_trade_wire_to_domain_keeps_authoritative_ids() {
        let feed = make_feed();
        let wire = FillEventWire {
            id: "trade-1".to_string(),
            taker_order_id: "order-1".to_string(),
            market: "0xabc".to_string(),
            asset_id: "token123".to_string(),
            side: "BUY".to_string(),
            price: "0.65".to_string(),
            size: "100".to_string(),
            fee_rate_bps: Some("2".to_string()),
            status: "MATCHED".to_string(),
            trader_side: Some("TAKER".to_string()),
            timestamp: Some("1782753357257".to_string()),
            match_time: None,
            last_update: None,
            maker_orders: vec![],
        };
        let fill = feed.parse_fill(&wire).unwrap();
        assert_eq!(fill.fill_id, "trade-1");
        assert_eq!(fill.order_id, "order-1");
        assert_eq!(fill.side, Side::Bid);
        assert!(fill.is_taker);
    }
    #[test]
    fn test_maker_trade_resolves_own_order() {
        let feed = make_feed();
        let wire = FillEventWire {
            id: "trade-2".to_string(),
            taker_order_id: "other-order".to_string(),
            market: "0xabc".to_string(),
            asset_id: "token123".to_string(),
            side: "SELL".to_string(),
            price: "0.35".to_string(),
            size: "20".to_string(),
            fee_rate_bps: Some("0".to_string()),
            status: "MATCHED".to_string(),
            trader_side: Some("MAKER".to_string()),
            timestamp: None,
            match_time: Some("1782753357".to_string()),
            last_update: None,
            maker_orders: vec![crate::wire::MakerOrderWire {
                order_id: "our-maker-order".to_string(),
                owner: "test_key_abcdef".to_string(),
                maker_address: "0x1234".to_string(),
                asset_id: "token123".to_string(),
                matched_amount: "20".to_string(),
                price: "0.35".to_string(),
                fee_rate_bps: Some("0".to_string()),
                side: "SELL".to_string(),
            }],
        };
        let fill = feed.parse_fill(&wire).unwrap();
        assert_eq!(fill.order_id, "our-maker-order");
        assert!(!fill.is_taker);
        assert_eq!(fill.timestamp.as_ms(), 1_782_753_357_000);
    }

    #[test]
    fn test_l2_signature_is_deterministic() {
        let feed = make_feed();
        let first = feed
            .l2_signature(1_700_000_000, "GET", "/data/orders")
            .unwrap();
        let second = feed
            .l2_signature(1_700_000_000, "GET", "/data/orders")
            .unwrap();
        assert_eq!(first, second);
        assert!(!first.is_empty());
    }

    #[test]
    fn test_trade_collection_supports_items_wrapper() {
        let value = serde_json::json!({
            "items": [{
                "id": "trade-1",
                "taker_order_id": "order-1",
                "market": "0xabc",
                "asset_id": "token123",
                "side": "BUY",
                "price": "0.65",
                "size": "1",
                "status": "MATCHED",
                "trader_side": "TAKER",
                "maker_orders": []
            }]
        });
        let trades = parse_trade_collection(value).unwrap();
        assert_eq!(trades.len(), 1);
    }
}
