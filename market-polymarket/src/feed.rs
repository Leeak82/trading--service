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
    EventTiming, TimedBookSnapshot, TimedTopOfBook, TopOfBookSource,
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
use tracing::{debug, warn};

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const REST_SNAPSHOT_URL: &str = "https://clob.polymarket.com/book";
const STALE_THRESHOLD_MS: u64 = 15_000;
const HEARTBEAT_TIMEOUT_MS: u64 = 30_000;
const HEARTBEAT_INTERVAL_SECS: u64 = 10;
const BACKOFF_BASE_MS: u64 = 500;
const BACKOFF_MAX_MS: u64 = 30_000;
const BACKOFF_MULTIPLIER: u64 = 2;
// Live capture on 2026-09-28 measured full-book p90 at ~460 ms and a
// maximum observed interval of 1,345 ms. During this grace period the feed is
// explicitly Resyncing and published depth is cleared. If no authoritative
// websocket book arrives, reconnect instead of mixing REST into the live stream.
const AUTHORITATIVE_BOOK_GRACE_MS: u64 = 1_500;

#[derive(Clone)]
pub struct PolymarketFeedHandle {
    pub book_rx: watch::Receiver<Option<BookSnapshot>>,
    pub timed_book_rx: watch::Receiver<Option<TimedBookSnapshot>>,
    pub top_of_book_rx: watch::Receiver<Option<TimedTopOfBook>>,
    pub tick_size_rx: watch::Receiver<Option<Price>>,
    pub health_rx: watch::Receiver<FeedHealth>,
    pub shutdown: Arc<Notify>,
}

#[derive(serde::Deserialize, Debug)]
struct RestBook {
    bids: Vec<RestLevel>,
    asks: Vec<RestLevel>,
    timestamp: String,
    tick_size: String,
    hash: String,
}

#[derive(serde::Deserialize, Debug)]
struct RestLevel {
    price: String,
    size: String,
}

#[derive(Debug, Clone)]
struct SnapshotMeta {
    venue_timestamp_ms: u64,
    venue_update_id: String,
}

#[derive(Debug, Clone)]
struct QuoteCandidate {
    best_bid: Price,
    best_ask: Price,
    venue_update_id: Option<String>,
    source: TopOfBookSource,
}

pub struct PolymarketFeed {
    market_id: String,
    token_id: String,
    http: reqwest::Client,
    book_tx: watch::Sender<Option<BookSnapshot>>,
    timed_book_tx: watch::Sender<Option<TimedBookSnapshot>>,
    top_of_book_tx: watch::Sender<Option<TimedTopOfBook>>,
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
        let (timed_book_tx, timed_book_rx) = watch::channel(None);
        let (top_of_book_tx, top_of_book_rx) = watch::channel(None);
        let (tick_size_tx, tick_size_rx) = watch::channel(None);
        let (health_tx, health_rx) = watch::channel(FeedHealth::new());
        let shutdown = Arc::new(Notify::new());
        let handle = PolymarketFeedHandle {
            book_rx,
            timed_book_rx,
            top_of_book_rx,
            tick_size_rx,
            health_rx,
            shutdown: Arc::clone(&shutdown),
        };
        let feed = Self {
            market_id: market_id.into(),
            token_id: token_id.into(),
            http: reqwest::Client::new(),
            book_tx,
            timed_book_tx,
            top_of_book_tx,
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
                    self.clear_published_market_state();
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
        let mut top_update_id = 0_u64;
        self.set_status(FeedStatus::Resyncing);

        let mut prebook_max_timestamp_ms: Option<u64> = None;
        let initial_ws_book = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match ws_source.next().await {
                    None => return Err(BotError::FeedDisconnected),
                    Some(Err(error)) => {
                        return Err(BotError::WebSocket(error.to_string()));
                    }
                    Some(Ok(Message::Text(text))) => {
                        self.record_message();
                        if text.trim() == "PONG" {
                            continue;
                        }
                        let values = parse_message_values(&text)?;
                        for value in values {
                            let event_timestamp_ms = extract_value_timestamp_ms(&value);
                            let event_type =
                                value.get("event_type").and_then(|field| field.as_str());
                            if event_type != Some("book") {
                                if let Some(timestamp_ms) = event_timestamp_ms {
                                    prebook_max_timestamp_ms = Some(
                                        prebook_max_timestamp_ms
                                            .unwrap_or(timestamp_ms)
                                            .max(timestamp_ms),
                                    );
                                }
                                continue;
                            }

                            let event: BookEvent = serde_json::from_value(value.clone()).map_err(
                                |error| BotError::MalformedMessage {
                                    reason: error.to_string(),
                                },
                            )?;
                            if !self.matches_subscription(&event.market, &event.asset_id) {
                                continue;
                            }
                            let timestamp_ms =
                                event_timestamp_ms.ok_or_else(|| BotError::MalformedMessage {
                                    reason: "initial websocket book missing timestamp".to_string(),
                                })?;
                            if prebook_max_timestamp_ms
                                .is_some_and(|max_timestamp_ms| timestamp_ms < max_timestamp_ms)
                            {
                                return Err(BotError::MalformedMessage {
                                    reason: "initial websocket book older than preceding websocket event"
                                        .to_string(),
                                });
                            }
                            let venue_update_id =
                                event.hash.clone().ok_or_else(|| BotError::MalformedMessage {
                                    reason: "initial websocket book missing hash".to_string(),
                                })?;
                            self.dispatch_value(value, &mut book)?;
                            if book.tick_size().is_none() {
                                return Err(BotError::MalformedMessage {
                                    reason: "initial websocket book missing tick_size".to_string(),
                                });
                            }
                            return Ok(SnapshotMeta {
                                venue_timestamp_ms: timestamp_ms,
                                venue_update_id,
                            });
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        ws_sink
                            .send(Message::Pong(data))
                            .await
                            .map_err(|error| BotError::WebSocket(error.to_string()))?;
                    }
                    Some(Ok(Message::Close(_))) => return Err(BotError::FeedDisconnected),
                    Some(Ok(_)) => {}
                }
            }
        })
        .await;

        let (snapshot_meta, initial_source, _initial_requires_resync) = match initial_ws_book {
            Ok(Ok(metadata)) => (metadata, TopOfBookSource::BookEvent, false),
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                warn!("[polymarket-pub] initial websocket book timed out; falling back to REST");
                self.record_resync();
                book.reset();
                let metadata = self.load_snapshot(&mut book).await?;
                if prebook_max_timestamp_ms
                    .is_some_and(|max_timestamp_ms| metadata.venue_timestamp_ms < max_timestamp_ms)
                {
                    return Err(BotError::MalformedMessage {
                        reason: "REST fallback snapshot older than consumed websocket event"
                            .to_string(),
                    });
                }
                (metadata, TopOfBookSource::RestSnapshot, true)
            }
        };

        let mut snapshot_watermark_ms = if initial_source == TopOfBookSource::RestSnapshot {
            snapshot_meta.venue_timestamp_ms
        } else {
            0
        };
        let mut last_ws_timestamp_ms = if initial_source == TopOfBookSource::BookEvent {
            Some(snapshot_meta.venue_timestamp_ms)
        } else {
            None
        };
        // A fresh snapshot is necessary but not sufficient to declare the feed
        // live. Quarantine it until a subsequent target price_change applies
        // cleanly and its reported BBO validates against reconstructed depth.
        let mut post_snapshot_validation_pending = true;
        self.set_status(FeedStatus::Resyncing);
        self.clear_published_market_state();
        debug!(
            source = ?initial_source,
            venue_timestamp_ms = snapshot_meta.venue_timestamp_ms,
            venue_update_id = %snapshot_meta.venue_update_id,
            "[polymarket-pub] snapshot quarantined; awaiting validating price_change"
        );

        let mut heartbeat = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        heartbeat.tick().await;
        let mut depth_recovery_tick = interval(Duration::from_millis(25));
        depth_recovery_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        depth_recovery_tick.tick().await;
        let mut depth_recovery_deadline: Option<Instant> = None;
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
                _ = depth_recovery_tick.tick(), if depth_recovery_deadline.is_some() => {
                    let Some(deadline) = depth_recovery_deadline else {
                        continue;
                    };
                    if Instant::now() < deadline {
                        continue;
                    }
                    warn!(
                        grace_ms = AUTHORITATIVE_BOOK_GRACE_MS,
                        "[polymarket-pub] authoritative book recovery grace expired; reconnecting websocket"
                    );
                    return Err(BotError::BookInvalid);
                }
                msg = ws_source.next() => {
                    match msg {
                        None => return Err(BotError::FeedDisconnected),
                        Some(Err(e)) => return Err(BotError::WebSocket(e.to_string())),
                        Some(Ok(Message::Text(text))) => {
                            let received_at_ms = Timestamp::now_ms().as_ms();
                            let processing_started = Instant::now();
                            last_message = Timestamp(received_at_ms);
                            self.record_message();
                            if text.trim() == "PONG" {
                                continue;
                            }
                            let values = match parse_message_values(&text) {
                                Ok(values) => values,
                                Err(BotError::MalformedMessage { ref reason }) => {
                                    warn!("[polymarket-pub] malformed: {reason}");
                                    self.record_error();
                                    continue;
                                }
                                Err(e) => return Err(e),
                            };
                            let update_id_before_batch = book.event_count();
                            let mut venue_event_timestamp_ms = None;
                            for value in values {
                                let event_timestamp_ms = extract_value_timestamp_ms(&value);
                                let diagnostic_event_type = value
                                    .get("event_type")
                                    .and_then(|v| v.as_str())
                                    .map(str::to_owned);
                                let diagnostic_event = if matches!(
                                    diagnostic_event_type.as_deref(),
                                    Some("price_change" | "best_bid_ask")
                                ) {
                                    Some(value.to_string())
                                } else {
                                    None
                                };
                                let quote_candidate = match extract_quote_candidate(
                                    &value,
                                    &self.market_id,
                                    &self.token_id,
                                ) {
                                    Ok(candidate) => candidate,
                                    Err(BotError::MalformedMessage { ref reason }) => {
                                        warn!("[polymarket-pub] malformed quote: {reason}");
                                        self.record_error();
                                        continue;
                                    }
                                    Err(e) => return Err(e),
                                };
                                if event_not_newer_than_snapshot(
                                    event_timestamp_ms,
                                    snapshot_watermark_ms,
                                ) {
                                    debug!(
                                        ?event_timestamp_ms,
                                        snapshot_watermark_ms,
                                        "[polymarket-pub] discarded websocket event not newer than REST snapshot"
                                    );
                                    continue;
                                }
                                if venue_timestamp_regressed(
                                    event_timestamp_ms,
                                    last_ws_timestamp_ms,
                                ) {
                                    debug!(
                                        ?event_timestamp_ms,
                                        ?last_ws_timestamp_ms,
                                        "[polymarket-pub] venue timestamp regressed; preserving websocket arrival order"
                                    );
                                }
                                match self.dispatch_value(value, &mut book) {
                                    Ok(()) => {
                                        if let Some(timestamp_ms) = event_timestamp_ms {
                                            last_ws_timestamp_ms = Some(
                                                last_ws_timestamp_ms
                                                    .unwrap_or(timestamp_ms)
                                                    .max(timestamp_ms),
                                            );
                                            venue_event_timestamp_ms = Some(
                                                venue_event_timestamp_ms
                                                    .unwrap_or(timestamp_ms)
                                                    .max(timestamp_ms),
                                            );
                                        }
                                        if diagnostic_event_type.as_deref() == Some("book") {
                                            let recovered_transient_gap =
                                                depth_recovery_deadline.take().is_some();
                                            if snapshot_watermark_ms != 0 {
                                                snapshot_watermark_ms = 0;
                                            }
                                            if recovered_transient_gap {
                                                post_snapshot_validation_pending = true;
                                                self.set_status(FeedStatus::Resyncing);
                                                debug!(
                                                    event_timestamp_ms = ?event_timestamp_ms,
                                                    "[polymarket-pub] authoritative book restored depth; awaiting validating price_change"
                                                );
                                            }
                                        }
                                        if post_snapshot_validation_pending
                                            && diagnostic_event_type.as_deref()
                                                == Some("price_change")
                                            && quote_candidate.is_some()
                                        {
                                            post_snapshot_validation_pending = false;
                                            self.set_status(FeedStatus::Live);
                                            debug!(
                                                event_timestamp_ms = ?event_timestamp_ms,
                                                "[polymarket-pub] post-snapshot price_change validated reconstructed depth"
                                            );
                                        }
                                        let requires_resync = post_snapshot_validation_pending
                                            || depth_recovery_deadline.is_some();
                                        if let Some(candidate) = quote_candidate {
                                            top_update_id = top_update_id.saturating_add(1);
                                            let processed_at_ms = Timestamp::now_ms().as_ms();
                                            self.publish_top_candidate(
                                                candidate,
                                                EventTiming {
                                                    venue_event_timestamp_ms: event_timestamp_ms,
                                                    received_at_ms,
                                                    processed_at_ms,
                                                    internal_processing_us: processing_started
                                                        .elapsed()
                                                        .as_micros()
                                                        as u64,
                                                    update_id: top_update_id,
                                                },
                                                requires_resync,
                                            );
                                        }
                                    }
                                    Err(BotError::BookInvalid) => {
                                        post_snapshot_validation_pending = true;
                                        if let Some(timestamp_ms) = event_timestamp_ms {
                                            last_ws_timestamp_ms = Some(
                                                last_ws_timestamp_ms
                                                    .unwrap_or(timestamp_ms)
                                                    .max(timestamp_ms),
                                            );
                                            venue_event_timestamp_ms = Some(
                                                venue_event_timestamp_ms
                                                    .unwrap_or(timestamp_ms)
                                                    .max(timestamp_ms),
                                            );
                                        }
                                        if let Some(candidate) = quote_candidate {
                                            top_update_id = top_update_id.saturating_add(1);
                                            let processed_at_ms = Timestamp::now_ms().as_ms();
                                            self.publish_top_candidate(
                                                candidate,
                                                EventTiming {
                                                    venue_event_timestamp_ms: event_timestamp_ms,
                                                    received_at_ms,
                                                    processed_at_ms,
                                                    internal_processing_us: processing_started
                                                        .elapsed()
                                                        .as_micros()
                                                        as u64,
                                                    update_id: top_update_id,
                                                },
                                                true,
                                            );
                                        }
                                        if depth_recovery_deadline.is_none() {
                                            self.record_resync();
                                            self.set_status(FeedStatus::Resyncing);
                                            self.clear_published_market_state();
                                            depth_recovery_deadline = Some(
                                                Instant::now()
                                                    + Duration::from_millis(
                                                        AUTHORITATIVE_BOOK_GRACE_MS,
                                                    ),
                                            );
                                            if let Some(event) = diagnostic_event.as_deref() {
                                                warn!(
                                                    event_timestamp_ms = ?event_timestamp_ms,
                                                    snapshot_watermark_ms,
                                                    event = %event,
                                                    event_type = ?diagnostic_event_type,
                                                    grace_ms = AUTHORITATIVE_BOOK_GRACE_MS,
                                                    "[polymarket-pub] reconstructed depth diverged; awaiting authoritative book"
                                                );
                                            }
                                        } else if let Some(event) = diagnostic_event.as_deref() {
                                            debug!(
                                                event_timestamp_ms = ?event_timestamp_ms,
                                                event = %event,
                                                "[polymarket-pub] depth still awaiting authoritative book"
                                            );
                                        }
                                    }
                                    Err(BotError::MalformedMessage { ref reason }) => {
                                        warn!("[polymarket-pub] malformed: {reason}");
                                        self.record_error();
                                    }
                                    Err(e) => return Err(e),
                                }
                            }
                            if !post_snapshot_validation_pending
                                && depth_recovery_deadline.is_none()
                                && book.event_count() != update_id_before_batch
                            {
                                let processed_at_ms = Timestamp::now_ms().as_ms();
                                self.publish_book(
                                    &book,
                                    Some(EventTiming {
                                        venue_event_timestamp_ms,
                                        received_at_ms,
                                        processed_at_ms,
                                        internal_processing_us: processing_started.elapsed().as_micros() as u64,
                                        update_id: book.event_count(),
                                    }),
                                );
                            }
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

    #[cfg(test)]
    fn handle_message(&self, text: &str, book: &mut PolymarketBook) -> Result<(), BotError> {
        for value in parse_message_values(text)? {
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
                if let Some(tick_size) = ev.tick_size.as_deref() {
                    book.apply_tick_size(&PolymarketTickSize {
                        new_tick_size: parse_price(tick_size)?,
                    })?;
                }
            }
            "price_change" => {
                let ev: PriceChangeEvent =
                    serde_json::from_value(val).map_err(|e| BotError::MalformedMessage {
                        reason: e.to_string(),
                    })?;
                if ev.market != self.market_id {
                    return Ok(());
                }
                let mut final_bbo = None;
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
                    final_bbo = if change.best_bid.is_some() || change.best_ask.is_some() {
                        Some(PolymarketBestBidAsk {
                            best_bid: change.best_bid.as_deref().map(parse_price).transpose()?,
                            best_ask: change.best_ask.as_deref().map(parse_price).transpose()?,
                        })
                    } else {
                        None
                    };
                }
                if let Some(final_bbo) = final_bbo {
                    book.reconcile_reported_bbo(&final_bbo)?;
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
                let best_bid = ev.best_bid.as_deref().map(parse_price).transpose()?;
                let best_ask = ev.best_ask.as_deref().map(parse_price).transpose()?;
                debug!(
                    ?best_bid,
                    ?best_ask,
                    "[polymarket-pub] standalone BBO is authoritative quote; depth remains snapshot/delta derived"
                );
            }
            "new_market" | "market_resolved" => {
                debug!("[polymarket-pub] lifecycle event: {event_type}");
            }
            other => debug!("[polymarket-pub] unknown event_type: {other}"),
        }
        Ok(())
    }
    async fn load_snapshot(&self, book: &mut PolymarketBook) -> Result<SnapshotMeta, BotError> {
        let mut backoff = BACKOFF_BASE_MS;
        let mut attempts = 0u32;
        loop {
            match self.fetch_snapshot().await {
                Ok((
                    bids,
                    asks,
                    snapshot_timestamp_ms,
                    tick_size,
                    venue_update_id,
                    _received_at_ms,
                )) => {
                    book.apply_snapshot(&bids, &asks);
                    book.apply_tick_size(&PolymarketTickSize {
                        new_tick_size: tick_size,
                    })?;
                    return Ok(SnapshotMeta {
                        venue_timestamp_ms: snapshot_timestamp_ms,
                        venue_update_id,
                    });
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

    async fn fetch_snapshot(
        &self,
    ) -> Result<(Vec<BookLevel>, Vec<BookLevel>, u64, Price, String, u64), BotError> {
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
        let body = resp
            .bytes()
            .await
            .map_err(|e| BotError::Http(e.to_string()))?;
        let received_at_ms = Timestamp::now_ms().as_ms();
        let raw: RestBook =
            serde_json::from_slice(&body).map_err(|e| BotError::Json(e.to_string()))?;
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
        let snapshot_timestamp_ms =
            raw.timestamp
                .parse::<u64>()
                .map_err(|e| BotError::MalformedMessage {
                    reason: format!("invalid REST book timestamp: {e}"),
                })?;
        let tick_size = parse_price(&raw.tick_size)?;
        Ok((
            bids,
            asks,
            snapshot_timestamp_ms,
            tick_size,
            raw.hash,
            received_at_ms,
        ))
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

    fn clear_published_market_state(&self) {
        let _ = self.book_tx.send(None);
        let _ = self.timed_book_tx.send(None);
        let _ = self.top_of_book_tx.send(None);
    }

    fn publish_book(&self, book: &PolymarketBook, timing: Option<EventTiming>) {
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
            let _ = self.tick_size_tx.send(book.tick_size());
        }
    }

    fn publish_top_candidate(
        &self,
        candidate: QuoteCandidate,
        timing: EventTiming,
        requires_resync: bool,
    ) {
        let quote = TimedTopOfBook {
            best_bid: candidate.best_bid,
            best_ask: candidate.best_ask,
            timing,
            venue_update_id: candidate.venue_update_id,
            source: candidate.source,
            requires_resync,
        };
        if quote.is_valid() {
            let _ = self.top_of_book_tx.send(Some(quote));
        }
    }
}

fn parse_message_values(text: &str) -> Result<Vec<serde_json::Value>, BotError> {
    if text.trim_start().starts_with('[') {
        serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
            reason: e.to_string(),
        })
    } else {
        let value = serde_json::from_str(text).map_err(|e| BotError::MalformedMessage {
            reason: e.to_string(),
        })?;
        Ok(vec![value])
    }
}

fn extract_value_timestamp_ms(value: &serde_json::Value) -> Option<u64> {
    value
        .get("timestamp")
        .and_then(|value| value.as_str())
        .and_then(|raw| raw.parse::<u64>().ok())
}

fn extract_quote_candidate(
    value: &serde_json::Value,
    market_id: &str,
    token_id: &str,
) -> Result<Option<QuoteCandidate>, BotError> {
    let event_type = value
        .get("event_type")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    match event_type {
        "price_change" => {
            let event: PriceChangeEvent =
                serde_json::from_value(value.clone()).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            if event.market != market_id {
                return Ok(None);
            }
            for change in event
                .price_changes
                .into_iter()
                .filter(|change| change.asset_id == token_id)
            {
                let (Some(best_bid), Some(best_ask)) =
                    (change.best_bid.as_deref(), change.best_ask.as_deref())
                else {
                    continue;
                };
                return Ok(Some(QuoteCandidate {
                    best_bid: parse_price(best_bid)?,
                    best_ask: parse_price(best_ask)?,
                    venue_update_id: change.hash,
                    source: TopOfBookSource::PriceChange,
                }));
            }
            Ok(None)
        }
        "best_bid_ask" => {
            let event: BestBidAskEvent =
                serde_json::from_value(value.clone()).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            if event.market != market_id || event.asset_id != token_id {
                return Ok(None);
            }
            let (Some(best_bid), Some(best_ask)) =
                (event.best_bid.as_deref(), event.best_ask.as_deref())
            else {
                return Ok(None);
            };
            Ok(Some(QuoteCandidate {
                best_bid: parse_price(best_bid)?,
                best_ask: parse_price(best_ask)?,
                venue_update_id: None,
                source: TopOfBookSource::BestBidAsk,
            }))
        }
        "book" => {
            let event: BookEvent =
                serde_json::from_value(value.clone()).map_err(|e| BotError::MalformedMessage {
                    reason: e.to_string(),
                })?;
            if event.market != market_id || event.asset_id != token_id {
                return Ok(None);
            }
            let bids = parse_wire_levels(&event.bids)?;
            let asks = parse_wire_levels(&event.asks)?;
            let Some(best_bid) = bids.iter().max_by_key(|level| level.price.raw()) else {
                return Ok(None);
            };
            let Some(best_ask) = asks.iter().min_by_key(|level| level.price.raw()) else {
                return Ok(None);
            };
            Ok(Some(QuoteCandidate {
                best_bid: best_bid.price,
                best_ask: best_ask.price,
                venue_update_id: event.hash,
                source: TopOfBookSource::BookEvent,
            }))
        }
        _ => Ok(None),
    }
}

fn event_not_newer_than_snapshot(
    event_timestamp_ms: Option<u64>,
    snapshot_watermark_ms: u64,
) -> bool {
    event_timestamp_ms.is_some_and(|timestamp_ms| timestamp_ms <= snapshot_watermark_ms)
}

fn venue_timestamp_regressed(
    event_timestamp_ms: Option<u64>,
    last_ws_timestamp_ms: Option<u64>,
) -> bool {
    matches!(
        (event_timestamp_ms, last_ws_timestamp_ms),
        (Some(timestamp_ms), Some(last_ms)) if timestamp_ms < last_ms
    )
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
    fn test_record_resync_advances_health_epoch() {
        let (feed, handle) = PolymarketFeed::new("0xabc", "t1");
        assert_eq!(handle.health_rx.borrow().resync_count, 0);
        feed.record_resync();
        let health = handle.health_rx.borrow().clone();
        assert_eq!(health.resync_count, 1);
        assert_eq!(health.status, FeedStatus::Resyncing);
    }

    #[test]
    fn test_clear_published_market_state_clears_depth_and_quote() {
        let (feed, handle) = PolymarketFeed::new("0xabc", "t1");
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        feed.publish_book(
            &book,
            Some(EventTiming {
                venue_event_timestamp_ms: Some(1),
                received_at_ms: 2,
                processed_at_ms: 3,
                internal_processing_us: 1,
                update_id: book.event_count(),
            }),
        );
        feed.publish_top_candidate(
            QuoteCandidate {
                best_bid: Price::from_f64(0.65),
                best_ask: Price::from_f64(0.66),
                venue_update_id: Some("hash".to_string()),
                source: TopOfBookSource::PriceChange,
            },
            EventTiming {
                venue_event_timestamp_ms: Some(1),
                received_at_ms: 2,
                processed_at_ms: 3,
                internal_processing_us: 1,
                update_id: 1,
            },
            false,
        );
        assert!(handle.book_rx.borrow().is_some());
        assert!(handle.timed_book_rx.borrow().is_some());
        assert!(handle.top_of_book_rx.borrow().is_some());

        feed.clear_published_market_state();

        assert!(handle.book_rx.borrow().is_none());
        assert!(handle.timed_book_rx.borrow().is_none());
        assert!(handle.top_of_book_rx.borrow().is_none());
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
    fn test_array_events_keep_independent_timestamps() {
        let raw = r#"[{"event_type":"best_bid_ask","timestamp":"100"},{"event_type":"best_bid_ask","timestamp":"200"}]"#;
        let values = parse_message_values(raw).unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(extract_value_timestamp_ms(&values[0]), Some(100));
        assert_eq!(extract_value_timestamp_ms(&values[1]), Some(200));
    }

    #[test]
    fn test_rest_book_preserves_tick_size() {
        let raw =
            r#"{"bids":[],"asks":[],"timestamp":"123","tick_size":"0.01","hash":"rest-hash"}"#;
        let book: RestBook = serde_json::from_str(raw).unwrap();
        assert_eq!(book.timestamp, "123");
        assert_eq!(book.tick_size, "0.01");
        assert_eq!(book.hash, "rest-hash");
    }

    #[test]
    fn test_price_change_quote_preserves_venue_hash() {
        let raw = r#"{"event_type":"price_change","market":"0xabc","price_changes":[{"asset_id":"t1","price":"0.45","size":"88","side":"SELL","best_bid":"0.44","best_ask":"0.45","hash":"venue-hash-1"}],"timestamp":"123"}"#;
        let value: serde_json::Value = serde_json::from_str(raw).unwrap();
        let quote = extract_quote_candidate(&value, "0xabc", "t1")
            .unwrap()
            .unwrap();
        assert_eq!(quote.best_bid, Price::from_f64(0.44));
        assert_eq!(quote.best_ask, Price::from_f64(0.45));
        assert_eq!(quote.venue_update_id.as_deref(), Some("venue-hash-1"));
        assert_eq!(quote.source, TopOfBookSource::PriceChange);
    }

    #[test]
    fn test_best_bid_ask_quote_has_no_invented_venue_id() {
        let raw = r#"{"event_type":"best_bid_ask","market":"0xabc","asset_id":"t1","best_bid":"0.44","best_ask":"0.45","timestamp":"123"}"#;
        let value: serde_json::Value = serde_json::from_str(raw).unwrap();
        let quote = extract_quote_candidate(&value, "0xabc", "t1")
            .unwrap()
            .unwrap();
        assert_eq!(quote.venue_update_id, None);
        assert_eq!(quote.source, TopOfBookSource::BestBidAsk);
    }

    #[test]
    fn test_snapshot_watermark_discards_equal_timestamp() {
        assert!(event_not_newer_than_snapshot(Some(100), 100));
        assert!(event_not_newer_than_snapshot(Some(99), 100));
        assert!(!event_not_newer_than_snapshot(Some(101), 100));
        assert!(!event_not_newer_than_snapshot(None, 100));
    }

    #[test]
    fn test_websocket_timestamp_regression_is_detected_for_diagnostics() {
        assert!(!venue_timestamp_regressed(Some(101), Some(100)));
        assert!(!venue_timestamp_regressed(Some(100), Some(100)));
        assert!(venue_timestamp_regressed(Some(99), Some(100)));
        assert!(!venue_timestamp_regressed(None, Some(100)));
        assert!(!venue_timestamp_regressed(Some(100), None));
    }

    #[test]
    fn test_standalone_bbo_mismatch_does_not_mutate_depth() {
        let (feed, _) = PolymarketFeed::new("0xabc", "t1");
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.05, 100.0)]),
            &snap_levels(&[(0.07, 150.0)]),
        );
        let before = book.event_count();
        let raw = r#"{"event_type":"best_bid_ask","market":"0xabc","asset_id":"t1","best_bid":"0.05","best_ask":"0.06","timestamp":"1"}"#;
        feed.handle_message(raw, &mut book).unwrap();
        assert_eq!(book.event_count(), before);
        let snapshot = book.snapshot().unwrap();
        assert_eq!(snapshot.bids[0].price, Price::from_f64(0.05));
        assert_eq!(snapshot.asks[0].price, Price::from_f64(0.07));
    }

    #[test]
    fn test_standalone_bbo_match_preserves_reconstructed_depth() {
        let (feed, _) = PolymarketFeed::new("0xabc", "t1");
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0)]),
            &snap_levels(&[(0.66, 150.0)]),
        );
        let raw = r#"{"event_type":"best_bid_ask","market":"0xabc","asset_id":"t1","best_bid":"0.65","best_ask":"0.66","timestamp":"1"}"#;
        feed.handle_message(raw, &mut book).unwrap();
        let snapshot = book.snapshot().unwrap();
        assert_eq!(snapshot.bids[0].price, Price::from_f64(0.65));
        assert_eq!(snapshot.asks[0].price, Price::from_f64(0.66));
    }

    #[test]
    fn test_price_change_batch_validates_bbo_after_all_target_levels() {
        let (feed, _) = PolymarketFeed::new("0xabc", "t1");
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.65, 100.0), (0.64, 100.0)]),
            &snap_levels(&[(0.66, 150.0), (0.67, 100.0)]),
        );
        let raw = r#"{"event_type":"price_change","market":"0xabc","price_changes":[{"asset_id":"t1","price":"0.65","size":"0","side":"BUY","best_bid":"0.64","best_ask":"0.67"},{"asset_id":"t1","price":"0.66","size":"0","side":"SELL","best_bid":"0.64","best_ask":"0.67"}],"timestamp":"1"}"#;
        feed.handle_message(raw, &mut book).unwrap();
        let snapshot = book.snapshot().unwrap();
        assert_eq!(snapshot.bids[0].price, Price::from_f64(0.64));
        assert_eq!(snapshot.asks[0].price, Price::from_f64(0.67));
    }

    #[test]
    fn test_captured_price_change_prunes_stale_better_bid() {
        let token = "12537432315948936711662214546008632329530645394738864565284712196833701370346";
        let other = "4675290469265153502165410671197567138518090646133514339975316517835217032618";
        let (feed, _) = PolymarketFeed::new(
            "0x0159cd48f6527cc826ed6c4c9a3cccd0fb98fcbd80b967bbc47baed846a66520",
            token,
        );
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.49, 10.0), (0.46, 20.0)]),
            &snap_levels(&[(0.50, 15.0)]),
        );
        let raw = format!(
            r#"{{"event_type":"price_change","market":"0x0159cd48f6527cc826ed6c4c9a3cccd0fb98fcbd80b967bbc47baed846a66520","price_changes":[{{"asset_id":"{token}","best_ask":"0.5","best_bid":"0.46","hash":"79c4ae982c408128eea65e4b70c302763e6b6a97","price":"0.46","side":"BUY","size":"56.18"}},{{"asset_id":"{other}","best_ask":"0.54","best_bid":"0.5","hash":"aef7594963d8ecb151b2a06f951c3957bf89a1bf","price":"0.54","side":"SELL","size":"56.18"}}],"timestamp":"1790486354305"}}"#
        );
        feed.handle_message(&raw, &mut book).unwrap();
        let snapshot = book.snapshot().unwrap();
        assert_eq!(snapshot.bids[0].price, Price::from_f64(0.46));
        assert_eq!(snapshot.asks[0].price, Price::from_f64(0.50));
    }

    #[test]
    fn test_captured_price_change_missing_better_ask_fails_closed() {
        let market = "0xbb563939125881bb6959c2e250ef14e00c30608a7c21fd1fe86c060ff94d3eca";
        let token = "80239218234541444912781947279872825629992618436588440263951532050898116359483";
        let (feed, _) = PolymarketFeed::new(market, token);
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.05, 100.0)]),
            &snap_levels(&[(0.07, 150.0)]),
        );
        let raw = r#"{"event_type":"price_change","market":"0xbb563939125881bb6959c2e250ef14e00c30608a7c21fd1fe86c060ff94d3eca","price_changes":[{"asset_id":"80239218234541444912781947279872825629992618436588440263951532050898116359483","best_ask":"0.06","best_bid":"0.05","hash":"ae3d329965301a1015465a1848cefe00f546b622","price":"0.07","side":"SELL","size":"153.16"},{"asset_id":"19621742427864035242315886042494065019647890638397897069128115690516249085276","best_ask":"0.95","best_bid":"0.94","hash":"aff4f3e41715682b3e4bcb8511417805b4cf6166","price":"0.93","side":"BUY","size":"153.16"}],"timestamp":"1790567850449"}"#;
        let err = feed.handle_message(raw, &mut book).unwrap_err();
        assert!(matches!(err, BotError::BookInvalid));
        assert!(!book.is_valid());
    }

    #[test]
    fn test_captured_price_change_missing_better_bid_fails_closed() {
        let market = "0x129925badca956b3f86c9d1481aa0939b9f5e50dc09fe13ac5fe893906ca0f3a";
        let token = "95604926696352593846841242965406034854630909092302824640806566547413192270101";
        let (feed, _) = PolymarketFeed::new(market, token);
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.34, 100.0)]),
            &snap_levels(&[(0.36, 150.0)]),
        );
        let raw = r#"{"event_type":"price_change","market":"0x129925badca956b3f86c9d1481aa0939b9f5e50dc09fe13ac5fe893906ca0f3a","price_changes":[{"asset_id":"14955826530744960403505141692400029767083304164210846061620330534533085165365","best_ask":"0.65","best_bid":"0.64","hash":"69ddd2362d7fd6aaef39230954c6a35b03c55ab3","price":"0.66","side":"SELL","size":"15"},{"asset_id":"95604926696352593846841242965406034854630909092302824640806566547413192270101","best_ask":"0.36","best_bid":"0.35","hash":"9b45fac6ecabf3bd06f57ee185dd5ea363c296c3","price":"0.34","side":"BUY","size":"15"}],"timestamp":"1790570771459"}"#;
        let err = feed.handle_message(raw, &mut book).unwrap_err();
        assert!(matches!(err, BotError::BookInvalid));
        assert!(!book.is_valid());
    }

    #[test]
    fn test_authoritative_book_recovers_invalidated_depth() {
        let market = "0xbb563939125881bb6959c2e250ef14e00c30608a7c21fd1fe86c060ff94d3eca";
        let token = "80239218234541444912781947279872825629992618436588440263951532050898116359483";
        let (feed, _) = PolymarketFeed::new(market, token);
        let mut book = PolymarketBook::new(5_000);
        book.apply_snapshot(
            &snap_levels(&[(0.05, 100.0)]),
            &snap_levels(&[(0.07, 150.0)]),
        );
        let mismatch = r#"{"event_type":"price_change","market":"0xbb563939125881bb6959c2e250ef14e00c30608a7c21fd1fe86c060ff94d3eca","price_changes":[{"asset_id":"80239218234541444912781947279872825629992618436588440263951532050898116359483","best_ask":"0.06","best_bid":"0.05","hash":"ae3d329965301a1015465a1848cefe00f546b622","price":"0.07","side":"SELL","size":"153.16"}],"timestamp":"1790567850449"}"#;
        assert!(matches!(
            feed.handle_message(mismatch, &mut book),
            Err(BotError::BookInvalid)
        ));

        let authoritative = r#"{"event_type":"book","asset_id":"80239218234541444912781947279872825629992618436588440263951532050898116359483","market":"0xbb563939125881bb6959c2e250ef14e00c30608a7c21fd1fe86c060ff94d3eca","bids":[{"price":"0.05","size":"25"}],"asks":[{"price":"0.06","size":"30"}],"timestamp":"1790567850449","hash":"authoritative-book"}"#;
        feed.handle_message(authoritative, &mut book).unwrap();
        let snapshot = book.snapshot().unwrap();
        assert_eq!(snapshot.best_bid().unwrap().price, Price::from_f64(0.05));
        assert_eq!(snapshot.best_ask().unwrap().price, Price::from_f64(0.06));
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
