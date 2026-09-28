use anyhow::{anyhow, bail, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chrono::DateTime;
use edge_lab::phase6::Phase6PriceRange;
use edge_lab::{
    config_hash, Phase6Event, Phase6ExperimentSession, Phase6MarketRule, Phase6Source,
    Phase6Timing, PHASE6_MODEL_VERSION, PHASE6_SCHEMA_VERSION,
};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, watch},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue, Message},
};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const COINBASE_PRODUCT: &str = "BTC-USD";
const BRTI_INDEX: &str = "BRTI";
const DELAY_SCENARIOS_MS: &[u64] = &[0, 25, 50, 100, 250, 500, 1000];

#[derive(Debug, Clone)]
struct Config {
    state_dir: PathBuf,
    coinbase_ws: String,
    kalshi_rest: String,
    kalshi_ws: String,
    series_ticker: String,
    kalshi_key_id: Option<String>,
    kalshi_private_key_path: Option<PathBuf>,
    kalshi_key_type: String,
    clock_jump_tolerance_ms: u64,
}

#[derive(Debug, Clone)]
struct Credentials {
    key_id: String,
    private_key_path: PathBuf,
    key_type: String,
}

#[derive(Debug, Clone)]
struct Discovery {
    event_ticker: String,
    market_tickers: Vec<String>,
    close_time_ms: u64,
    rules: Vec<Phase6MarketRule>,
    snapshot: Value,
}

#[derive(Default)]
struct ClockGuard {
    last_wall_ms: Option<u64>,
    last_mono_ns: Option<u64>,
}

impl ClockGuard {
    fn check(&mut self, wall_ms: u64, mono_ns: u64, tolerance_ms: u64) -> Option<String> {
        let issue = match (self.last_wall_ms, self.last_mono_ns) {
            (Some(last_wall), Some(last_mono)) => {
                let wall_delta = wall_ms as i128 - last_wall as i128;
                let mono_delta = mono_ns.saturating_sub(last_mono) as i128 / 1_000_000;
                let disagreement = (wall_delta - mono_delta).abs();
                (disagreement > tolerance_ms as i128).then(|| {
                    format!(
                        "local_clock_jump wall_delta_ms={wall_delta} monotonic_delta_ms={mono_delta}"
                    )
                })
            }
            _ => None,
        };
        self.last_wall_ms = Some(wall_ms);
        self.last_mono_ns = Some(mono_ns);
        issue
    }
}

impl Config {
    fn from_env() -> Result<Self> {
        Ok(Self {
            state_dir: env::var("PHASE6_STATE_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from(".state/phase6")),
            coinbase_ws: env::var("PHASE6_COINBASE_WS")
                .unwrap_or_else(|_| "wss://advanced-trade-ws.coinbase.com".to_string()),
            kalshi_rest: env::var("PHASE6_KALSHI_REST")
                .unwrap_or_else(|_| "https://external-api.kalshi.com/trade-api/v2".to_string()),
            kalshi_ws: env::var("PHASE6_KALSHI_WS")
                .unwrap_or_else(|_| "wss://external-api-ws.kalshi.com/trade-api/ws/v2".to_string()),
            series_ticker: env::var("PHASE6_KALSHI_SERIES")
                .unwrap_or_else(|_| "KXBTC15M".to_string()),
            kalshi_key_id: env::var("KALSHI_API_KEY_ID")
                .ok()
                .filter(|v| !v.trim().is_empty()),
            kalshi_private_key_path: env::var("KALSHI_PRIVATE_KEY_PATH")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .map(PathBuf::from),
            kalshi_key_type: env::var("PHASE6_KALSHI_KEY_TYPE")
                .unwrap_or_else(|_| "auto".to_string())
                .to_ascii_lowercase(),
            clock_jump_tolerance_ms: env::var("PHASE6_CLOCK_JUMP_TOLERANCE_MS")
                .ok()
                .map(|v| v.parse::<u64>())
                .transpose()
                .context("PHASE6_CLOCK_JUMP_TOLERANCE_MS must be an integer")?
                .unwrap_or(100),
        })
    }

    fn credentials(&self) -> Result<Credentials> {
        match (&self.kalshi_key_id, &self.kalshi_private_key_path) {
            (Some(key_id), Some(path)) => {
                if !path.is_file() {
                    bail!("KALSHI_PRIVATE_KEY_PATH does not point to a readable file");
                }
                if !matches!(self.kalshi_key_type.as_str(), "auto" | "rsa" | "ed25519") {
                    bail!("PHASE6_KALSHI_KEY_TYPE must be auto, rsa, or ed25519");
                }
                Ok(Credentials {
                    key_id: key_id.clone(),
                    private_key_path: path.clone(),
                    key_type: self.kalshi_key_type.clone(),
                })
            }
            (None, None) => bail!(
                "authenticated Kalshi/BRTI capture is unavailable: set KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH; live trading remains disabled"
            ),
            _ => bail!(
                "KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH must either both be set or both be absent"
            ),
        }
    }

    fn fingerprint(&self) -> String {
        serde_json::to_string(&json!({
            "schema_version": PHASE6_SCHEMA_VERSION,
            "model_version": PHASE6_MODEL_VERSION,
            "coinbase_product": COINBASE_PRODUCT,
            "coinbase_ws": self.coinbase_ws,
            "kalshi_rest": self.kalshi_rest,
            "kalshi_ws": self.kalshi_ws,
            "series_ticker": self.series_ticker,
            "brti_index": BRTI_INDEX,
            "clock_jump_tolerance_ms": self.clock_jump_tolerance_ms,
            "delay_scenarios_ms": DELAY_SCENARIOS_MS,
            "live_trading": false
        }))
        .expect("config fingerprint serializes")
    }
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn rfc3339_ms(value: &str) -> Option<u64> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .and_then(|t| u64::try_from(t.timestamp_millis()).ok())
}

fn event_at(
    session_id: &str,
    source: Phase6Source,
    timing: Phase6Timing,
    market_ticker: Option<String>,
    integrity_issue: Option<String>,
    payload: Value,
) -> Phase6Event {
    Phase6Event {
        schema_version: PHASE6_SCHEMA_VERSION,
        session_id: session_id.to_string(),
        source,
        timing,
        market_ticker,
        integrity_ok: integrity_issue.is_none(),
        exclusion_reason: integrity_issue,
        payload,
    }
}

fn timing(
    wall_received_ms: u64,
    monotonic_received_ns: u64,
    venue_timestamp_ms: Option<u64>,
    venue_received_ms: Option<u64>,
    sequence: Option<u64>,
) -> Phase6Timing {
    Phase6Timing {
        wall_received_ms,
        monotonic_received_ns,
        venue_timestamp_ms,
        venue_received_ms,
        source_event_timestamp_ms: None,
        sequence,
    }
}

fn integrity_event(
    session_id: &str,
    origin: Instant,
    feed: &str,
    state: &str,
    detail: impl Into<String>,
) -> Phase6Event {
    let wall = wall_ms();
    event_at(
        session_id,
        Phase6Source::FeedIntegrity,
        timing(wall, origin.elapsed().as_nanos() as u64, None, None, None),
        None,
        Some(format!("{feed}:{state}")),
        json!({"feed": feed, "state": state, "detail": detail.into()}),
    )
}

async fn discover(config: &Config) -> Result<Discovery> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let series_url = format!("{}/series/{}", config.kalshi_rest, config.series_ticker);
    let events_url = format!(
        "{}/events?series_ticker={}&status=open&with_nested_markets=true&limit=100",
        config.kalshi_rest, config.series_ticker
    );
    let series: Value = client
        .get(series_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let events: Value = client
        .get(events_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let now = wall_ms();
    let event_list = events["events"]
        .as_array()
        .ok_or_else(|| anyhow!("Kalshi events response missing events array"))?;

    let mut selected: Option<(u64, &Value)> = None;
    for event in event_list {
        let Some(markets) = event["markets"].as_array() else {
            continue;
        };
        let close = markets
            .iter()
            .filter(|m| m["status"].as_str() == Some("active"))
            .filter_map(|m| m["close_time"].as_str().and_then(rfc3339_ms))
            .filter(|close| *close > now)
            .min();
        if let Some(close) = close {
            if selected.as_ref().is_none_or(|(best, _)| close < *best) {
                selected = Some((close, event));
            }
        }
    }
    let (close_time_ms, event) =
        selected.ok_or_else(|| anyhow!("no currently active future KXBTC event"))?;
    let event_ticker = event["event_ticker"]
        .as_str()
        .ok_or_else(|| anyhow!("selected event missing event_ticker"))?
        .to_string();
    let markets = event["markets"]
        .as_array()
        .ok_or_else(|| anyhow!("selected event missing markets"))?;
    let series_data = &series["series"];
    let effective_fee_type = event["fee_type_override"]
        .as_str()
        .or_else(|| series_data["fee_type"].as_str())
        .ok_or_else(|| anyhow!("KXBTC15M fee type is unavailable"))?
        .to_string();
    let effective_fee_multiplier = event["fee_multiplier_override"]
        .as_f64()
        .or_else(|| series_data["fee_multiplier"].as_f64())
        .ok_or_else(|| anyhow!("KXBTC15M fee multiplier is unavailable"))?;
    let mut market_tickers = Vec::new();
    let mut rules = Vec::new();
    for market in markets
        .iter()
        .filter(|m| m["status"].as_str() == Some("active"))
    {
        let ticker = market["ticker"]
            .as_str()
            .ok_or_else(|| anyhow!("active market missing ticker"))?
            .to_string();
        let price_ranges: Vec<Phase6PriceRange> =
            serde_json::from_value(market["price_ranges"].clone())
                .context("active market has invalid price_ranges")?;
        if price_ranges.is_empty() {
            bail!("active market has no price_ranges");
        }
        market_tickers.push(ticker.clone());
        rules.push(Phase6MarketRule {
            ticker,
            event_ticker: event_ticker.clone(),
            strike_type: market["strike_type"].as_str().unwrap_or("").to_string(),
            floor_strike: market["floor_strike"].as_f64(),
            cap_strike: market["cap_strike"].as_f64(),
            open_time: market["open_time"].as_str().unwrap_or("").to_string(),
            close_time: market["close_time"].as_str().unwrap_or("").to_string(),
            expected_expiration_time: market["expected_expiration_time"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            latest_expiration_time: market["latest_expiration_time"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            settlement_timer_seconds: market["settlement_timer_seconds"].as_u64().unwrap_or(0),
            can_close_early: market["can_close_early"].as_bool().unwrap_or(false),
            fractional_trading_enabled: market["fractional_trading_enabled"].as_bool(),
            fee_type: effective_fee_type.clone(),
            fee_multiplier: effective_fee_multiplier,
            price_level_structure: market["price_level_structure"]
                .as_str()
                .ok_or_else(|| anyhow!("active market missing price_level_structure"))?
                .to_string(),
            price_ranges,
            rules_primary: market["rules_primary"].as_str().unwrap_or("").to_string(),
            rules_secondary: market["rules_secondary"].as_str().unwrap_or("").to_string(),
        });
    }
    market_tickers.sort();
    if market_tickers.is_empty() {
        bail!("selected KXBTC event has no active markets");
    }
    Ok(Discovery {
        event_ticker,
        market_tickers,
        close_time_ms,
        rules,
        snapshot: json!({"series": series, "event": event}),
    })
}

fn openssl_key_type(credentials: &Credentials) -> Result<String> {
    if credentials.key_type != "auto" {
        return Ok(credentials.key_type.clone());
    }
    let output = Command::new("openssl")
        .args(["pkey", "-in"])
        .arg(&credentials.private_key_path)
        .args(["-text", "-noout"])
        .output()
        .context("openssl is required for Kalshi API signing")?;
    if !output.status.success() {
        bail!("openssl could not inspect the Kalshi private key");
    }
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
    .to_ascii_lowercase();
    if text.contains("ed25519") {
        Ok("ed25519".to_string())
    } else {
        Ok("rsa".to_string())
    }
}

fn sign_text(credentials: &Credentials, text: &str) -> Result<String> {
    let key_type = openssl_key_type(credentials)?;
    let mut cmd = Command::new("openssl");
    if key_type == "ed25519" {
        cmd.args(["pkeyutl", "-sign", "-rawin", "-inkey"])
            .arg(&credentials.private_key_path);
    } else {
        cmd.args(["dgst", "-sha256", "-sign"])
            .arg(&credentials.private_key_path)
            .args([
                "-sigopt",
                "rsa_padding_mode:pss",
                "-sigopt",
                "rsa_pss_saltlen:digest",
            ]);
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to start openssl signer")?;
    child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("openssl stdin unavailable"))?
        .write_all(text.as_bytes())?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        bail!(
            "Kalshi signature generation failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(BASE64.encode(output.stdout))
}

fn kalshi_request(
    config: &Config,
    credentials: &Credentials,
) -> Result<tokio_tungstenite::tungstenite::http::Request<()>> {
    let timestamp = wall_ms().to_string();
    let signature = sign_text(credentials, &format!("{timestamp}GET/trade-api/ws/v2"))?;
    let mut request = config.kalshi_ws.clone().into_client_request()?;
    request.headers_mut().insert(
        "kalshi-access-key",
        HeaderValue::from_str(&credentials.key_id)?,
    );
    request.headers_mut().insert(
        "kalshi-access-timestamp",
        HeaderValue::from_str(&timestamp)?,
    );
    request.headers_mut().insert(
        "kalshi-access-signature",
        HeaderValue::from_str(&signature)?,
    );
    Ok(request)
}

async fn send_json<S>(sink: &mut S, value: Value) -> Result<()>
where
    S: futures::Sink<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    sink.send(Message::Text(value.to_string())).await?;
    Ok(())
}

fn kalshi_sequence_gap(seen: &mut HashMap<u64, u64>, payload: &Value) -> Option<(u64, u64, u64)> {
    let sid = payload["sid"].as_u64()?;
    let seq = payload["seq"].as_u64()?;
    if let Some(last) = seen.insert(sid, seq) {
        if seq != last.saturating_add(1) {
            return Some((sid, last, seq));
        }
    }
    None
}

fn market_ticker(payload: &Value) -> Option<String> {
    payload["msg"]["market_ticker"].as_str().map(str::to_string)
}

fn kalshi_venue_timestamp(payload: &Value) -> Option<u64> {
    if let Some(ms) = payload["msg"]["ts_ms"].as_u64() {
        return Some(ms);
    }
    match &payload["msg"]["ts"] {
        Value::String(s) => rfc3339_ms(s),
        Value::Number(n) => n
            .as_u64()
            .map(|v| if v < 10_000_000_000 { v * 1000 } else { v }),
        _ => None,
    }
}

fn brti_source_timestamp(payload: &Value) -> Option<u64> {
    if let Some(ms) = payload["msg"]["source_ts_ms"].as_u64() {
        return Some(ms);
    }
    payload["msg"]["data"]
        .as_str()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|data| data["time"].as_u64())
}

fn coinbase_source_event_timestamp(payload: &Value) -> Option<u64> {
    let mut latest = None;
    for event in payload["events"].as_array()? {
        if let Some(updates) = event["updates"].as_array() {
            for update in updates {
                if let Some(ts) = update["event_time"].as_str().and_then(rfc3339_ms) {
                    latest = Some(latest.map_or(ts, |current: u64| current.max(ts)));
                }
            }
        }
        if let Some(trades) = event["trades"].as_array() {
            for trade in trades {
                if let Some(ts) = trade["time"].as_str().and_then(rfc3339_ms) {
                    latest = Some(latest.map_or(ts, |current: u64| current.max(ts)));
                }
            }
        }
    }
    latest
}

async fn kalshi_market_once(
    config: &Config,
    credentials: &Credentials,
    discovery: &Discovery,
    session_id: &str,
    origin: Instant,
    tx: &mpsc::UnboundedSender<Phase6Event>,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let request = kalshi_request(config, credentials)?;
    let (socket, _) = connect_async(request).await?;
    let (mut sink, mut stream) = socket.split();
    let mut command_id = 1_u64;
    for tickers in discovery.market_tickers.chunks(50) {
        send_json(
            &mut sink,
            json!({"id":command_id,"cmd":"subscribe","params":{
                "channels":["orderbook_delta"],
                "market_tickers":tickers
            }}),
        )
        .await?;
        command_id += 1;
        send_json(
            &mut sink,
            json!({"id":command_id,"cmd":"subscribe","params":{
                "channels":["ticker"],"market_tickers":tickers
            }}),
        )
        .await?;
        command_id += 1;
        send_json(
            &mut sink,
            json!({"id":command_id,"cmd":"subscribe","params":{
                "channels":["trade"],"market_tickers":tickers
            }}),
        )
        .await?;
        command_id += 1;
    }
    send_json(
        &mut sink,
        json!({"id":command_id,"cmd":"subscribe","params":{"channels":["market_lifecycle_v2"]}}),
    )
    .await?;

    let market_set: HashSet<&str> = discovery
        .market_tickers
        .iter()
        .map(String::as_str)
        .collect();
    let mut sequences = HashMap::new();
    let mut orderbook_snapshots = HashSet::new();
    let mut clock = ClockGuard::default();
    loop {
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_ok() && *stop.borrow() { return Ok(()); }
            }
            message = stream.next() => {
                let message = message.ok_or_else(|| anyhow!("Kalshi market websocket ended"))??;
                let Message::Text(text) = message else { continue };
                let wall = wall_ms();
                let mono = origin.elapsed().as_nanos() as u64;
                let payload: Value = serde_json::from_str(&text)?;
                if payload["type"] == "error" {
                    bail!("Kalshi websocket error: {}", payload);
                }
                if let Some((sid,last,seq)) = kalshi_sequence_gap(&mut sequences, &payload) {
                    let _ = tx.send(integrity_event(
                        session_id, origin, "kalshi_market", "sequence_gap",
                        format!("sid={sid} expected={} received={seq}", last.saturating_add(1))
                    ));
                    bail!("Kalshi sequence gap");
                }
                let kind = match payload["type"].as_str() {
                    Some("orderbook_snapshot") | Some("orderbook_delta") => Phase6Source::KalshiOrderbook,
                    Some("ticker") => Phase6Source::KalshiTicker,
                    Some("trade") => Phase6Source::KalshiTrade,
                    Some("market_lifecycle_v2") => Phase6Source::KalshiLifecycle,
                    _ => continue,
                };
                let ticker = market_ticker(&payload);
                if matches!(kind, Phase6Source::KalshiLifecycle)
                    && ticker.as_deref().is_some_and(|t| !market_set.contains(t))
                {
                    continue;
                }
                if matches!(kind, Phase6Source::KalshiOrderbook) {
                    match (payload["type"].as_str(), ticker.as_deref()) {
                        (Some("orderbook_snapshot"), Some(ticker)) => {
                            orderbook_snapshots.insert(ticker.to_string());
                        }
                        (Some("orderbook_delta"), Some(ticker))
                            if !orderbook_snapshots.contains(ticker) =>
                        {
                            let _ = tx.send(integrity_event(
                                session_id,
                                origin,
                                "kalshi_market",
                                "delta_before_snapshot",
                                ticker,
                            ));
                            bail!("Kalshi orderbook delta arrived before snapshot");
                        }
                        _ => {}
                    }
                }
                let issue = clock.check(wall, mono, config.clock_jump_tolerance_ms);
                let sequence = payload["seq"].as_u64();
                let venue = kalshi_venue_timestamp(&payload);
                let _ = tx.send(event_at(
                    session_id,
                    kind,
                    timing(wall, mono, venue, None, sequence),
                    ticker,
                    issue,
                    payload,
                ));
            }
        }
    }
}

async fn kalshi_brti_once(
    config: &Config,
    credentials: &Credentials,
    session_id: &str,
    origin: Instant,
    tx: &mpsc::UnboundedSender<Phase6Event>,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let request = kalshi_request(config, credentials)?;
    let (socket, _) = connect_async(request).await?;
    let (mut sink, mut stream) = socket.split();
    send_json(
        &mut sink,
        json!({"id":1,"cmd":"subscribe","params":{
            "channels":["cfbenchmarks_value"],"index_ids":[BRTI_INDEX]
        }}),
    )
    .await?;
    send_json(
        &mut sink,
        json!({"id":2,"cmd":"subscribe","params":{
            "channels":["cfbenchmarks_value_5hz"],"index_ids":[BRTI_INDEX]
        }}),
    )
    .await?;
    let mut sequences = HashMap::new();
    let mut clock = ClockGuard::default();
    let mut seen_1hz = false;
    let mut seen_5hz = false;
    let startup_deadline = sleep(Duration::from_secs(10));
    tokio::pin!(startup_deadline);
    loop {
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_ok() && *stop.borrow() { return Ok(()); }
            }
            _ = &mut startup_deadline, if !(seen_1hz && seen_5hz) => {
                bail!(
                    "BRTI startup incomplete within 10s: 1hz={} 5hz={}",
                    seen_1hz,
                    seen_5hz
                );
            }
            message = stream.next() => {
                let message = message.ok_or_else(|| anyhow!("Kalshi BRTI websocket ended"))??;
                let Message::Text(text) = message else { continue };
                let wall = wall_ms();
                let mono = origin.elapsed().as_nanos() as u64;
                let payload: Value = serde_json::from_str(&text)?;
                if payload["type"] == "error" {
                    bail!("Kalshi BRTI websocket error: {}", payload);
                }
                if let Some((sid,last,seq)) = kalshi_sequence_gap(&mut sequences, &payload) {
                    let _ = tx.send(integrity_event(
                        session_id, origin, "brti", "sequence_gap",
                        format!("sid={sid} expected={} received={seq}", last.saturating_add(1))
                    ));
                    bail!("BRTI sequence gap");
                }
                let source = match payload["type"].as_str() {
                    Some("cfbenchmarks_value") => {
                        seen_1hz = true;
                        Phase6Source::Brti1Hz
                    }
                    Some("cfbenchmarks_value_5hz") => {
                        seen_5hz = true;
                        Phase6Source::Brti5Hz
                    }
                    _ => continue,
                };
                let issue = clock.check(wall, mono, config.clock_jump_tolerance_ms);
                let venue = brti_source_timestamp(&payload);
                let venue_received = payload["msg"]["received_at"].as_u64();
                let sequence = payload["seq"].as_u64();
                let _ = tx.send(event_at(
                    session_id,
                    source,
                    timing(wall, mono, venue, venue_received, sequence),
                    None,
                    issue,
                    payload,
                ));
            }
        }
    }
}

async fn coinbase_once(
    config: &Config,
    session_id: &str,
    origin: Instant,
    tx: &mpsc::UnboundedSender<Phase6Event>,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (socket, _) = connect_async(&config.coinbase_ws).await?;
    let (mut sink, mut stream) = socket.split();
    for channel in ["level2", "ticker", "market_trades", "heartbeats"] {
        send_json(
            &mut sink,
            json!({"type":"subscribe","product_ids":[COINBASE_PRODUCT],"channel":channel}),
        )
        .await?;
    }

    let mut last_sequence: Option<u64> = None;
    let mut level2_snapshot_seen = false;
    let mut clock = ClockGuard::default();
    loop {
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_ok() && *stop.borrow() { return Ok(()); }
            }
            message = stream.next() => {
                let message = message.ok_or_else(|| anyhow!("Coinbase websocket ended"))??;
                let Message::Text(text) = message else { continue };
                let wall = wall_ms();
                let mono = origin.elapsed().as_nanos() as u64;
                let payload: Value = serde_json::from_str(&text)?;
                if payload["type"].as_str() == Some("error") {
                    bail!("Coinbase websocket error: {}", payload);
                }
                let channel = payload["channel"].as_str().unwrap_or("");
                let source = match channel {
                    "l2_data" => Phase6Source::CoinbaseLevel2,
                    "ticker" => Phase6Source::CoinbaseTicker,
                    "market_trades" => Phase6Source::CoinbaseTrade,
                    "heartbeats" => Phase6Source::CoinbaseHeartbeat,
                    _ => continue,
                };
                let issue = clock.check(wall, mono, config.clock_jump_tolerance_ms);
                let sequence = payload["sequence_num"].as_u64();
                if let Some(seq) = sequence {
                    if let Some(last) = last_sequence {
                        let expected = last.saturating_add(1);
                        if seq != expected {
                            let _ = tx.send(integrity_event(
                                session_id,
                                origin,
                                "coinbase",
                                "sequence_gap",
                                format!("expected={expected} received={seq}"),
                            ));
                            bail!("Coinbase sequence gap or out-of-order message");
                        }
                    }
                    last_sequence = Some(seq);
                }
                if matches!(source, Phase6Source::CoinbaseLevel2) {
                    let snapshot = payload["events"]
                        .as_array()
                        .is_some_and(|events| {
                            events.iter().any(|event| event["type"].as_str() == Some("snapshot"))
                        });
                    if snapshot {
                        level2_snapshot_seen = true;
                    } else if !level2_snapshot_seen {
                        let _ = tx.send(integrity_event(
                            session_id,
                            origin,
                            "coinbase",
                            "level2_update_before_snapshot",
                            "",
                        ));
                        bail!("Coinbase L2 update arrived before snapshot");
                    }
                }
                let venue = payload["timestamp"].as_str().and_then(rfc3339_ms);
                let source_event_timestamp_ms = coinbase_source_event_timestamp(&payload);
                let mut event = event_at(
                    session_id,
                    source,
                    timing(wall, mono, venue, None, sequence),
                    None,
                    issue,
                    payload,
                );
                event.timing.source_event_timestamp_ms = source_event_timestamp_ms;
                let _ = tx.send(event);
            }
        }
    }
}

async fn status_poll(
    config: Config,
    ticker: String,
    close_time_ms: u64,
    session_id: String,
    origin: Instant,
    tx: mpsc::UnboundedSender<Phase6Event>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let url = format!("{}/markets/{ticker}", config.kalshi_rest);
    let mut clock = ClockGuard::default();
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        match client.get(&url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => {
                    let payload: Value = response.json().await?;
                    let wall = wall_ms();
                    let mono = origin.elapsed().as_nanos() as u64;
                    let issue = clock.check(wall, mono, config.clock_jump_tolerance_ms);
                    let _ = tx.send(event_at(
                        &session_id,
                        Phase6Source::KalshiStatusPoll,
                        timing(wall, mono, None, None, None),
                        Some(ticker.clone()),
                        issue,
                        payload.clone(),
                    ));
                    if payload["market"]["status"]
                        .as_str()
                        .is_some_and(kalshi_post_close_status)
                    {
                        sleep(Duration::from_secs(2)).await;
                        return Ok(());
                    }
                }
                Err(e) => {
                    let _ = tx.send(integrity_event(
                        &session_id,
                        origin,
                        "kalshi_status",
                        "http_error",
                        e.to_string(),
                    ));
                }
            },
            Err(e) => {
                let _ = tx.send(integrity_event(
                    &session_id,
                    origin,
                    "kalshi_status",
                    "transport_error",
                    e.to_string(),
                ));
            }
        }
        let remaining = close_time_ms.saturating_sub(wall_ms());
        let delay = if remaining <= 10_000 {
            Duration::from_millis(250)
        } else if remaining <= 60_000 {
            Duration::from_secs(1)
        } else {
            Duration::from_secs(5)
        };
        tokio::select! {
            _ = sleep(delay) => {}
            changed = stop.changed() => {
                if changed.is_ok() && *stop.borrow() { return Ok(()); }
            }
        }
    }
}

async fn reconnecting<F, Fut>(
    name: &'static str,
    session_id: String,
    origin: Instant,
    tx: mpsc::UnboundedSender<Phase6Event>,
    mut stop: watch::Receiver<bool>,
    mut run_once: F,
) where
    F: FnMut(mpsc::UnboundedSender<Phase6Event>, watch::Receiver<bool>) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut backoff = 1_u64;
    loop {
        if *stop.borrow() {
            return;
        }
        let wall = wall_ms();
        let _ = tx.send(event_at(
            &session_id,
            Phase6Source::FeedIntegrity,
            timing(wall, origin.elapsed().as_nanos() as u64, None, None, None),
            None,
            None,
            json!({"feed": name, "state": "connecting", "detail": ""}),
        ));
        match run_once(tx.clone(), stop.clone()).await {
            Ok(()) if *stop.borrow() => return,
            Ok(()) => {
                let _ = tx.send(integrity_event(
                    &session_id,
                    origin,
                    name,
                    "ended",
                    "stream ended",
                ));
            }
            Err(e) => {
                let _ = tx.send(integrity_event(
                    &session_id,
                    origin,
                    name,
                    "reconnecting",
                    e.to_string(),
                ));
                warn!(feed=name, error=%e, "feed reconnect required");
            }
        }
        tokio::select! {
            _ = sleep(Duration::from_secs(backoff)) => {}
            changed = stop.changed() => {
                if changed.is_ok() && *stop.borrow() { return; }
            }
        }
        backoff = (backoff * 2).min(30);
    }
}

async fn coinbase_preflight(config: &Config) -> Result<()> {
    let (mut socket, _) = connect_async(&config.coinbase_ws).await?;
    socket
        .send(Message::Text(
            json!({"type":"subscribe","product_ids":[COINBASE_PRODUCT],"channel":"level2"})
                .to_string(),
        ))
        .await?;
    timeout(Duration::from_secs(8), async {
        while let Some(message) = socket.next().await {
            let payload: Value = serde_json::from_str(&message?.into_text()?)?;
            if payload["type"].as_str() == Some("error") {
                bail!("Coinbase preflight error: {payload}");
            }
            if payload["channel"].as_str() == Some("l2_data") {
                return Ok::<(), anyhow::Error>(());
            }
        }
        bail!("Coinbase preflight stream ended")
    })
    .await
    .context("Coinbase preflight timed out")??;
    Ok(())
}

fn git_text(args: &[&str]) -> Result<String> {
    let output = Command::new("git").args(args).output()?;
    if !output.status.success() {
        bail!("git {} failed", args.join(" "));
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_string())
}

fn git_identity() -> Result<(String, String, String, bool)> {
    let commit = git_text(&["rev-parse", "HEAD"])?;
    let tree = git_text(&["rev-parse", "HEAD^{tree}"])?;
    let status = git_text(&["status", "--porcelain"])?;
    let diff = Command::new("git")
        .args(["diff", "--binary", "HEAD"])
        .output()?;
    if !diff.status.success() {
        bail!("git diff failed");
    }
    let mut untracked: Vec<String> = git_text(&["ls-files", "--others", "--exclude-standard"])?
        .lines()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    untracked.sort();
    let mut hasher = Sha256::new();
    hasher.update(commit.as_bytes());
    hasher.update(&diff.stdout);
    for file in untracked {
        hasher.update(file.as_bytes());
        hasher.update(fs::read(&file).with_context(|| format!("read untracked file {file}"))?);
    }
    Ok((
        commit,
        tree,
        hex::encode(hasher.finalize()),
        !status.is_empty(),
    ))
}

async fn writer_task(
    path: PathBuf,
    mut rx: mpsc::UnboundedReceiver<Phase6Event>,
) -> Result<(u64, BTreeMap<String, u64>)> {
    let mut file = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .await?;
    let mut count = 0_u64;
    let mut exclusions = BTreeMap::new();
    while let Some(event) = rx.recv().await {
        if let Some(reason) = &event.exclusion_reason {
            *exclusions.entry(reason.clone()).or_insert(0) += 1;
        }
        let mut line = serde_json::to_vec(&event)?;
        line.push(b'\n');
        file.write_all(&line).await?;
        count = count.saturating_add(1);
    }
    file.flush().await?;
    Ok((count, exclusions))
}

fn kalshi_post_close_status(status: &str) -> bool {
    matches!(
        status,
        "closed" | "determined" | "disputed" | "amended" | "finalized" | "settled"
    )
}

fn machine_name() -> String {
    let host = Command::new("uname")
        .arg("-n")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    format!("{}-{host}", std::env::consts::ARCH)
}

async fn write_session(path: &Path, session: &Phase6ExperimentSession) -> Result<()> {
    tokio::fs::write(path, serde_json::to_vec_pretty(session)?).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(true)
        .compact()
        .init();

    let config = Config::from_env()?;
    let discovery = discover(&config).await?;
    info!(
        series=%config.series_ticker,
        event=%discovery.event_ticker,
        markets=discovery.market_tickers.len(),
        "Phase 6 market discovery complete"
    );

    if env::args().any(|arg| arg == "--preflight") {
        coinbase_preflight(&config).await?;
        println!(
            "PHASE6_PREFLIGHT_OK series={} event={} markets={} coinbase={} kalshi_credentials={}",
            config.series_ticker,
            discovery.event_ticker,
            discovery.market_tickers.len(),
            COINBASE_PRODUCT,
            config.kalshi_key_id.is_some() && config.kalshi_private_key_path.is_some()
        );
        return Ok(());
    }

    let credentials = config.credentials()?;
    let key_type = openssl_key_type(&credentials)?;
    info!(key_type=%key_type, "Kalshi signing key validated; no order endpoint is used");

    fs::create_dir_all(&config.state_dir)?;
    let session_id = Uuid::new_v4().to_string();
    let records_path = config.state_dir.join(format!("{session_id}.jsonl"));
    let session_path = config.state_dir.join(format!("{session_id}.session.json"));
    let (git_commit, git_tree, source_fingerprint, dirty) = git_identity()?;
    let mut session = Phase6ExperimentSession {
        schema_version: PHASE6_SCHEMA_VERSION,
        session_id: session_id.clone(),
        git_commit,
        git_tree,
        source_fingerprint,
        working_tree_dirty: dirty,
        config_hash: config_hash(&config.fingerprint()),
        model_version: PHASE6_MODEL_VERSION.to_string(),
        series_ticker: config.series_ticker.clone(),
        event_ticker: discovery.event_ticker.clone(),
        market_tickers: discovery.market_tickers.clone(),
        rules: discovery.rules.clone(),
        start_time_ms: wall_ms(),
        stop_time_ms: None,
        event_count: 0,
        exclusion_counts: BTreeMap::new(),
        machine: machine_name(),
        live_trading_enabled: false,
        rules_snapshot: discovery.snapshot.clone(),
    };
    write_session(&session_path, &session).await?;

    let origin = Instant::now();
    let (tx, rx) = mpsc::unbounded_channel();
    let writer = tokio::spawn(writer_task(records_path.clone(), rx));
    let (stop_tx, stop_rx) = watch::channel(false);

    let cb_cfg = config.clone();
    let cb_session = session_id.clone();
    let cb_tx = tx.clone();
    let cb_origin = origin;
    let cb = tokio::spawn(reconnecting(
        "coinbase",
        cb_session.clone(),
        cb_origin,
        cb_tx,
        stop_rx.clone(),
        move |sender, mut stop| {
            let cfg = cb_cfg.clone();
            let sid = cb_session.clone();
            async move { coinbase_once(&cfg, &sid, cb_origin, &sender, &mut stop).await }
        },
    ));

    let km_cfg = config.clone();
    let km_creds = credentials.clone();
    let km_disc = discovery.clone();
    let km_session = session_id.clone();
    let km_tx = tx.clone();
    let km_origin = origin;
    let km = tokio::spawn(reconnecting(
        "kalshi_market",
        km_session.clone(),
        km_origin,
        km_tx,
        stop_rx.clone(),
        move |sender, mut stop| {
            let cfg = km_cfg.clone();
            let creds = km_creds.clone();
            let disc = km_disc.clone();
            let sid = km_session.clone();
            async move {
                kalshi_market_once(&cfg, &creds, &disc, &sid, km_origin, &sender, &mut stop).await
            }
        },
    ));

    let br_cfg = config.clone();
    let br_creds = credentials.clone();
    let br_session = session_id.clone();
    let br_tx = tx.clone();
    let br_origin = origin;
    let brti = tokio::spawn(reconnecting(
        "brti",
        br_session.clone(),
        br_origin,
        br_tx,
        stop_rx.clone(),
        move |sender, mut stop| {
            let cfg = br_cfg.clone();
            let creds = br_creds.clone();
            let sid = br_session.clone();
            async move { kalshi_brti_once(&cfg, &creds, &sid, br_origin, &sender, &mut stop).await }
        },
    ));

    let mut status = tokio::spawn(status_poll(
        config.clone(),
        discovery.market_tickers[0].clone(),
        discovery.close_time_ms,
        session_id.clone(),
        origin,
        tx.clone(),
        stop_rx.clone(),
    ));

    info!(
        session_id=%session_id,
        records=%records_path.display(),
        "Phase 6 collector running; LIVE TRADING OFF"
    );
    let status_finished = tokio::select! {
        signal = tokio::signal::ctrl_c() => {
            signal?;
            false
        }
        result = &mut status => {
            match result {
                Ok(Ok(())) => info!("Kalshi post-close status observed"),
                Ok(Err(error)) => warn!(%error, "Kalshi status task stopped with error"),
                Err(error) => warn!(%error, "Kalshi status task join error"),
            }
            true
        }
    };
    info!("shutdown requested");
    let _ = stop_tx.send(true);

    for task in [cb, km, brti] {
        if let Err(e) = timeout(Duration::from_secs(10), task).await {
            warn!(error=%e, "feed task did not stop within timeout");
        }
    }
    if !status_finished {
        let _ = timeout(Duration::from_secs(10), status).await;
    }
    drop(tx);
    let (count, exclusions) = writer.await??;
    session.stop_time_ms = Some(wall_ms());
    session.event_count = count;
    session.exclusion_counts = exclusions;
    write_session(&session_path, &session).await?;
    info!(events = count, "Phase 6 collector stopped cleanly");
    Ok(())
}
