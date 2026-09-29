use anyhow::{anyhow, Context, Result};
use chrono::DateTime;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    env,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::RwLock,
    time::sleep,
};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const COINBASE_TICKER: &str = "https://api.exchange.coinbase.com/products/BTC-USD/ticker";
const KALSHI_BASE: &str = "https://api.elections.kalshi.com/trade-api/v2";

#[derive(Clone)]
struct Config {
    bind: String,
    poll_ms: u64,
    min_shadow_roi: f64,
    max_spread: f64,
    default_profile: String,
}
impl Config {
    fn from_env() -> Result<Self> {
        Ok(Self {
            bind: env::var("PHASE6_DASHBOARD_BIND").unwrap_or_else(|_| "127.0.0.1:8787".into()),
            poll_ms: env::var("PHASE6_DASHBOARD_POLL_MS")
                .ok()
                .map(|v| v.parse())
                .transpose()?
                .unwrap_or(500),
            min_shadow_roi: env::var("PHASE6_MIN_SHADOW_ROI")
                .ok()
                .map(|v| v.parse())
                .transpose()?
                .unwrap_or(0.03),
            max_spread: env::var("PHASE6_MAX_SHADOW_SPREAD")
                .ok()
                .map(|v| v.parse())
                .transpose()?
                .unwrap_or(0.03),
            default_profile: env::var("PHASE6_DASHBOARD_PROFILE").unwrap_or_else(|_| "15m".into()),
        })
    }
}

#[derive(Clone, Copy)]
struct ProfileSpec {
    key: &'static str,
    label: &'static str,
    series: &'static str,
    target_secs: u64,
}
fn profile_spec(key: &str) -> ProfileSpec {
    match key {
        "1h" => ProfileSpec {
            key: "1h",
            label: "1 Hour",
            series: "KXBTCD",
            target_secs: 3600,
        },
        "24h" => ProfileSpec {
            key: "24h",
            label: "Daily / ~24h",
            series: "KXBTCD",
            target_secs: 86400,
        },
        _ => ProfileSpec {
            key: "15m",
            label: "15 Minute",
            series: "KXBTC15M",
            target_secs: 900,
        },
    }
}
fn valid_profile(key: &str) -> bool {
    matches!(key, "15m" | "1h" | "24h")
}

#[derive(Clone, Serialize, Default)]
struct DashboardState {
    profile: String,
    horizon_label: String,
    series_ticker: String,
    updated_ms: u64,
    event_ticker: String,
    market_ticker: String,
    market_status: String,
    open_time_ms: u64,
    close_time_ms: u64,
    contract_duration_secs: u64,
    seconds_to_close: f64,
    strike_type: String,
    floor_strike: Option<f64>,
    cap_strike: Option<f64>,
    rule_label: String,
    rules_primary: String,
    coinbase_price: Option<f64>,
    coinbase_move_1s: Option<f64>,
    coinbase_move_3s: Option<f64>,
    coinbase_poll_rtt_ms: Option<u64>,
    reference_value: Option<f64>,
    reference_timestamp_ms: Option<u64>,
    reference_age_ms: Option<u64>,
    rule_margin: Option<f64>,
    current_outcome: String,
    decision_phase: String,
    flip_risk: String,
    required_cushion: Option<f64>,
    yes_bid: Option<f64>,
    yes_ask: Option<f64>,
    no_bid: Option<f64>,
    no_ask: Option<f64>,
    spread: Option<f64>,
    kalshi_poll_rtt_ms: Option<u64>,
    kalshi_result: String,
    kalshi_expiration_value: Option<f64>,
    post_close_elapsed_ms: Option<u64>,
    coinbase_action: String,
    coinbase_action_reason: String,
    shadow_signal: String,
    signal_reason: String,
    entry_price: Option<f64>,
    fee_per_contract: Option<f64>,
    net_roi_if_correct: Option<f64>,
    transport: String,
    live_trading: bool,
    error: Option<String>,
}

#[derive(Clone)]
struct MarketIdentity {
    profile: String,
    horizon_label: String,
    series: String,
    event_ticker: String,
    market_ticker: String,
    open_time_ms: u64,
    close_time_ms: u64,
    strike_type: String,
    floor: Option<f64>,
    cap: Option<f64>,
    rules_primary: String,
}
#[derive(Clone)]
struct TimedPrice {
    at_ms: u64,
    price: f64,
}
struct Shared {
    state: RwLock<DashboardState>,
    selected_profile: RwLock<String>,
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn parse_time_ms(s: &str) -> Option<u64> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .and_then(|d| u64::try_from(d.timestamp_millis()).ok())
}
fn money(v: &Value, key: &str) -> Option<f64> {
    v.get(key).and_then(|x| {
        x.as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| x.as_f64())
    })
}
fn quote_mid(m: &Value) -> Option<f64> {
    let b = money(m, "yes_bid_dollars")?;
    let a = money(m, "yes_ask_dollars")?;
    if a <= 0.0 || b < 0.0 {
        return None;
    }
    Some((a + b) / 2.0)
}

fn rule_margin(id: &MarketIdentity, value: f64) -> Option<f64> {
    match id.strike_type.as_str() {
        "greater" | "greater_or_equal" => Some(value - id.floor?),
        "less" => Some(id.cap? - value),
        "between" => {
            let lo = id.floor?;
            let hi = id.cap?;
            Some(if value < lo {
                value - lo
            } else if value > hi {
                hi - value
            } else {
                (value - lo).min(hi - value)
            })
        }
        _ => None,
    }
}
fn rule_label(id: &MarketIdentity) -> String {
    match id.strike_type.as_str() {
        "greater" => format!("> ${:.2}", id.floor.unwrap_or_default()),
        "greater_or_equal" => format!(">= ${:.2}", id.floor.unwrap_or_default()),
        "less" => format!("< ${:.2}", id.cap.unwrap_or_default()),
        "between" => format!(
            "${:.2} - ${:.2}",
            id.floor.unwrap_or_default(),
            id.cap.unwrap_or_default()
        ),
        x => x.to_string(),
    }
}
fn yes_direction(id: &MarketIdentity) -> f64 {
    match id.strike_type.as_str() {
        "greater" | "greater_or_equal" => 1.0,
        "less" => -1.0,
        _ => 0.0,
    }
}

async fn discover(client: &reqwest::Client, spec: ProfileSpec) -> Result<MarketIdentity> {
    let url = format!(
        "{KALSHI_BASE}/events?series_ticker={}&status=open&with_nested_markets=true&limit=50",
        spec.series
    );
    let root: Value = client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let now = wall_ms();
    let target = spec.target_secs as i128 * 1000;
    let mut chosen_event: Option<(i128, &Value, u64, u64)> = None;
    for e in root
        .get("events")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("events array missing"))?
    {
        let timing = e
            .get("markets")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|m| m.get("status").and_then(Value::as_str) == Some("active"))
            .filter_map(|m| {
                let open = m
                    .get("open_time")
                    .and_then(Value::as_str)
                    .and_then(parse_time_ms)?;
                let close = m
                    .get("close_time")
                    .and_then(Value::as_str)
                    .and_then(parse_time_ms)?;
                Some((open, close))
            })
            .filter(|(open, close)| *open <= now && now < *close)
            .min_by_key(|(open, close)| close.saturating_sub(*open));
        let Some((open, close)) = timing else {
            continue;
        };
        let duration = close.saturating_sub(open) as i128;
        let score = (duration - target).abs();
        if chosen_event
            .as_ref()
            .is_none_or(|(best, _, _, _)| score < *best)
        {
            chosen_event = Some((score, e, open, close));
        }
    }
    let (_, event, event_open, event_close) = chosen_event.ok_or_else(|| {
        anyhow!(
            "no currently-open {} contract near {}",
            spec.series,
            spec.label
        )
    })?;
    let event_ticker = event
        .get("event_ticker")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("event ticker missing"))?;
    let markets = event
        .get("markets")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("markets missing"))?;
    let market = markets
        .iter()
        .filter(|m| m.get("status").and_then(Value::as_str) == Some("active"))
        .filter(|m| {
            m.get("close_time")
                .and_then(Value::as_str)
                .and_then(parse_time_ms)
                .is_some_and(|c| c > now)
        })
        .min_by(|a, b| {
            let sa = quote_mid(a).map(|x| (x - 0.5).abs()).unwrap_or(9.0);
            let sb = quote_mid(b).map(|x| (x - 0.5).abs()).unwrap_or(9.0);
            sa.total_cmp(&sb)
        })
        .ok_or_else(|| anyhow!("no active market in selected event"))?;
    Ok(MarketIdentity {
        profile: spec.key.into(),
        horizon_label: spec.label.into(),
        series: spec.series.into(),
        event_ticker: event_ticker.into(),
        market_ticker: market
            .get("ticker")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("market ticker missing"))?
            .into(),
        open_time_ms: event_open,
        close_time_ms: event_close,
        strike_type: market
            .get("strike_type")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .into(),
        floor: market.get("floor_strike").and_then(Value::as_f64),
        cap: market.get("cap_strike").and_then(Value::as_f64),
        rules_primary: market
            .get("rules_primary")
            .and_then(Value::as_str)
            .unwrap_or("")
            .into(),
    })
}

async fn get_json(client: &reqwest::Client, url: String) -> Result<(Value, u64)> {
    let start = wall_ms();
    let v = client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok((v, wall_ms().saturating_sub(start)))
}
fn latest_reference(root: &Value) -> Option<(u64, f64)> {
    root.pointer("/live_data/details/timeseries")?
        .as_array()?
        .iter()
        .filter_map(|p| Some((p.get("t")?.as_u64()?, p.get("v")?.as_f64()?)))
        .max_by_key(|x| x.0)
}
fn movement(h: &VecDeque<TimedPrice>, now: u64, window: u64, current: f64) -> Option<f64> {
    h.iter()
        .rev()
        .find(|p| p.at_ms <= now.saturating_sub(window))
        .map(|p| current - p.price)
}
fn ceil4(v: f64) -> f64 {
    (v * 10000.0).ceil() / 10000.0
}
fn taker_fee(price: f64) -> Option<f64> {
    if !(0.0..=1.0).contains(&price) {
        return None;
    }
    let raw = 0.07 * price * (1.0 - price);
    Some((ceil4(price + raw) - price).max(0.0))
}

fn shadow_decision(s: &mut DashboardState, cfg: &Config, id: &MarketIdentity) {
    s.shadow_signal = "NO TRADE".into();
    s.signal_reason = "waiting for complete, fresh market data".into();
    s.entry_price = None;
    s.fee_per_contract = None;
    s.net_roi_if_correct = None;
    s.decision_phase = if s.seconds_to_close > 60.0 {
        "WATCH"
    } else if s.seconds_to_close >= 1.0 {
        "FINAL WINDOW"
    } else {
        "LOCKOUT"
    }
    .into();
    let recent = s.coinbase_move_3s.unwrap_or(0.0).abs();
    let cushion = 5.0_f64.max(recent * 1.5);
    s.required_cushion = Some(cushion);
    s.flip_risk = if s.seconds_to_close > 60.0 {
        "HIGH"
    } else if s.rule_margin.is_some_and(|m| m.abs() >= cushion) {
        "LOW"
    } else {
        "HIGH"
    }
    .into();
    s.current_outcome = s
        .rule_margin
        .map(|m| if m >= 0.0 { "YES" } else { "NO" })
        .unwrap_or("UNKNOWN")
        .into();
    if s.market_status != "active" {
        s.signal_reason = "market is not active".into();
        return;
    }
    if s.seconds_to_close > 60.0 {
        s.signal_reason = format!(
            "{} contract is in WATCH; final 60-second settlement window has not started",
            s.horizon_label
        );
        return;
    }
    if s.seconds_to_close < 1.0 {
        s.signal_reason = "cutoff safety guard: under 1 second remains".into();
        return;
    }
    if s.reference_age_ms.unwrap_or(u64::MAX) > 2500 {
        s.signal_reason = "public BRTI view is stale".into();
        return;
    }
    if s.spread.unwrap_or(f64::INFINITY) > cfg.max_spread {
        s.signal_reason = "Kalshi spread exceeds safety limit".into();
        return;
    }
    let Some(margin) = s.rule_margin else {
        s.signal_reason = "unsupported or incomplete strike rule".into();
        return;
    };
    if margin.abs() < cushion {
        s.signal_reason = format!(
            "rule margin ${:.2} is below dynamic ${:.2} flip buffer",
            margin.abs(),
            cushion
        );
        return;
    }
    let candidate_yes = margin >= 0.0;
    let direction = yes_direction(id);
    let mom = s.coinbase_move_1s.unwrap_or(0.0) * direction;
    if direction != 0.0
        && ((candidate_yes && mom < -cushion / 2.0) || (!candidate_yes && mom > cushion / 2.0))
    {
        s.signal_reason = "Coinbase short-term move conflicts with the current rule outcome".into();
        return;
    }
    let price = if candidate_yes { s.yes_ask } else { s.no_ask };
    let Some(price) = price.filter(|p| *p > 0.0 && *p < 1.0) else {
        s.signal_reason = "no executable ask is available".into();
        return;
    };
    let Some(fee) = taker_fee(price) else { return };
    let cost = price + fee;
    let roi = (1.0 - cost) / cost;
    if roi < cfg.min_shadow_roi {
        s.signal_reason = format!(
            "net payout ROI {:.1}% is below {:.1}% minimum",
            roi * 100.0,
            cfg.min_shadow_roi * 100.0
        );
        return;
    }
    s.shadow_signal = if candidate_yes { "YES" } else { "NO" }.into();
    s.signal_reason = format!(
        "rule margin ${:.2}, {:.2}s to cutoff, freshness/spread/ROI checks passed",
        margin.abs(),
        s.seconds_to_close
    );
    s.entry_price = Some(price);
    s.fee_per_contract = Some(fee);
    s.net_roi_if_correct = Some(roi);
}

fn update_coinbase_action(s: &mut DashboardState, id: &MarketIdentity) {
    s.coinbase_action = "WAIT".into();
    s.coinbase_action_reason = "wait for Kalshi to close and publish the contract result".into();
    if s.seconds_to_close > 0.0 {
        return;
    }
    if !matches!(s.kalshi_result.as_str(), "YES" | "NO") {
        s.coinbase_action_reason = format!(
            "Kalshi is {} but the final YES/NO result is not published yet",
            s.market_status
        );
        return;
    }
    if id.series != "KXBTC15M" {
        s.coinbase_action = "OBSERVE".into();
        s.coinbase_action_reason = format!(
            "Kalshi result {} confirms the settlement rule, but this {} contract does not by itself prove BTC's next direction; collect post-close Coinbase response before using it as a directional strategy",
            s.kalshi_result, s.horizon_label
        );
        return;
    }
    let expected_up = s.kalshi_result == "YES";
    let m1 = s.coinbase_move_1s.unwrap_or(0.0);
    let m3 = s.coinbase_move_3s.unwrap_or(0.0);
    let confirms = if expected_up {
        m1 >= 0.0 && m3 >= 0.0
    } else {
        m1 <= 0.0 && m3 <= 0.0
    };
    if confirms {
        s.coinbase_action = if expected_up {
            "LONG BIAS"
        } else {
            "SHORT BIAS"
        }
        .into();
        s.coinbase_action_reason = format!(
            "Kalshi finalized {} and Coinbase 1s/3s movement currently confirms the same direction. Manual Coinbase action only; no order is submitted.",
            s.kalshi_result
        );
    } else {
        s.coinbase_action = "WAIT".into();
        s.coinbase_action_reason = format!(
            "Kalshi finalized {}, but Coinbase has not confirmed that direction on both 1s and 3s movement",
            s.kalshi_result
        );
    }
}

async fn poll_loop(shared: Arc<Shared>, cfg: Config) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(4))
        .user_agent("private-phase6-cockpit/0.2")
        .build()
        .expect("client");
    let mut active_profile = String::new();
    let mut identity: Option<MarketIdentity> = None;
    let mut cb_history = VecDeque::new();
    loop {
        let selected = shared.selected_profile.read().await.clone();
        if selected != active_profile {
            active_profile = selected.clone();
            identity = None;
            cb_history.clear();
            *shared.state.write().await = DashboardState {
                profile: selected,
                horizon_label: "loading".into(),
                shadow_signal: "NO TRADE".into(),
                signal_reason: "loading selected horizon".into(),
                live_trading: false,
                ..Default::default()
            };
        }
        let spec = profile_spec(&active_profile);
        let now = wall_ms();
        if identity
            .as_ref()
            .is_none_or(|m| m.close_time_ms + 30_000 <= now)
        {
            match discover(&client, spec).await {
                Ok(v) => identity = Some(v),
                Err(e) => {
                    shared.state.write().await.error = Some(e.to_string());
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
        }
        let Some(id) = identity.clone() else { continue };
        let market_url = format!("{KALSHI_BASE}/markets/{}", id.market_ticker);
        let ref_url = format!(
            "{KALSHI_BASE}/live_data/events/{}?range=15min",
            id.event_ticker
        );
        let ((cb, cb_rtt), (market_root, k_rtt), ref_root) = match tokio::try_join!(
            get_json(&client, COINBASE_TICKER.into()),
            get_json(&client, market_url),
            async { get_json(&client, ref_url).await.map(|x| x.0) }
        ) {
            Ok(v) => v,
            Err(e) => {
                shared.state.write().await.error = Some(e.to_string());
                sleep(Duration::from_millis(cfg.poll_ms)).await;
                continue;
            }
        };
        let received = wall_ms();
        let cb_price = money(&cb, "price");
        if let Some(p) = cb_price {
            cb_history.push_back(TimedPrice {
                at_ms: received,
                price: p,
            });
        }
        while cb_history
            .front()
            .is_some_and(|p| received.saturating_sub(p.at_ms) > 10000)
        {
            cb_history.pop_front();
        }
        let market = market_root.get("market").unwrap_or(&Value::Null);
        let reference = latest_reference(&ref_root);
        let margin = reference.and_then(|(_, v)| rule_margin(&id, v));
        let yes_bid = money(market, "yes_bid_dollars");
        let yes_ask = money(market, "yes_ask_dollars");
        let no_bid = money(market, "no_bid_dollars");
        let no_ask = money(market, "no_ask_dollars");
        let mut next = DashboardState {
            profile: id.profile.clone(),
            horizon_label: id.horizon_label.clone(),
            series_ticker: id.series.clone(),
            updated_ms: received,
            event_ticker: id.event_ticker.clone(),
            market_ticker: id.market_ticker.clone(),
            market_status: market
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .into(),
            open_time_ms: id.open_time_ms,
            close_time_ms: id.close_time_ms,
            contract_duration_secs: id.close_time_ms.saturating_sub(id.open_time_ms) / 1000,
            seconds_to_close: (id.close_time_ms as f64 - received as f64) / 1000.0,
            strike_type: id.strike_type.clone(),
            floor_strike: id.floor,
            cap_strike: id.cap,
            rule_label: rule_label(&id),
            rules_primary: id.rules_primary.clone(),
            coinbase_price: cb_price,
            coinbase_move_1s: cb_price.and_then(|p| movement(&cb_history, received, 1000, p)),
            coinbase_move_3s: cb_price.and_then(|p| movement(&cb_history, received, 3000, p)),
            coinbase_poll_rtt_ms: Some(cb_rtt),
            reference_value: reference.map(|x| x.1),
            reference_timestamp_ms: reference.map(|x| x.0),
            reference_age_ms: reference.map(|x| received.saturating_sub(x.0)),
            rule_margin: margin,
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            spread: match (yes_bid, yes_ask) {
                (Some(b), Some(a)) => Some((a - b).max(0.0)),
                _ => None,
            },
            kalshi_poll_rtt_ms: Some(k_rtt),
            kalshi_result: market
                .get("result")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_uppercase(),
            kalshi_expiration_value: money(market, "expiration_value"),
            post_close_elapsed_ms: (received >= id.close_time_ms)
                .then(|| received.saturating_sub(id.close_time_ms)),
            coinbase_action: String::new(),
            coinbase_action_reason: String::new(),
            transport: "Coinbase public REST + Kalshi public REST/BRTI view (read-only)".into(),
            live_trading: false,
            error: None,
            ..Default::default()
        };
        shadow_decision(&mut next, &cfg, &id);
        update_coinbase_action(&mut next, &id);
        *shared.state.write().await = next;
        sleep(Duration::from_millis(cfg.poll_ms)).await;
    }
}

fn query_param(target: &str, key: &str) -> Option<String> {
    let q = target.split_once('?')?.1;
    for pair in q.split('&') {
        let mut i = pair.splitn(2, '=');
        if i.next()? == key {
            return i.next().map(|v| v.to_string());
        }
    }
    None
}
async fn handle(mut socket: TcpStream, shared: Arc<Shared>) -> Result<()> {
    let mut buf = vec![0u8; 8192];
    let n = socket.read(&mut buf).await?;
    if n == 0 {
        return Ok(());
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let target = req
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("/");
    let path = target.split('?').next().unwrap_or(target);
    let (status, ctype, body) = if path == "/api/state" {
        (
            "200 OK",
            "application/json; charset=utf-8",
            serde_json::to_string(&*shared.state.read().await)?,
        )
    } else if path == "/api/select" {
        let p = query_param(target, "profile").unwrap_or_default();
        if valid_profile(&p) {
            *shared.selected_profile.write().await = p.clone();
            (
                "200 OK",
                "application/json; charset=utf-8",
                json!({"ok":true,"profile":p}).to_string(),
            )
        } else {
            (
                "400 Bad Request",
                "application/json; charset=utf-8",
                json!({"ok":false,"error":"profile must be 15m, 1h, or 24h"}).to_string(),
            )
        }
    } else if path == "/" || path == "/phase6/live" {
        ("200 OK", "text/html; charset=utf-8", HTML.into())
    } else {
        (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found".into(),
        )
    };
    let h=format!("HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
    socket.write_all(h.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await?;
    Ok(())
}

const HTML: &str = r#"<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><title>Private BTC Decision Cockpit</title><style>
:root{font-family:Inter,system-ui,sans-serif;background:#071018;color:#eef5f9}*{box-sizing:border-box}body{margin:0;background:radial-gradient(circle at top,#102737,#071018 48%);min-height:100vh}.wrap{max-width:1180px;margin:auto;padding:16px}.top{display:flex;justify-content:space-between;gap:12px;align-items:center}.badge{padding:7px 10px;border:1px solid #294454;border-radius:999px;font-size:12px;color:#a5bac6}.profiles{display:flex;gap:8px;flex-wrap:wrap;margin:12px 0}.profiles button{background:#0d1922;color:#b8cbd6;border:1px solid #294454;border-radius:10px;padding:10px 16px;font-weight:700}.profiles button.on{background:#18384a;color:#fff;border-color:#47778f}.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:14px}.card{background:#0d1922;border:1px solid #1d3443;border-radius:18px;padding:18px;box-shadow:0 12px 32px #0005;min-height:390px}.label{font-size:11px;text-transform:uppercase;letter-spacing:.12em;color:#7793a4}.big{font-size:30px;font-weight:850;margin-top:8px}.sub{font-size:13px;color:#a2b6c1;margin-top:6px;line-height:1.4}.metric{display:flex;justify-content:space-between;gap:12px;border-top:1px solid #17303f;padding:9px 0;font-size:13px}.metric:first-of-type{margin-top:14px}.signal{font-size:42px;font-weight:900;margin:22px 0 8px}.LONG{color:#55e38b}.SHORT{color:#ff7474}.WAIT,.OBSERVE{color:#f2c96f}.rule{font-size:12px;line-height:1.45;color:#9fb5c2;margin-top:12px;border-top:1px solid #17303f;padding-top:12px}.whale{margin-top:16px;padding-top:14px;border-top:1px solid #294454}.whalegrid{display:grid;grid-template-columns:1fr 1fr;gap:8px}.whale input,.whale select,.whale button{width:100%;background:#071018;color:#eef5f9;border:1px solid #294454;border-radius:9px;padding:9px}.whale button{grid-column:span 2;font-weight:800;background:#18384a}.whalestatus{font-size:16px;font-weight:800;margin-top:10px}.warn{margin-top:12px;padding:11px;border-radius:10px;background:#231d0d;color:#f6d987}.foot{margin-top:12px;font-size:11px;color:#6f8999}.err{color:#ff8f8f}@media(max-width:850px){.grid{grid-template-columns:1fr}.card{min-height:0}.top{flex-direction:column;align-items:flex-start}.signal{font-size:36px}}</style></head><body><div class='wrap'><div class='top'><div><div class='label'>PRIVATE · PHASE 6</div><h1>Kalshi → Coinbase Timing Cockpit</h1></div><div class='badge'>MANUAL COINBASE ACTION · LIVE ORDERS OFF</div></div><div class='profiles'><button data-p='15m'>15 MIN</button><button data-p='1h'>1 HOUR</button><button data-p='24h'>DAILY / ~24H</button></div><div id='root' class='grid'></div><div class='warn'>Logic: do nothing on Coinbase until the selected live Kalshi contract has actually closed and published its result. Whale Confirmation is user-supplied from a public or authorized source and never inferred from anonymous order-book size. It is scored only if saved before that contract closes.</div><div class='foot' id='foot'></div></div><script>
let profile=localStorage.getItem('p6_profile')||'15m';
const money=v=>v==null?'—':'$'+Number(v).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
const pct=v=>v==null?'—':(Number(v)*100).toFixed(1)+'%'; const ms=v=>v==null?'—':v+' ms';
const row=(a,b)=>`<div class='metric'><span>${a}</span><strong>${b}</strong></div>`;
const loadJSON=(k,d)=>{try{return JSON.parse(localStorage.getItem(k)||JSON.stringify(d))}catch{return d}};
const saveJSON=(k,v)=>localStorage.setItem(k,JSON.stringify(v));
let whaleSignals=loadJSON('p6_whale_signals',{}); let whaleHistory=loadJSON('p6_whale_history',[]);
function scoreWhale(d){
  const w=whaleSignals[d.market_ticker];
  if(w && ['YES','NO'].includes(d.kalshi_result) && w.setAt < d.close_time_ms && !whaleHistory.some(x=>x.market===d.market_ticker)){
    whaleHistory.push({market:d.market_ticker,label:w.label,source:w.source,side:w.side,result:d.kalshi_result,correct:w.side===d.kalshi_result,setAt:w.setAt,settledAt:Date.now()});
    whaleHistory=whaleHistory.slice(-100); saveJSON('p6_whale_history',whaleHistory);
  }
}
function whaleStats(){const n=whaleHistory.length,w=whaleHistory.filter(x=>x.correct).length;return {n,w,rate:n?w/n:null,label:n<10?'INSUFFICIENT HISTORY':`${w}/${n} correct · ${(w/n*100).toFixed(1)}%`}}
function whaleState(d){const w=whaleSignals[d.market_ticker];if(!w)return {text:'UNKNOWN',detail:'No tracked participant signal saved for this contract.'};if(['YES','NO'].includes(d.kalshi_result))return {text:w.side===d.kalshi_result?'AGREED WITH RESULT':'DISAGREED WITH RESULT',detail:`${w.label||'Tracked participant'} was ${w.side} · source ${w.source}.`};return {text:`TRACKING ${w.side}`,detail:`${w.label||'Tracked participant'} · ${w.source} · saved before close.`}}
async function choose(p){profile=p;localStorage.setItem('p6_profile',p);await fetch('/api/select?profile='+p,{cache:'no-store'});refresh()}
document.querySelectorAll('[data-p]').forEach(b=>b.onclick=()=>choose(b.dataset.p));
function whaleEditor(d){const w=whaleSignals[d.market_ticker]||{};const locked=(d.seconds_to_close||0)<=0;return `<div class='whale'><div class='label'>WHALE CONFIRMATION · USER-SUPPLIED</div><div class='whalegrid'><input id='wlabel' placeholder='participant label' value='${(w.label||'').replaceAll("'",'&#39;')}' ${locked?'disabled':''}><select id='wsource' ${locked?'disabled':''}><option ${w.source==='PUBLIC'?'selected':''}>PUBLIC</option><option ${w.source==='AUTHORIZED'?'selected':''}>AUTHORIZED</option></select><select id='wside' ${locked?'disabled':''}><option value=''>UNKNOWN</option><option ${w.side==='YES'?'selected':''}>YES</option><option ${w.side==='NO'?'selected':''}>NO</option></select><button id='wsave' ${locked?'disabled':''}>SAVE FOR THIS CONTRACT</button></div><div class='sub'>Identity/side is not inferred by the app. Save only a position you actually know from a public or authorized source before close.</div></div>`}
async function refresh(){try{
  let d=await fetch('/api/state',{cache:'no-store'}).then(r=>r.json()); scoreWhale(d);
  document.querySelectorAll('[data-p]').forEach(b=>b.classList.toggle('on',b.dataset.p===d.profile));
  let a=d.coinbase_action||'WAIT',cls=a.includes('LONG')?'LONG':a.includes('SHORT')?'SHORT':a==='OBSERVE'?'OBSERVE':'WAIT';
  let ws=whaleState(d),stats=whaleStats();
  document.getElementById('root').innerHTML=
  `<div class='card'><div class='label'>1 · KALSHI — WAIT FOR DONE</div><div class='big'>${d.kalshi_result||d.market_status||'—'}</div><div class='sub'>${d.horizon_label||''} · ${d.rule_label||''}</div>${row('status',d.market_status||'—')}${row('seconds to close',Number(d.seconds_to_close||0).toFixed(1))}${row('YES bid / ask',`${pct(d.yes_bid)} / ${pct(d.yes_ask)}`)}${row('NO bid / ask',`${pct(d.no_bid)} / ${pct(d.no_ask)}`)}${row('opened',d.open_time_ms?new Date(d.open_time_ms).toLocaleString():'—')}${row('closes',d.close_time_ms?new Date(d.close_time_ms).toLocaleString():'—')}${row('post-close elapsed',d.post_close_elapsed_ms==null?'—':ms(d.post_close_elapsed_ms))}${row('final value',money(d.kalshi_expiration_value))}<div class='rule'>${d.rules_primary||'—'}</div></div>`+
  `<div class='card'><div class='label'>2 · COINBASE — LIVE AFTER CLOSE</div><div class='big'>${money(d.coinbase_price)}</div><div class='sub'>BTC-USD continues trading while Kalshi transitions through close / determine / finalize.</div>${row('1s move',money(d.coinbase_move_1s))}${row('3s move',money(d.coinbase_move_3s))}${row('BRTI reference',money(d.reference_value))}${row('rule margin at latest reference',money(d.rule_margin))}${row('Coinbase poll RTT',ms(d.coinbase_poll_rtt_ms))}${row('Kalshi poll RTT',ms(d.kalshi_poll_rtt_ms))}</div>`+
  `<div class='card'><div class='label'>3 · WHAT TO DO ON COINBASE</div><div class='signal ${cls}'>${a}</div><div class='sub'>${d.coinbase_action_reason||''}</div>${row('Kalshi result',d.kalshi_result||'NOT YET')}${row('Kalshi status',d.market_status||'—')}${row('Coinbase 1s',money(d.coinbase_move_1s))}${row('Coinbase 3s',money(d.coinbase_move_3s))}<div class='whale'><div class='label'>WHALE CONFIRMATION</div><div class='whalestatus'>${ws.text}</div><div class='sub'>${ws.detail}</div>${row('tracked history',stats.label)}${row('samples',String(stats.n))}</div>${whaleEditor(d)}${row('automatic orders','OFF')}</div>`;
  const save=document.getElementById('wsave'); if(save)save.onclick=()=>{const side=document.getElementById('wside').value;const source=document.getElementById('wsource').value;const label=document.getElementById('wlabel').value.trim();if(!['YES','NO'].includes(side))return;if((d.seconds_to_close||0)<=0)return;whaleSignals[d.market_ticker]={side,source,label,setAt:Date.now()};saveJSON('p6_whale_signals',whaleSignals);refresh()};
  document.getElementById('foot').innerHTML=`${d.series_ticker||''} · ${d.event_ticker||''} · ${d.market_ticker||''} · ${d.transport||''}${d.error?` · <span class='err'>${d.error}</span>`:''}`;
}catch(e){document.getElementById('foot').textContent='dashboard update failed: '+e}}
choose(profile);setInterval(refresh,500);
</script></body></html>"#;

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::from_env().context("dashboard configuration")?;
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .compact()
        .init();
    let initial = if valid_profile(&cfg.default_profile) {
        cfg.default_profile.clone()
    } else {
        "15m".into()
    };
    let shared = Arc::new(Shared {
        state: RwLock::new(DashboardState {
            profile: initial.clone(),
            shadow_signal: "NO TRADE".into(),
            signal_reason: "starting feeds".into(),
            live_trading: false,
            ..Default::default()
        }),
        selected_profile: RwLock::new(initial),
    });
    tokio::spawn(poll_loop(Arc::clone(&shared), cfg.clone()));
    let listener = TcpListener::bind(&cfg.bind)
        .await
        .with_context(|| format!("bind {}", cfg.bind))?;
    info!(bind=%cfg.bind,"private multi-horizon Phase 6 cockpit ready; live trading disabled");
    loop {
        let (socket, _) = listener.accept().await?;
        let s = Arc::clone(&shared);
        tokio::spawn(async move {
            if let Err(e) = handle(socket, s).await {
                warn!("http connection failed: {e}")
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn profile_contracts_are_supported() {
        assert!(valid_profile("15m") && valid_profile("1h") && valid_profile("24h"));
        assert!(!valid_profile("1d"));
    }
    #[test]
    fn greater_margin_changes_sign_at_strike() {
        let i = MarketIdentity {
            profile: "".into(),
            horizon_label: "".into(),
            series: "".into(),
            event_ticker: "".into(),
            market_ticker: "".into(),
            open_time_ms: 0,
            close_time_ms: 0,
            strike_type: "greater".into(),
            floor: Some(100.0),
            cap: None,
            rules_primary: "".into(),
        };
        assert_eq!(rule_margin(&i, 110.0), Some(10.0));
        assert_eq!(rule_margin(&i, 90.0), Some(-10.0));
    }
    #[test]
    fn between_margin_is_positive_inside_negative_outside() {
        let i = MarketIdentity {
            profile: "".into(),
            horizon_label: "".into(),
            series: "".into(),
            event_ticker: "".into(),
            market_ticker: "".into(),
            open_time_ms: 0,
            close_time_ms: 0,
            strike_type: "between".into(),
            floor: Some(100.0),
            cap: Some(110.0),
            rules_primary: "".into(),
        };
        assert_eq!(rule_margin(&i, 105.0), Some(5.0));
        assert_eq!(rule_margin(&i, 115.0), Some(-5.0));
    }
    #[test]
    fn fee_matches_current_centicent_rounding() {
        assert!((taker_fee(0.10).unwrap() - 0.0063).abs() < 1e-12);
    }
}