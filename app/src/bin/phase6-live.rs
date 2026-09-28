use anyhow::{anyhow, Context, Result};
use chrono::DateTime;
use serde::Serialize;
use serde_json::Value;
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
const SERIES: &str = "KXBTC15M";

#[derive(Debug, Clone)]
struct Config {
    bind: String,
    poll_ms: u64,
    min_shadow_roi: f64,
    max_spread: f64,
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
        })
    }
}

#[derive(Debug, Clone, Serialize, Default)]
struct DashboardState {
    updated_ms: u64,
    event_ticker: String,
    market_ticker: String,
    market_status: String,
    close_time_ms: u64,
    seconds_to_close: f64,
    target: f64,
    coinbase_price: Option<f64>,
    coinbase_move_1s: Option<f64>,
    coinbase_move_3s: Option<f64>,
    coinbase_age_ms: Option<u64>,
    reference_value: Option<f64>,
    reference_timestamp_ms: Option<u64>,
    reference_age_ms: Option<u64>,
    reference_distance: Option<f64>,
    yes_bid: Option<f64>,
    yes_ask: Option<f64>,
    no_bid: Option<f64>,
    no_ask: Option<f64>,
    spread: Option<f64>,
    kalshi_poll_rtt_ms: Option<u64>,
    coinbase_poll_rtt_ms: Option<u64>,
    shadow_signal: String,
    signal_reason: String,
    entry_price: Option<f64>,
    fee_per_contract: Option<f64>,
    net_roi_if_correct: Option<f64>,
    transport: String,
    live_trading: bool,
    error: Option<String>,
}

#[derive(Debug, Clone)]
struct MarketIdentity {
    event_ticker: String,
    market_ticker: String,
    close_time_ms: u64,
    target: f64,
}

#[derive(Debug, Clone)]
struct TimedPrice {
    at_ms: u64,
    price: f64,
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

async fn discover(client: &reqwest::Client) -> Result<MarketIdentity> {
    let url = format!(
        "{KALSHI_BASE}/events?series_ticker={SERIES}&status=open&with_nested_markets=true&limit=50"
    );
    let root: Value = client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let now = wall_ms();
    let mut best: Option<MarketIdentity> = None;
    for event in root
        .get("events")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("events array missing"))?
    {
        let event_ticker = event
            .get("event_ticker")
            .and_then(Value::as_str)
            .unwrap_or_default();
        for market in event
            .get("markets")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if market.get("status").and_then(Value::as_str) != Some("active") {
                continue;
            }
            let Some(close) = market
                .get("close_time")
                .and_then(Value::as_str)
                .and_then(parse_time_ms)
            else {
                continue;
            };
            if close <= now {
                continue;
            }
            let Some(ticker) = market.get("ticker").and_then(Value::as_str) else {
                continue;
            };
            let Some(target) = market.get("floor_strike").and_then(Value::as_f64) else {
                continue;
            };
            let candidate = MarketIdentity {
                event_ticker: event_ticker.to_string(),
                market_ticker: ticker.to_string(),
                close_time_ms: close,
                target,
            };
            if best.as_ref().is_none_or(|x| close < x.close_time_ms) {
                best = Some(candidate);
            }
        }
    }
    best.ok_or_else(|| anyhow!("no active KXBTC15M contract found"))
}

async fn get_json(client: &reqwest::Client, url: String) -> Result<(Value, u64)> {
    let start = wall_ms();
    let value = client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok((value, wall_ms().saturating_sub(start)))
}

fn latest_reference(root: &Value) -> Option<(u64, f64)> {
    root.pointer("/live_data/details/timeseries")?
        .as_array()?
        .iter()
        .filter_map(|p| Some((p.get("t")?.as_u64()?, p.get("v")?.as_f64()?)))
        .max_by_key(|(t, _)| *t)
}

fn movement(
    history: &VecDeque<TimedPrice>,
    now_ms: u64,
    window_ms: u64,
    current: f64,
) -> Option<f64> {
    history
        .iter()
        .rev()
        .find(|p| p.at_ms <= now_ms.saturating_sub(window_ms))
        .map(|p| current - p.price)
}

fn ceil_4(v: f64) -> f64 {
    (v * 10_000.0).ceil() / 10_000.0
}

fn taker_fee(price: f64) -> Option<f64> {
    if !(0.0..=1.0).contains(&price) {
        return None;
    }
    let raw = 0.07 * price * (1.0 - price);
    Some((ceil_4(price + raw) - price).max(0.0))
}

fn shadow_decision(s: &mut DashboardState, cfg: &Config) {
    s.shadow_signal = "NO TRADE".into();
    s.signal_reason = "waiting for complete, fresh market data".into();
    s.entry_price = None;
    s.fee_per_contract = None;
    s.net_roi_if_correct = None;

    if s.market_status != "active" {
        s.signal_reason = "market is not active".into();
        return;
    }
    if !(0.0..=60.0).contains(&s.seconds_to_close) {
        s.signal_reason = "signal engine only acts inside the final 60 seconds".into();
        return;
    }
    if s.seconds_to_close < 1.0 {
        s.signal_reason = "cutoff safety guard: under 1 second remains".into();
        return;
    }
    if s.coinbase_age_ms.unwrap_or(u64::MAX) > 1_500 {
        s.signal_reason = "Coinbase data is stale".into();
        return;
    }
    if s.reference_age_ms.unwrap_or(u64::MAX) > 2_500 {
        s.signal_reason = "reference index is stale".into();
        return;
    }
    if s.spread.unwrap_or(f64::INFINITY) > cfg.max_spread {
        s.signal_reason = "Kalshi spread exceeds safety limit".into();
        return;
    }

    let Some(distance) = s.reference_distance else {
        return;
    };
    let candidate_yes = distance >= 0.0;
    let recent_move = s.coinbase_move_3s.unwrap_or(0.0).abs();
    let required_cushion = 5.0_f64.max(recent_move * 1.5);
    if distance.abs() < required_cushion {
        s.signal_reason = format!(
            "settlement cushion ${:.2} is below dynamic ${:.2} safety buffer",
            distance.abs(),
            required_cushion
        );
        return;
    }

    let momentum = s.coinbase_move_1s.unwrap_or(0.0);
    if (candidate_yes && momentum < -required_cushion / 2.0)
        || (!candidate_yes && momentum > required_cushion / 2.0)
    {
        s.signal_reason = "Coinbase short-term move conflicts with settlement direction".into();
        return;
    }

    let price = if candidate_yes { s.yes_ask } else { s.no_ask };
    let Some(price) = price.filter(|p| *p > 0.0 && *p < 1.0) else {
        s.signal_reason = "no executable ask is available".into();
        return;
    };
    let Some(fee) = taker_fee(price) else {
        return;
    };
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
        "reference is ${:.2} {} target with {:.2}s left; data checks passed",
        distance.abs(),
        if candidate_yes { "above" } else { "below" },
        s.seconds_to_close
    );
    s.entry_price = Some(price);
    s.fee_per_contract = Some(fee);
    s.net_roi_if_correct = Some(roi);
}

async fn poll_loop(state: Arc<RwLock<DashboardState>>, cfg: Config) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .user_agent("private-phase6-live/0.1")
        .build()
        .expect("client");
    let mut identity: Option<MarketIdentity> = None;
    let mut cb_history: VecDeque<TimedPrice> = VecDeque::new();
    loop {
        let now = wall_ms();
        if identity
            .as_ref()
            .is_none_or(|m| m.close_time_ms + 2_000 <= now)
        {
            match discover(&client).await {
                Ok(v) => identity = Some(v),
                Err(e) => {
                    state.write().await.error = Some(e.to_string());
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
        }
        let Some(id) = identity.clone() else {
            continue;
        };
        let market_url = format!("{KALSHI_BASE}/markets/{}", id.market_ticker);
        let ref_url = format!(
            "{KALSHI_BASE}/live_data/events/{}?range=15min",
            id.event_ticker
        );
        let ((cb, cb_rtt), (market_root, k_rtt), ref_root) = match tokio::try_join!(
            get_json(&client, COINBASE_TICKER.to_string()),
            get_json(&client, market_url),
            async { get_json(&client, ref_url).await.map(|x| x.0) }
        ) {
            Ok(v) => v,
            Err(e) => {
                state.write().await.error = Some(e.to_string());
                sleep(Duration::from_millis(cfg.poll_ms)).await;
                continue;
            }
        };

        let received = wall_ms();
        let cb_price = money(&cb, "price");
        if let Some(price) = cb_price {
            cb_history.push_back(TimedPrice {
                at_ms: received,
                price,
            });
        }
        while cb_history
            .front()
            .is_some_and(|x| received.saturating_sub(x.at_ms) > 10_000)
        {
            cb_history.pop_front();
        }
        let market = market_root.get("market").unwrap_or(&Value::Null);
        let reference = latest_reference(&ref_root);
        let mut next = DashboardState {
            updated_ms: received,
            event_ticker: id.event_ticker.clone(),
            market_ticker: id.market_ticker.clone(),
            market_status: market
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string(),
            close_time_ms: id.close_time_ms,
            seconds_to_close: (id.close_time_ms as f64 - received as f64) / 1000.0,
            target: id.target,
            coinbase_price: cb_price,
            coinbase_move_1s: cb_price.and_then(|p| movement(&cb_history, received, 1_000, p)),
            coinbase_move_3s: cb_price.and_then(|p| movement(&cb_history, received, 3_000, p)),
            coinbase_age_ms: Some(cb_rtt),
            reference_value: reference.map(|x| x.1),
            reference_timestamp_ms: reference.map(|x| x.0),
            reference_age_ms: reference.map(|x| received.saturating_sub(x.0)),
            reference_distance: reference.map(|x| x.1 - id.target),
            yes_bid: money(market, "yes_bid_dollars"),
            yes_ask: money(market, "yes_ask_dollars"),
            no_bid: money(market, "no_bid_dollars"),
            no_ask: money(market, "no_ask_dollars"),
            spread: match (
                money(market, "yes_bid_dollars"),
                money(market, "yes_ask_dollars"),
            ) {
                (Some(b), Some(a)) => Some((a - b).max(0.0)),
                _ => None,
            },
            kalshi_poll_rtt_ms: Some(k_rtt),
            coinbase_poll_rtt_ms: Some(cb_rtt),
            transport: "Coinbase REST + Kalshi public REST (read-only)".into(),
            live_trading: false,
            error: None,
            ..Default::default()
        };
        shadow_decision(&mut next, &cfg);
        *state.write().await = next;
        sleep(Duration::from_millis(cfg.poll_ms)).await;
    }
}

async fn handle(mut socket: TcpStream, state: Arc<RwLock<DashboardState>>) -> Result<()> {
    let mut buf = vec![0_u8; 8192];
    let n = socket.read(&mut buf).await?;
    if n == 0 {
        return Ok(());
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let path = req
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("/");
    let (status, content_type, body) = if path == "/api/state" {
        (
            "200 OK",
            "application/json; charset=utf-8",
            serde_json::to_string(&*state.read().await)?,
        )
    } else if path == "/" || path == "/phase6/live" {
        ("200 OK", "text/html; charset=utf-8", HTML.to_string())
    } else {
        (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found".into(),
        )
    };
    let headers = format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    socket.write_all(headers.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await?;
    Ok(())
}

const HTML: &str = r#"<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><title>Phase 6 Live</title><style>
:root{font-family:Inter,system-ui,sans-serif;background:#071018;color:#eaf2f8}*{box-sizing:border-box}body{margin:0;background:radial-gradient(circle at top,#102535 0,#071018 45%);min-height:100vh}.wrap{max-width:1100px;margin:auto;padding:18px}.top{display:flex;justify-content:space-between;gap:12px;align-items:center}.badge{padding:7px 10px;border:1px solid #2b4657;border-radius:999px;font-size:12px;color:#9fb5c2}.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-top:14px}.card{background:#0d1922;border:1px solid #1d3443;border-radius:16px;padding:16px;box-shadow:0 12px 32px #0005}.label{font-size:12px;text-transform:uppercase;letter-spacing:.12em;color:#7793a4}.big{font-size:30px;font-weight:800;margin-top:7px}.sub{font-size:13px;color:#9fb5c2;margin-top:5px}.decision{grid-column:span 3;text-align:center;padding:22px}.signal{font-size:54px;font-weight:900;letter-spacing:.04em}.YES{color:#55e38b}.NO{color:#ff7070}.NOTRADE{color:#f6c768}.metric{display:flex;justify-content:space-between;border-top:1px solid #17303f;padding:9px 0;font-size:13px}.metric:first-of-type{margin-top:12px}.foot{margin-top:13px;font-size:12px;color:#6f8999}.warn{margin-top:12px;padding:11px;border-radius:10px;background:#231d0d;color:#f6d987}.err{color:#ff8f8f}@media(max-width:760px){.grid{grid-template-columns:1fr}.decision{grid-column:span 1}.signal{font-size:42px}.top{align-items:flex-start;flex-direction:column}}</style></head><body><div class='wrap'><div class='top'><div><div class='label'>PRIVATE · PHASE 6</div><h1>BTC 15-Min Decision Cockpit</h1></div><div class='badge'>READ ONLY · LIVE ORDERS OFF</div></div><div id='root' class='grid'></div><div class='warn'>Experimental shadow decision support only. A YES/NO signal is not a guarantee; it appears only when the configured data, spread, timing, settlement-cushion and ROI checks pass.</div><div class='foot' id='foot'></div></div><script>
const money=v=>v==null?'—':'$'+Number(v).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
const pct=v=>v==null?'—':(Number(v)*100).toFixed(1)+'%'; const ms=v=>v==null?'—':v+' ms';
function card(label,big,sub,rows=''){return `<div class='card'><div class='label'>${label}</div><div class='big'>${big}</div><div class='sub'>${sub}</div>${rows}</div>`}
function row(a,b){return `<div class='metric'><span>${a}</span><strong>${b}</strong></div>`}
async function refresh(){try{const d=await fetch('/api/state',{cache:'no-store'}).then(r=>r.json()); const sig=d.shadow_signal||'NO TRADE'; const cls=sig==='YES'?'YES':sig==='NO'?'NO':'NOTRADE'; document.getElementById('root').innerHTML=
card('Coinbase BTC-USD',money(d.coinbase_price),`1s ${money(d.coinbase_move_1s)} · 3s ${money(d.coinbase_move_3s)}`,row('poll RTT',ms(d.coinbase_poll_rtt_ms))+row('age guard',ms(d.coinbase_age_ms)))+
card('Settlement reference',money(d.reference_value),`${money(d.reference_distance)} vs target`,row('target',money(d.target))+row('reference age',ms(d.reference_age_ms)))+
card('Kalshi KXBTC15M',`${d.yes_bid==null?'—':pct(d.yes_bid)} / ${d.yes_ask==null?'—':pct(d.yes_ask)}`,'YES bid / ask',row('NO bid / ask',`${pct(d.no_bid)} / ${pct(d.no_ask)}`)+row('spread',pct(d.spread))+row('poll RTT',ms(d.kalshi_poll_rtt_ms)))+
`<div class='card decision'><div class='label'>SHADOW DECISION · ${Math.max(0,d.seconds_to_close||0).toFixed(2)}s TO CUTOFF</div><div class='signal ${cls}'>${sig}</div><div class='sub'>${d.signal_reason||''}</div>${row('entry ask',pct(d.entry_price))}${row('modeled fee / contract',money(d.fee_per_contract))}${row('net ROI if outcome is correct',pct(d.net_roi_if_correct))}</div>`;
document.getElementById('foot').innerHTML=`${d.event_ticker||''} · ${d.market_ticker||''} · ${d.transport||''}${d.error?` · <span class='err'>${d.error}</span>`:''}`;}catch(e){document.getElementById('foot').textContent='dashboard update failed: '+e}}
refresh();setInterval(refresh,500);</script></body></html>"#;

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::from_env().context("dashboard configuration")?;
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .compact()
        .init();
    let state = Arc::new(RwLock::new(DashboardState {
        transport: "starting".into(),
        shadow_signal: "NO TRADE".into(),
        signal_reason: "starting feeds".into(),
        live_trading: false,
        ..Default::default()
    }));
    tokio::spawn(poll_loop(Arc::clone(&state), cfg.clone()));
    let listener = TcpListener::bind(&cfg.bind)
        .await
        .with_context(|| format!("bind {}", cfg.bind))?;
    info!(bind=%cfg.bind, "private Phase 6 dashboard ready; live trading disabled");
    loop {
        let (socket, _) = listener.accept().await?;
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(e) = handle(socket, state).await {
                warn!("http connection failed: {e}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fee_rounds_position_plus_fee_to_centicent() {
        let fee = taker_fee(0.10).unwrap();
        assert!((fee - 0.0063).abs() < 1e-12);
    }
    #[test]
    fn fail_closed_outside_final_minute() {
        let cfg = Config {
            bind: String::new(),
            poll_ms: 500,
            min_shadow_roi: 0.03,
            max_spread: 0.03,
        };
        let mut s = DashboardState {
            market_status: "active".into(),
            seconds_to_close: 61.0,
            ..Default::default()
        };
        shadow_decision(&mut s, &cfg);
        assert_eq!(s.shadow_signal, "NO TRADE");
    }
}