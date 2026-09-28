use crate::wire::{parse_level, RestSnapshot};
use core_types::{book::BookLevel, error::BotError};
use tracing::{debug, warn};

pub struct ParsedSnapshot {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub last_update_id: u64,
}

pub async fn fetch_snapshot(
    client: &reqwest::Client,
    symbol: &str,
    limit: u32,
) -> Result<ParsedSnapshot, BotError> {
    let url = format!(
        "https://data-api.binance.vision/api/v3/depth?symbol={}&limit={}",
        symbol.to_uppercase(),
        limit
    );
    debug!("fetching Binance snapshot: {}", url);
    let resp = client
        .get(&url)
        .send()
        .await
        .map_err(|e| BotError::Http(e.to_string()))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        warn!("snapshot HTTP error {}: {}", status, body);
        return Err(BotError::Http(format!("HTTP {}: {}", status, body)));
    }
    let raw: RestSnapshot = resp
        .json()
        .await
        .map_err(|e| BotError::Json(e.to_string()))?;
    parse_snapshot(raw)
}

pub fn parse_snapshot(raw: RestSnapshot) -> Result<ParsedSnapshot, BotError> {
    let parse = |pair: &[String; 2]| -> Result<BookLevel, BotError> {
        let (price, qty) = parse_level(pair).ok_or_else(|| BotError::MalformedMessage {
            reason: format!("invalid Binance snapshot level: {pair:?}"),
        })?;
        Ok(BookLevel::new(price, qty))
    };

    let bids = raw
        .bids
        .iter()
        .map(parse)
        .collect::<Result<Vec<_>, BotError>>()?;
    let asks = raw
        .asks
        .iter()
        .map(parse)
        .collect::<Result<Vec<_>, BotError>>()?;

    Ok(ParsedSnapshot {
        bids,
        asks,
        last_update_id: raw.last_update_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_raw(last_update_id: u64) -> RestSnapshot {
        RestSnapshot {
            last_update_id,
            bids: vec![
                ["0.65".to_string(), "100.0".to_string()],
                ["0.64".to_string(), "200.0".to_string()],
            ],
            asks: vec![["0.66".to_string(), "150.0".to_string()]],
        }
    }

    #[test]
    fn parse_snapshot_levels() {
        let snap = parse_snapshot(make_raw(5000)).unwrap();
        assert_eq!(snap.last_update_id, 5000);
        assert_eq!(snap.bids.len(), 2);
        assert_eq!(snap.asks.len(), 1);
    }

    #[test]
    fn parse_snapshot_rejects_malformed() {
        let raw = RestSnapshot {
            last_update_id: 1,
            bids: vec![
                ["bad".to_string(), "100.0".to_string()],
                ["0.64".to_string(), "200.0".to_string()],
            ],
            asks: vec![],
        };
        assert!(matches!(
            parse_snapshot(raw),
            Err(BotError::MalformedMessage { .. })
        ));
    }
}
