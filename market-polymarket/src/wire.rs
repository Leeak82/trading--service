use core_types::{
    error::BotError,
    numeric::{Price, Qty},
    order::Side,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct SubscribeMsg {
    pub assets_ids: Vec<String>,
    #[serde(rename = "type")]
    pub msg_type: String,
    pub custom_feature_enabled: bool,
}

impl SubscribeMsg {
    pub fn market_channel(token_id: &str) -> Self {
        Self {
            assets_ids: vec![token_id.to_string()],
            msg_type: "market".to_string(),
            custom_feature_enabled: true,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct BookEvent {
    pub market: String,
    pub asset_id: String,
    pub bids: Vec<WireLevel>,
    pub asks: Vec<WireLevel>,
    pub timestamp: Option<String>,
    pub hash: Option<String>,
    pub tick_size: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct WireLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Deserialize)]
pub struct PriceChangeEvent {
    pub market: String,
    pub price_changes: Vec<PriceChange>,
    pub timestamp: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PriceChange {
    pub asset_id: String,
    pub side: String,
    pub price: String,
    pub size: String,
    pub best_bid: Option<String>,
    pub best_ask: Option<String>,
    pub hash: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TradeEvent {
    pub market: String,
    pub asset_id: String,
    pub price: String,
    pub size: Option<String>,
    pub fee_rate_bps: Option<String>,
    pub side: String,
    pub timestamp: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct BestBidAskEvent {
    pub market: String,
    pub asset_id: String,
    pub best_bid: Option<String>,
    pub best_ask: Option<String>,
    pub spread: Option<String>,
    pub timestamp: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OrderEvent {
    pub id: String,
    pub market: String,
    pub asset_id: String,
    pub side: String,
    pub original_size: String,
    pub size_matched: String,
    pub price: String,
    pub status: String,
    pub timestamp: Option<String>,
}
#[derive(Debug, Deserialize, Clone)]
pub struct MakerOrderWire {
    pub order_id: String,
    pub owner: String,
    pub maker_address: String,
    pub asset_id: String,
    pub matched_amount: String,
    pub price: String,
    pub fee_rate_bps: Option<String>,
    pub side: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct FillEventWire {
    pub id: String,
    pub taker_order_id: String,
    #[serde(alias = "condition_id")]
    pub market: String,
    #[serde(alias = "token_id")]
    pub asset_id: String,
    pub side: String,
    pub price: String,
    pub size: String,
    pub fee_rate_bps: Option<String>,
    #[serde(default)]
    pub status: String,
    pub trader_side: Option<String>,
    pub timestamp: Option<String>,
    pub match_time: Option<String>,
    pub last_update: Option<String>,
    #[serde(default)]
    pub maker_orders: Vec<MakerOrderWire>,
}

pub fn parse_price(s: &str) -> Result<Price, BotError> {
    s.parse::<Price>()
        .map_err(|e| BotError::MalformedMessage { reason: e })
}

pub fn parse_qty(s: &str) -> Result<Qty, BotError> {
    s.parse::<Qty>()
        .map_err(|e| BotError::MalformedMessage { reason: e })
}

pub fn parse_side(s: &str) -> Result<Side, BotError> {
    match s.to_uppercase().as_str() {
        "BUY" => Ok(Side::Bid),
        "SELL" => Ok(Side::Ask),
        other => Err(BotError::MalformedMessage {
            reason: format!("unknown side: {other}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_market_subscribe_shape() {
        let msg = SubscribeMsg::market_channel("token1");
        let value = serde_json::to_value(msg).unwrap();
        assert_eq!(value["type"], "market");
        assert_eq!(value["assets_ids"][0], "token1");
        assert_eq!(value["custom_feature_enabled"], true);
        assert!(value.get("channel").is_none());
    }

    #[test]
    fn test_parse_book_event() {
        let raw = r#"{"event_type":"book","market":"0xabc","asset_id":"t1","bids":[{"price":"0.65","size":"100"}],"asks":[{"price":"0.66","size":"150"}]}"#;
        let ev: BookEvent = serde_json::from_str(raw).unwrap();
        assert_eq!(ev.bids.len(), 1);
    }

    #[test]
    fn test_parse_price_change_array() {
        let raw = r#"{"event_type":"price_change","market":"0xabc","price_changes":[{"asset_id":"t1","price":"0.65","size":"100","side":"BUY","best_bid":"0.65","best_ask":"0.66"}],"timestamp":"1"}"#;
        let ev: PriceChangeEvent = serde_json::from_str(raw).unwrap();
        assert_eq!(ev.price_changes.len(), 1);
        assert_eq!(ev.price_changes[0].asset_id, "t1");
    }
    #[test]
    fn test_parse_user_trade_wire_shape() {
        let raw = r#"{"event_type":"trade","id":"trade-1","taker_order_id":"order-1","market":"0xabc","asset_id":"t1","side":"BUY","size":"10","fee_rate_bps":"0","price":"0.52","status":"MATCHED","trader_side":"TAKER","timestamp":"1782753357257","maker_orders":[]}"#;
        let ev: FillEventWire = serde_json::from_str(raw).unwrap();
        assert_eq!(ev.id, "trade-1");
        assert_eq!(ev.taker_order_id, "order-1");
        assert_eq!(ev.trader_side.as_deref(), Some("TAKER"));
    }

    #[test]
    fn test_parse_side_buy() {
        assert_eq!(parse_side("BUY").unwrap(), Side::Bid);
    }

    #[test]
    fn test_parse_side_sell() {
        assert_eq!(parse_side("SELL").unwrap(), Side::Ask);
    }

    #[test]
    fn test_parse_side_invalid() {
        assert!(parse_side("LONG").is_err());
    }

    #[test]
    fn test_parse_price_valid() {
        assert!((parse_price("0.65").unwrap().to_f64() - 0.65).abs() < 1e-9);
    }

    #[test]
    fn test_malformed_message_does_not_panic() {
        let result: Result<BookEvent, _> = serde_json::from_str("not json");
        assert!(result.is_err());
    }
}
