use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct WsDepthEvent {
    #[serde(rename = "e")]
    pub event_type: String,
    #[serde(rename = "E")]
    pub event_time: u64,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "U")]
    pub first_update_id: u64,
    #[serde(rename = "u")]
    pub final_update_id: u64,
    #[serde(rename = "b")]
    pub bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    pub asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestSnapshot {
    pub last_update_id: u64,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
}

pub fn parse_level(
    pair: &[String; 2],
) -> Option<(core_types::numeric::Price, core_types::numeric::Qty)> {
    let price = pair[0].parse::<core_types::numeric::Price>().ok()?;
    let qty = pair[1].parse::<core_types::numeric::Qty>().ok()?;
    Some((price, qty))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deserialize_depth_event() {
        let raw = r#"{"e":"depthUpdate","E":1672531200000,"s":"BTCUSDT","U":1001,"u":1002,"b":[["29000.00","1.5"]],"a":[["29001.00","0.0"]]}"#;
        let ev: WsDepthEvent = serde_json::from_str(raw).unwrap();
        assert_eq!(ev.first_update_id, 1001);
        assert_eq!(ev.final_update_id, 1002);
    }
    #[test]
    fn deserialize_rest_snapshot() {
        let raw =
            r#"{"lastUpdateId":5000,"bids":[["29000.00","1.5"]],"asks":[["29001.00","0.8"]]}"#;
        let snap: RestSnapshot = serde_json::from_str(raw).unwrap();
        assert_eq!(snap.last_update_id, 5000);
    }
    #[test]
    fn parse_level_valid() {
        let pair = ["0.65".to_string(), "100.0".to_string()];
        let (p, q) = parse_level(&pair).unwrap();
        assert!((p.to_f64() - 0.65).abs() < 1e-9);
        assert!((q.to_f64() - 100.0).abs() < 1e-9);
    }
    #[test]
    fn parse_level_zero_qty() {
        let pair = ["0.65".to_string(), "0.0".to_string()];
        let (_, q) = parse_level(&pair).unwrap();
        assert!(q.is_zero());
    }
    #[test]
    fn parse_level_invalid() {
        let pair = ["not_a_number".to_string(), "100.0".to_string()];
        assert!(parse_level(&pair).is_none());
    }
}
