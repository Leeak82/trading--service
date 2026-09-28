use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BrtiWindowAverage {
    pub value: f64,
    pub window_size: u32,
    pub window_start_ts_ms: u64,
    pub window_end_ts_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BrtiOneHzObservation {
    pub source_ts_ms: u64,
    pub kalshi_received_at_ms: u64,
    pub value: f64,
    pub trailing_60s: BrtiWindowAverage,
    pub final_minute_15m: Option<BrtiWindowAverage>,
}

fn finite_positive(value: &str) -> Option<f64> {
    let value = value.parse::<f64>().ok()?;
    (value.is_finite() && value > 0.0).then_some(value)
}

fn parse_window(value: &Value) -> Option<BrtiWindowAverage> {
    let window_size = u32::try_from(value["window_size"].as_u64()?).ok()?;
    let average = finite_positive(value["value"].as_str()?)?;
    let start = value["window_start_ts_ms"].as_u64()?;
    let end = value["window_end_ts_exclusive"].as_u64()?;
    if start > end || window_size > 60 {
        return None;
    }
    Some(BrtiWindowAverage {
        value: average,
        window_size,
        window_start_ts_ms: start,
        window_end_ts_ms: end,
    })
}

pub fn parse_brti_1hz(payload: &Value) -> Option<BrtiOneHzObservation> {
    if payload["type"].as_str()? != "cfbenchmarks_value"
        || payload["msg"]["index_id"].as_str()? != "BRTI"
    {
        return None;
    }
    let source: Value = serde_json::from_str(payload["msg"]["data"].as_str()?).ok()?;
    if source["id"].as_str()? != "BRTI" || source["type"].as_str()? != "value" {
        return None;
    }
    let source_ts_ms = source["time"].as_u64()?;
    let value = finite_positive(source["value"].as_str()?)?;
    let kalshi_received_at_ms = payload["msg"]["received_at"].as_u64()?;
    if kalshi_received_at_ms < source_ts_ms {
        return None;
    }

    let trailing_60s = parse_window(&payload["msg"]["avg_60s_data"])?;
    if trailing_60s.window_end_ts_ms != source_ts_ms {
        return None;
    }
    let final_minute_15m = if payload["msg"]["last_60s_windowed_average_15min"].is_null() {
        None
    } else {
        let window = parse_window(&payload["msg"]["last_60s_windowed_average_15min"])?;
        if window.window_end_ts_ms != source_ts_ms || window.window_size == 0 {
            return None;
        }
        Some(window)
    };

    Some(BrtiOneHzObservation {
        source_ts_ms,
        kalshi_received_at_ms,
        value,
        trailing_60s,
        final_minute_15m,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BrtiFiveHzObservation {
    pub source_ts_ms: u64,
    pub kalshi_received_at_ms: u64,
    pub value: f64,
}

pub fn parse_brti_5hz(payload: &Value) -> Option<BrtiFiveHzObservation> {
    if payload["type"].as_str()? != "cfbenchmarks_value_5hz"
        || payload["msg"]["index_id"].as_str()? != "BRTI"
    {
        return None;
    }
    let source_ts_ms = payload["msg"]["source_ts_ms"].as_u64()?;
    let kalshi_received_at_ms = payload["msg"]["received_at"].as_u64()?;
    if kalshi_received_at_ms < source_ts_ms {
        return None;
    }
    let value = finite_positive(payload["msg"]["value_usd"].as_str()?)?;
    Some(BrtiFiveHzObservation {
        source_ts_ms,
        kalshi_received_at_ms,
        value,
    })
}

/// Transparent baseline volatility estimate for a price random walk.
/// Each adjacent BRTI price innovation is normalized by sqrt(elapsed seconds);
/// RMS then estimates the one-second innovation scale. Callers must pre-specify
/// min_deltas and max_gap_ms in their experiment configuration.
pub fn realized_sigma_per_second(
    observations: &[(u64, f64)],
    min_deltas: usize,
    max_gap_ms: u64,
) -> Option<f64> {
    if min_deltas == 0 || observations.len() < min_deltas.saturating_add(1) || max_gap_ms == 0 {
        return None;
    }
    let mut sum_sq = 0.0;
    let mut count = 0usize;
    for pair in observations.windows(2) {
        let (t0, p0) = pair[0];
        let (t1, p1) = pair[1];
        if t1 <= t0
            || t1 - t0 > max_gap_ms
            || !p0.is_finite()
            || !p1.is_finite()
            || p0 <= 0.0
            || p1 <= 0.0
        {
            return None;
        }
        let dt_seconds = (t1 - t0) as f64 / 1000.0;
        let innovation = (p1 - p0) / dt_seconds.sqrt();
        sum_sq += innovation * innovation;
        count += 1;
    }
    if count < min_deltas {
        return None;
    }
    Some((sum_sq / count as f64).sqrt())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_documented_one_hz_shape_and_final_minute_average() {
        let payload = json!({
            "type":"cfbenchmarks_value",
            "msg":{
                "index_id":"BRTI",
                "received_at":1710000000140_u64,
                "data":"{\"type\":\"value\",\"id\":\"BRTI\",\"time\":1710000000123,\"value\":\"68000.12\"}",
                "avg_60s_data":{
                    "value":"68000.12000000","window_size":3,
                    "window_start_ts_ms":1709999940123_u64,
                    "window_end_ts_exclusive":1710000000123_u64
                },
                "last_60s_windowed_average_15min":{
                    "value":"68000.23000000","window_size":14,
                    "window_start_ts_ms":1709999980000_u64,
                    "window_end_ts_exclusive":1710000000123_u64
                }
            }
        });
        let parsed = parse_brti_1hz(&payload).unwrap();
        assert_eq!(parsed.source_ts_ms, 1710000000123);
        assert_eq!(parsed.final_minute_15m.unwrap().window_size, 14);
        assert!((parsed.value - 68000.12).abs() < 1e-9);
    }

    #[test]
    fn rejects_reference_timestamp_inconsistency() {
        let payload = json!({
            "type":"cfbenchmarks_value",
            "msg":{
                "index_id":"BRTI",
                "received_at":2000,
                "data":"{\"type\":\"value\",\"id\":\"BRTI\",\"time\":1000,\"value\":\"10\"}",
                "avg_60s_data":{
                    "value":"10","window_size":1,
                    "window_start_ts_ms":0,
                    "window_end_ts_exclusive":999
                }
            }
        });
        assert!(parse_brti_1hz(&payload).is_none());
    }

    #[test]
    fn parses_documented_five_hz_shape() {
        let parsed = parse_brti_5hz(&json!({
            "type":"cfbenchmarks_value_5hz",
            "msg":{
                "index_id":"BRTI",
                "value_usd":"68000.12000000",
                "source_ts_ms":1710000000323_u64,
                "received_at":1710000000341_u64
            }
        }))
        .unwrap();
        assert_eq!(parsed.source_ts_ms, 1710000000323);
        assert_eq!(parsed.kalshi_received_at_ms, 1710000000341);
    }

    #[test]
    fn sigma_normalizes_unequal_elapsed_time_without_lookahead() {
        let sigma = realized_sigma_per_second(&[(0, 100.0), (1000, 102.0), (5000, 106.0)], 2, 5000)
            .unwrap();
        // Innovations: +2 / sqrt(1), +4 / sqrt(4) => both 2.
        assert!((sigma - 2.0).abs() < 1e-12);
    }

    #[test]
    fn sigma_fails_closed_on_gap_or_bad_ordering() {
        assert!(
            realized_sigma_per_second(&[(0, 100.0), (1000, 101.0), (4000, 102.0)], 2, 1500,)
                .is_none()
        );
        assert!(realized_sigma_per_second(&[(1000, 100.0), (1000, 101.0)], 1, 1500,).is_none());
    }
}
