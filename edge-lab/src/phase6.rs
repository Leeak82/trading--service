use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const PHASE6_SCHEMA_VERSION: u32 = 8;
pub const PHASE6_MODEL_VERSION: &str = "brti-random-walk-baseline-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase6Source {
    CoinbaseLevel2,
    CoinbaseTicker,
    CoinbaseTrade,
    CoinbaseHeartbeat,
    KalshiOrderbook,
    KalshiTicker,
    KalshiTrade,
    KalshiLifecycle,
    KalshiStatusPoll,
    Brti1Hz,
    Brti5Hz,
    FeedIntegrity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Phase6Timing {
    pub wall_received_ms: u64,
    pub monotonic_received_ns: u64,
    pub venue_timestamp_ms: Option<u64>,
    pub venue_received_ms: Option<u64>,
    pub source_event_timestamp_ms: Option<u64>,
    pub sequence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Phase6Event {
    pub schema_version: u32,
    pub session_id: String,
    pub source: Phase6Source,
    pub timing: Phase6Timing,
    pub market_ticker: Option<String>,
    pub integrity_ok: bool,
    pub exclusion_reason: Option<String>,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Phase6PriceRange {
    pub start: String,
    pub end: String,
    pub step: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Phase6MarketRule {
    pub ticker: String,
    pub event_ticker: String,
    pub strike_type: String,
    pub floor_strike: Option<f64>,
    pub cap_strike: Option<f64>,
    pub open_time: String,
    pub close_time: String,
    pub expected_expiration_time: String,
    pub latest_expiration_time: String,
    pub settlement_timer_seconds: u64,
    pub can_close_early: bool,
    pub fractional_trading_enabled: Option<bool>,
    pub fee_type: String,
    pub fee_multiplier: f64,
    pub price_level_structure: String,
    pub price_ranges: Vec<Phase6PriceRange>,
    pub rules_primary: String,
    pub rules_secondary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Phase6ExperimentSession {
    pub schema_version: u32,
    pub session_id: String,
    pub git_commit: String,
    pub git_tree: String,
    pub source_fingerprint: String,
    pub working_tree_dirty: bool,
    pub config_hash: String,
    pub model_version: String,
    pub series_ticker: String,
    pub event_ticker: String,
    pub market_tickers: Vec<String>,
    pub rules: Vec<Phase6MarketRule>,
    pub start_time_ms: u64,
    pub stop_time_ms: Option<u64>,
    pub event_count: u64,
    pub exclusion_counts: BTreeMap<String, u64>,
    pub machine: String,
    pub live_trading_enabled: bool,
    pub rules_snapshot: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SettlementBaselineInput {
    pub known_count: u32,
    pub known_average: f64,
    pub current_brti: f64,
    pub sigma_per_second: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SettlementDistribution {
    pub mean: f64,
    pub standard_deviation: f64,
    pub observations_remaining: u32,
}

impl SettlementBaselineInput {
    pub fn distribution(self) -> Option<SettlementDistribution> {
        if self.known_count > 60
            || !self.known_average.is_finite()
            || !self.current_brti.is_finite()
            || !self.sigma_per_second.is_finite()
            || self.sigma_per_second < 0.0
        {
            return None;
        }
        let remaining = 60_u32 - self.known_count;
        if self.known_count == 0 && remaining == 0 {
            return None;
        }
        let known_sum = self.known_average * f64::from(self.known_count);
        let m = f64::from(remaining);
        let mean = (known_sum + m * self.current_brti) / 60.0;
        let variance_weight = m * (m + 1.0) * (2.0 * m + 1.0) / 6.0;
        let standard_deviation = self.sigma_per_second * variance_weight.sqrt() / 60.0;
        Some(SettlementDistribution {
            mean,
            standard_deviation,
            observations_remaining: remaining,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum StrikeRule {
    Less { cap: f64 },
    Greater { floor: f64 },
    GreaterOrEqual { floor: f64 },
    Between { floor: f64, cap: f64 },
}

impl SettlementDistribution {
    pub fn probability_yes(self, rule: StrikeRule) -> Option<f64> {
        if !self.mean.is_finite()
            || !self.standard_deviation.is_finite()
            || self.standard_deviation < 0.0
        {
            return None;
        }
        if self.standard_deviation == 0.0 {
            let yes = match rule {
                StrikeRule::Less { cap } => self.mean < cap,
                StrikeRule::Greater { floor } => self.mean > floor,
                StrikeRule::GreaterOrEqual { floor } => self.mean >= floor,
                StrikeRule::Between { floor, cap } => self.mean >= floor && self.mean <= cap,
            };
            return Some(if yes { 1.0 } else { 0.0 });
        }
        let cdf = |x: f64| normal_cdf((x - self.mean) / self.standard_deviation);
        let p = match rule {
            StrikeRule::Less { cap } => cdf(cap),
            StrikeRule::Greater { floor } | StrikeRule::GreaterOrEqual { floor } => {
                1.0 - cdf(floor)
            }
            StrikeRule::Between { floor, cap } if cap >= floor => cdf(cap) - cdf(floor),
            StrikeRule::Between { .. } => return None,
        };
        Some(p.clamp(0.0, 1.0))
    }
}

fn normal_cdf(z: f64) -> f64 {
    // Abramowitz-Stegun 7.1.26 approximation; sufficient for the transparent
    // Phase 6 baseline. This is not a calibrated trading model.
    let x = z.abs();
    let t = 1.0 / (1.0 + 0.231_641_9 * x);
    let poly = t
        * (0.319_381_530
            + t * (-0.356_563_782
                + t * (1.781_477_937 + t * (-1.821_255_978 + t * 1.330_274_429))));
    let density = (-0.5 * x * x).exp() / (2.0 * std::f64::consts::PI).sqrt();
    let upper = density * poly;
    if z >= 0.0 {
        1.0 - upper
    } else {
        upper
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutableLevel {
    pub price: Decimal,
    pub quantity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShadowSweep {
    pub requested_quantity: Decimal,
    pub filled_quantity: Decimal,
    pub unfilled_quantity: Decimal,
    pub top_price: Option<Decimal>,
    pub vwap_price: Option<Decimal>,
    pub gross_cost: Decimal,
    pub trade_fee_model: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ShadowEdgeBreakdown {
    pub fair_probability: f64,
    pub top_price: f64,
    pub vwap_price: f64,
    pub slippage_per_contract: f64,
    pub trade_fee_per_contract: f64,
    pub safety_buffer_per_contract: f64,
    pub gross_modeled_edge_per_contract: f64,
    pub net_modeled_edge_per_contract: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpirationBucket {
    Seconds60To30,
    Seconds30To10,
    Seconds10To5,
    Seconds5To2,
    Seconds2To1,
    Under1Second,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributionStats {
    pub count: usize,
    pub min: u64,
    pub median: u64,
    pub p75: u64,
    pub p90: u64,
    pub p99: u64,
    pub max: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TimedPrice {
    pub monotonic_ns: u64,
    pub price: f64,
}

pub fn kalshi_quadratic_taker_trade_fee(
    price: Decimal,
    contracts: Decimal,
    multiplier: Decimal,
) -> Option<Decimal> {
    if price < Decimal::ZERO
        || price > Decimal::ONE
        || contracts <= Decimal::ZERO
        || multiplier < Decimal::ZERO
    {
        return None;
    }
    let rate = Decimal::new(7, 2);
    let position_cost = contracts * price;
    let raw_fee = multiplier * rate * contracts * price * (Decimal::ONE - price);
    let rounded_total =
        (position_cost + raw_fee).round_dp_with_strategy(4, RoundingStrategy::ToPositiveInfinity);
    Some(rounded_total - position_cost)
}

pub fn sweep_asks(
    levels: &[ExecutableLevel],
    requested_quantity: Decimal,
    fee_multiplier: Decimal,
) -> Option<ShadowSweep> {
    if requested_quantity <= Decimal::ZERO || fee_multiplier < Decimal::ZERO {
        return None;
    }
    if levels.iter().any(|level| {
        level.price < Decimal::ZERO || level.price > Decimal::ONE || level.quantity <= Decimal::ZERO
    }) {
        return None;
    }

    let mut ordered = levels.to_vec();
    ordered.sort_by_key(|level| level.price);
    let top_price = ordered.first().map(|level| level.price);
    let mut remaining = requested_quantity;
    let mut filled = Decimal::ZERO;
    let mut cost = Decimal::ZERO;
    let mut fee = Decimal::ZERO;

    for level in ordered {
        if remaining <= Decimal::ZERO {
            break;
        }
        let take = remaining.min(level.quantity);
        cost += take * level.price;
        fee += kalshi_quadratic_taker_trade_fee(level.price, take, fee_multiplier)?;
        filled += take;
        remaining -= take;
    }

    let vwap = if filled > Decimal::ZERO {
        Some(cost / filled)
    } else {
        None
    };
    Some(ShadowSweep {
        requested_quantity,
        filled_quantity: filled,
        unfilled_quantity: remaining,
        top_price,
        vwap_price: vwap,
        gross_cost: cost,
        trade_fee_model: fee,
    })
}

pub fn shadow_edge_breakdown(
    fair_probability: f64,
    sweep: &ShadowSweep,
    safety_buffer_per_contract: f64,
) -> Option<ShadowEdgeBreakdown> {
    if !(0.0..=1.0).contains(&fair_probability)
        || !fair_probability.is_finite()
        || !safety_buffer_per_contract.is_finite()
        || safety_buffer_per_contract < 0.0
        || sweep.filled_quantity <= Decimal::ZERO
        || sweep.unfilled_quantity > Decimal::ZERO
    {
        return None;
    }
    use rust_decimal::prelude::ToPrimitive;
    let top = sweep.top_price?.to_f64()?;
    let vwap = sweep.vwap_price?.to_f64()?;
    let fee = (sweep.trade_fee_model / sweep.filled_quantity).to_f64()?;
    let slippage = (vwap - top).max(0.0);
    let gross = fair_probability - vwap;
    let net = gross - fee - safety_buffer_per_contract;
    Some(ShadowEdgeBreakdown {
        fair_probability,
        top_price: top,
        vwap_price: vwap,
        slippage_per_contract: slippage,
        trade_fee_per_contract: fee,
        safety_buffer_per_contract,
        gross_modeled_edge_per_contract: gross,
        net_modeled_edge_per_contract: net,
    })
}

pub fn expiration_bucket(seconds_remaining: f64) -> Option<ExpirationBucket> {
    if !seconds_remaining.is_finite() || !(0.0..=60.0).contains(&seconds_remaining) {
        return None;
    }
    Some(if seconds_remaining < 1.0 {
        ExpirationBucket::Under1Second
    } else if seconds_remaining < 2.0 {
        ExpirationBucket::Seconds2To1
    } else if seconds_remaining < 5.0 {
        ExpirationBucket::Seconds5To2
    } else if seconds_remaining < 10.0 {
        ExpirationBucket::Seconds10To5
    } else if seconds_remaining < 30.0 {
        ExpirationBucket::Seconds30To10
    } else {
        ExpirationBucket::Seconds60To30
    })
}

pub fn latest_price_at_delay(
    signal_monotonic_ns: u64,
    delay_ms: u64,
    history: &[TimedPrice],
) -> Option<TimedPrice> {
    let target = signal_monotonic_ns.saturating_add(delay_ms.saturating_mul(1_000_000));
    history
        .iter()
        .copied()
        .filter(|point| point.monotonic_ns <= target)
        .max_by_key(|point| point.monotonic_ns)
}

pub fn chronological_holdout_start(sample_count: usize) -> usize {
    sample_count.saturating_mul(2) / 3
}

pub fn summarize_distribution(values: &[u64]) -> Option<DistributionStats> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let q = |p: f64| {
        let rank = ((sorted.len() as f64) * p).ceil().max(1.0) as usize - 1;
        sorted[rank.min(sorted.len() - 1)]
    };
    Some(DistributionStats {
        count: sorted.len(),
        min: sorted[0],
        median: q(0.50),
        p75: q(0.75),
        p90: q(0.90),
        p99: q(0.99),
        max: *sorted.last().unwrap(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_is_separate_from_phase5() {
        assert_eq!(PHASE6_SCHEMA_VERSION, 8);
        assert_eq!(crate::schema::SCHEMA_VERSION, 5);
    }

    #[test]
    fn remaining_average_variance_collapses_at_sixty() {
        let d = SettlementBaselineInput {
            known_count: 60,
            known_average: 75_123.0,
            current_brti: 80_000.0,
            sigma_per_second: 25.0,
        }
        .distribution()
        .unwrap();
        assert_eq!(d.observations_remaining, 0);
        assert_eq!(d.mean, 75_123.0);
        assert_eq!(d.standard_deviation, 0.0);
    }

    #[test]
    fn random_walk_future_sum_uses_triangular_weights() {
        let d = SettlementBaselineInput {
            known_count: 58,
            known_average: 100.0,
            current_brti: 100.0,
            sigma_per_second: 60.0,
        }
        .distribution()
        .unwrap();
        // Two future observations have innovation weights 2 and 1:
        // sd(final average) = 60 * sqrt(5) / 60 = sqrt(5).
        assert!((d.standard_deviation - 5.0_f64.sqrt()).abs() < 1e-12);
    }

    #[test]
    fn deterministic_greater_or_equal_probability_includes_equality() {
        let d = SettlementDistribution {
            mean: 100.0,
            standard_deviation: 0.0,
            observations_remaining: 0,
        };
        assert_eq!(
            d.probability_yes(StrikeRule::GreaterOrEqual { floor: 100.0 }),
            Some(1.0)
        );
        assert_eq!(
            d.probability_yes(StrikeRule::Greater { floor: 100.0 }),
            Some(0.0)
        );
    }

    #[test]
    fn deterministic_between_probability_respects_bounds() {
        let d = SettlementDistribution {
            mean: 100.0,
            standard_deviation: 0.0,
            observations_remaining: 0,
        };
        assert_eq!(
            d.probability_yes(StrikeRule::Between {
                floor: 99.0,
                cap: 101.0
            }),
            Some(1.0)
        );
    }

    #[test]
    fn symmetric_normal_is_about_half() {
        let d = SettlementDistribution {
            mean: 100.0,
            standard_deviation: 2.0,
            observations_remaining: 10,
        };
        let p = d.probability_yes(StrikeRule::Less { cap: 100.0 }).unwrap();
        assert!((p - 0.5).abs() < 1e-6);
    }

    #[test]
    fn invalid_observation_count_fails_closed() {
        assert!(SettlementBaselineInput {
            known_count: 61,
            known_average: 1.0,
            current_brti: 1.0,
            sigma_per_second: 1.0,
        }
        .distribution()
        .is_none());
    }

    #[test]
    fn quadratic_fee_matches_current_centicent_total_rounding() {
        assert_eq!(
            kalshi_quadratic_taker_trade_fee(
                Decimal::new(50, 2),
                Decimal::new(100, 0),
                Decimal::ONE
            ),
            Some(Decimal::new(175, 2))
        );
        assert_eq!(
            kalshi_quadratic_taker_trade_fee(Decimal::new(10, 2), Decimal::ONE, Decimal::ONE),
            Some(Decimal::new(63, 4))
        );
    }

    #[test]
    fn fee_rounding_applies_to_fee_plus_position_cost() {
        let price = Decimal::new(1234, 4);
        let contracts = Decimal::new(123, 2);
        let fee = kalshi_quadratic_taker_trade_fee(price, contracts, Decimal::ONE).unwrap();
        let raw_fee = Decimal::new(7, 2) * contracts * price * (Decimal::ONE - price);
        let expected_total = (contracts * price + raw_fee)
            .round_dp_with_strategy(4, RoundingStrategy::ToPositiveInfinity);
        assert_eq!(contracts * price + fee, expected_total);
    }

    #[test]
    fn shadow_sweep_uses_actual_depth_and_reports_slippage() {
        let sweep = sweep_asks(
            &[
                ExecutableLevel {
                    price: Decimal::new(40, 2),
                    quantity: Decimal::ONE,
                },
                ExecutableLevel {
                    price: Decimal::new(42, 2),
                    quantity: Decimal::new(2, 0),
                },
            ],
            Decimal::new(2, 0),
            Decimal::ONE,
        )
        .unwrap();
        assert_eq!(sweep.filled_quantity, Decimal::new(2, 0));
        assert_eq!(sweep.unfilled_quantity, Decimal::ZERO);
        assert_eq!(sweep.top_price, Some(Decimal::new(40, 2)));
        assert_eq!(sweep.vwap_price, Some(Decimal::new(41, 2)));
        let edge = shadow_edge_breakdown(0.50, &sweep, 0.01).unwrap();
        assert!((edge.slippage_per_contract - 0.01).abs() < 1e-12);
        assert!(edge.net_modeled_edge_per_contract < edge.gross_modeled_edge_per_contract);
    }

    #[test]
    fn incomplete_shadow_sweep_cannot_claim_executable_edge() {
        let sweep = sweep_asks(
            &[ExecutableLevel {
                price: Decimal::new(40, 2),
                quantity: Decimal::ONE,
            }],
            Decimal::new(2, 0),
            Decimal::ONE,
        )
        .unwrap();
        assert_eq!(sweep.unfilled_quantity, Decimal::ONE);
        assert!(shadow_edge_breakdown(0.80, &sweep, 0.0).is_none());
    }

    #[test]
    fn delay_replay_never_reads_future_book_state() {
        let history = [
            TimedPrice {
                monotonic_ns: 1_000_000_000,
                price: 0.40,
            },
            TimedPrice {
                monotonic_ns: 1_049_000_000,
                price: 0.41,
            },
            TimedPrice {
                monotonic_ns: 1_051_000_000,
                price: 0.90,
            },
        ];
        let at_50ms = latest_price_at_delay(1_000_000_000, 50, &history).unwrap();
        assert_eq!(at_50ms.price, 0.41);
    }

    #[test]
    fn chronological_split_reserves_final_third() {
        assert_eq!(chronological_holdout_start(100), 66);
        assert_eq!(chronological_holdout_start(3), 2);
    }

    #[test]
    fn distribution_uses_nearest_rank_without_invented_interpolation() {
        let values: Vec<u64> = (1..=100).collect();
        let stats = summarize_distribution(&values).unwrap();
        assert_eq!(stats.min, 1);
        assert_eq!(stats.median, 50);
        assert_eq!(stats.p75, 75);
        assert_eq!(stats.p90, 90);
        assert_eq!(stats.p99, 99);
        assert_eq!(stats.max, 100);
    }

    #[test]
    fn expiration_buckets_cover_requested_windows() {
        assert_eq!(
            expiration_bucket(45.0),
            Some(ExpirationBucket::Seconds60To30)
        );
        assert_eq!(
            expiration_bucket(20.0),
            Some(ExpirationBucket::Seconds30To10)
        );
        assert_eq!(expiration_bucket(7.0), Some(ExpirationBucket::Seconds10To5));
        assert_eq!(expiration_bucket(3.0), Some(ExpirationBucket::Seconds5To2));
        assert_eq!(expiration_bucket(1.5), Some(ExpirationBucket::Seconds2To1));
        assert_eq!(expiration_bucket(0.5), Some(ExpirationBucket::Under1Second));
        assert_eq!(expiration_bucket(61.0), None);
    }
}
