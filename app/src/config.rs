use core_types::numeric::{Price, Qty};
use execution_engine::Value;
use intelligence_engine::{Edge, FeeSchedule, Probability, Rate, RiskConfig};
use market_polymarket::WalletSignatureType;
use std::env;

#[derive(Debug, Clone)]
pub struct Phase2Config {
    pub shadow_enabled: bool,
    pub decision_interval_ms: u64,
    pub reference_window: usize,
    pub base_probability: Probability,
    pub probability_raw_per_return_ppm: i64,
    pub risk: RiskConfig,
    pub latency_allowance: Price,
    pub safety_buffer: Price,
    pub shadow_qty: Qty,
    pub fee_schedule: FeeSchedule,
}

#[derive(Debug, Clone)]
pub struct Phase5Config {
    pub enabled: bool,
    pub state_dir: String,
    pub reference_move_ppm: u64,
    pub min_event_separation_ms: u64,
    pub max_reaction_horizon_ms: u64,
    pub reprice_ticks: u64,
    pub clock_disagreement_tolerance_ms: u64,
}

#[derive(Clone)]
pub struct Phase3Config {
    pub live_execution_enabled: bool,
    pub max_daily_loss: Value,
    pub private_key: Option<String>,
    pub funder_address: Option<String>,
    pub signature_type: WalletSignatureType,
    pub clob_host: String,
    pub execution_state_path: String,
}

#[derive(Clone)]
pub struct Config {
    pub binance_symbol: String,
    pub polymarket_market_id: String,
    pub polymarket_token_id: String,
    pub polymarket_api_key: Option<String>,
    pub polymarket_api_secret: Option<String>,
    pub polymarket_api_passphrase: Option<String>,
    pub polymarket_signer_address: Option<String>,
    pub phase2: Phase2Config,
    pub phase3: Phase3Config,
    pub phase5: Phase5Config,
    pub log_level: String,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let mut errors: Vec<String> = Vec::new();
        let binance_symbol = require_env("BINANCE_SYMBOL", &mut errors);
        let polymarket_market_id = require_env("POLYMARKET_MARKET_ID", &mut errors);
        let polymarket_token_id = require_env("POLYMARKET_TOKEN_ID", &mut errors);
        if !errors.is_empty() {
            return Err(format!("missing required env vars: {}", errors.join(", ")));
        }
        let api_key = env::var("POLYMARKET_API_KEY").ok();
        let api_secret = env::var("POLYMARKET_API_SECRET").ok();
        let api_passphrase = env::var("POLYMARKET_API_PASSPHRASE").ok();
        let signer_address = env::var("POLYMARKET_SIGNER_ADDRESS").ok();
        let (
            polymarket_api_key,
            polymarket_api_secret,
            polymarket_api_passphrase,
            polymarket_signer_address,
        ) = match (api_key, api_secret, api_passphrase, signer_address) {
            (Some(k), Some(s), Some(p), Some(a)) => (Some(k), Some(s), Some(p), Some(a)),
            (None, None, None, None) => (None, None, None, None),
            _ => return Err("POLYMARKET_API_KEY, POLYMARKET_API_SECRET, POLYMARKET_API_PASSPHRASE, and POLYMARKET_SIGNER_ADDRESS must all be set or all absent".to_string()),
        };
        let binance_symbol = binance_symbol.unwrap();
        let polymarket_market_id = polymarket_market_id.unwrap();
        let polymarket_token_id = polymarket_token_id.unwrap();
        let phase2 = Phase2Config::from_env()?;
        let phase3 = Phase3Config::from_env()?;
        let phase5 = Phase5Config::from_env()?;
        Ok(Self {
            binance_symbol,
            polymarket_market_id,
            polymarket_token_id,
            polymarket_api_key,
            polymarket_api_secret,
            polymarket_api_passphrase,
            polymarket_signer_address,
            phase2,
            phase3,
            phase5,
            log_level: env::var("LOG_LEVEL").unwrap_or_else(|_| "info".to_string()),
        })
    }
    pub fn has_polymarket_credentials(&self) -> bool {
        self.polymarket_api_key.is_some()
            && self.polymarket_api_secret.is_some()
            && self.polymarket_api_passphrase.is_some()
            && self.polymarket_signer_address.is_some()
    }

    pub fn sdk_execution_config(&self) -> Option<market_polymarket::SdkExecutionConfig> {
        if !self.has_polymarket_credentials() {
            return None;
        }
        Some(market_polymarket::SdkExecutionConfig {
            host: self.phase3.clob_host.clone(),
            api_key: self.polymarket_api_key.clone()?,
            api_secret: self.polymarket_api_secret.clone()?,
            api_passphrase: self.polymarket_api_passphrase.clone()?,
            private_key: self.phase3.private_key.clone()?,
            expected_signer_address: self.polymarket_signer_address.clone()?,
            funder_address: self.phase3.funder_address.clone(),
            signature_type: self.phase3.signature_type,
        })
    }

    pub fn accounting_address_hint(&self) -> Option<String> {
        self.phase3.funder_address.clone().or_else(|| {
            if self.phase3.signature_type == WalletSignatureType::Eoa {
                self.polymarket_signer_address.clone()
            } else {
                None
            }
        })
    }
}

impl Default for Phase2Config {
    fn default() -> Self {
        Self {
            shadow_enabled: true,
            decision_interval_ms: 250,
            reference_window: 20,
            base_probability: Probability::from_raw(500_000_000).expect("valid default"),
            probability_raw_per_return_ppm: 100,
            risk: RiskConfig {
                max_reference_age_ms: 1_500,
                max_market_age_ms: 1_500,
                min_net_edge: Edge::from_raw(20_000_000),
                max_slippage_per_share: Price::from_f64(0.01),
                max_order_qty: Qty::from_f64(1.0),
                max_market_exposure: Qty::from_f64(5.0),
                max_total_exposure: Qty::from_f64(10.0),
                kill_switch: false,
            },
            latency_allowance: Price::from_f64(0.005),
            safety_buffer: Price::from_f64(0.01),
            shadow_qty: Qty::from_f64(1.0),
            fee_schedule: FeeSchedule::unknown(),
        }
    }
}

impl Phase2Config {
    fn from_env() -> Result<Self, String> {
        let mut cfg = Self::default();
        cfg.shadow_enabled = env_bool("PHASE2_SHADOW_ENABLED", cfg.shadow_enabled)?;
        cfg.decision_interval_ms =
            env_u64("PHASE2_DECISION_INTERVAL_MS", cfg.decision_interval_ms)?;
        cfg.reference_window = env_usize("PHASE2_REFERENCE_WINDOW", cfg.reference_window)?;
        cfg.base_probability = Probability::from_price(env_price(
            "PHASE2_BASE_PROBABILITY",
            cfg.base_probability.to_price(),
        )?)?;
        cfg.probability_raw_per_return_ppm = env_i64(
            "PHASE2_PROB_RAW_PER_RETURN_PPM",
            cfg.probability_raw_per_return_ppm,
        )?;
        cfg.risk.max_reference_age_ms =
            env_u64("PHASE2_MAX_REFERENCE_AGE_MS", cfg.risk.max_reference_age_ms)?;
        cfg.risk.max_market_age_ms =
            env_u64("PHASE2_MAX_MARKET_AGE_MS", cfg.risk.max_market_age_ms)?;
        cfg.risk.min_net_edge = Edge::from_raw(
            env_price("PHASE2_MIN_NET_EDGE", Price(cfg.risk.min_net_edge.raw()))?.raw(),
        );
        cfg.risk.max_slippage_per_share =
            env_price("PHASE2_MAX_SLIPPAGE", cfg.risk.max_slippage_per_share)?;
        cfg.risk.max_order_qty = env_qty("PHASE2_MAX_ORDER_QTY", cfg.risk.max_order_qty)?;
        cfg.risk.max_market_exposure =
            env_qty("PHASE2_MAX_MARKET_EXPOSURE", cfg.risk.max_market_exposure)?;
        cfg.risk.max_total_exposure =
            env_qty("PHASE2_MAX_TOTAL_EXPOSURE", cfg.risk.max_total_exposure)?;
        cfg.risk.kill_switch = env_bool("PHASE2_KILL_SWITCH", cfg.risk.kill_switch)?;
        cfg.latency_allowance = env_price("PHASE2_LATENCY_ALLOWANCE", cfg.latency_allowance)?;
        cfg.safety_buffer = env_price("PHASE2_SAFETY_BUFFER", cfg.safety_buffer)?;
        cfg.shadow_qty = env_qty("PHASE2_SHADOW_QTY", cfg.shadow_qty)?;
        cfg.fee_schedule = fee_schedule_from_env()?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), String> {
        if self.decision_interval_ms == 0 {
            return Err("PHASE2_DECISION_INTERVAL_MS must be > 0".to_string());
        }
        if self.reference_window < 2 {
            return Err("PHASE2_REFERENCE_WINDOW must be >= 2".to_string());
        }
        if self.risk.max_reference_age_ms == 0 || self.risk.max_market_age_ms == 0 {
            return Err("Phase 2 max state ages must be > 0".to_string());
        }
        if self.risk.min_net_edge.raw() < 0
            || self.risk.max_slippage_per_share.raw() < 0
            || self.latency_allowance.raw() < 0
            || self.safety_buffer.raw() < 0
        {
            return Err("Phase 2 edge/cost limits must be non-negative".to_string());
        }
        if self.shadow_qty.raw() <= 0
            || self.risk.max_order_qty.raw() <= 0
            || self.risk.max_market_exposure.raw() <= 0
            || self.risk.max_total_exposure.raw() <= 0
        {
            return Err("Phase 2 quantity/exposure limits must be positive".to_string());
        }
        if self.shadow_qty.raw() > self.risk.max_order_qty.raw() {
            return Err("PHASE2_SHADOW_QTY exceeds PHASE2_MAX_ORDER_QTY".to_string());
        }
        if self.risk.max_order_qty.raw() > self.risk.max_market_exposure.raw()
            || self.risk.max_market_exposure.raw() > self.risk.max_total_exposure.raw()
        {
            return Err(
                "Phase 2 exposure limits must satisfy order <= market <= total".to_string(),
            );
        }
        Ok(())
    }
}

impl Default for Phase5Config {
    fn default() -> Self {
        Self {
            enabled: false,
            state_dir: ".state/phase5".to_string(),
            reference_move_ppm: 100,
            min_event_separation_ms: 250,
            max_reaction_horizon_ms: 5_000,
            reprice_ticks: 1,
            clock_disagreement_tolerance_ms: 25,
        }
    }
}

impl Phase5Config {
    fn from_env() -> Result<Self, String> {
        let mut cfg = Self::default();
        cfg.enabled = env_bool("PHASE5_EDGE_LAB_ENABLED", cfg.enabled)?;
        cfg.state_dir = env::var("PHASE5_STATE_DIR").unwrap_or_else(|_| cfg.state_dir.clone());
        cfg.reference_move_ppm = env_u64("PHASE5_REFERENCE_MOVE_PPM", cfg.reference_move_ppm)?;
        cfg.min_event_separation_ms = env_u64(
            "PHASE5_MIN_EVENT_SEPARATION_MS",
            cfg.min_event_separation_ms,
        )?;
        cfg.max_reaction_horizon_ms = env_u64(
            "PHASE5_MAX_REACTION_HORIZON_MS",
            cfg.max_reaction_horizon_ms,
        )?;
        cfg.reprice_ticks = env_u64("PHASE5_REPRICE_TICKS", cfg.reprice_ticks)?;
        cfg.clock_disagreement_tolerance_ms = env_u64(
            "PHASE5_CLOCK_DISAGREEMENT_TOLERANCE_MS",
            cfg.clock_disagreement_tolerance_ms,
        )?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), String> {
        if self.state_dir.trim().is_empty() {
            return Err("PHASE5_STATE_DIR must not be empty".to_string());
        }
        if self.reference_move_ppm == 0
            || self.max_reaction_horizon_ms == 0
            || self.reprice_ticks == 0
        {
            return Err(
                "Phase 5 move threshold, horizon, and reprice ticks must be > 0".to_string(),
            );
        }
        Ok(())
    }
}

impl Default for Phase3Config {
    fn default() -> Self {
        Self {
            live_execution_enabled: false,
            max_daily_loss: Value::ZERO,
            private_key: None,
            funder_address: None,
            signature_type: WalletSignatureType::Eoa,
            clob_host: market_polymarket::SdkExecutionConfig::default_host(),
            execution_state_path: ".state/phase4-execution.json".to_string(),
        }
    }
}

impl Phase3Config {
    fn from_env() -> Result<Self, String> {
        let mut cfg = Self::default();
        cfg.live_execution_enabled =
            env_bool("PHASE3_LIVE_EXECUTION_ENABLED", cfg.live_execution_enabled)?;
        cfg.private_key = env::var("POLYMARKET_PRIVATE_KEY")
            .ok()
            .filter(|value| !value.trim().is_empty());
        cfg.funder_address = env::var("POLYMARKET_FUNDER_ADDRESS")
            .ok()
            .filter(|value| !value.trim().is_empty());
        cfg.signature_type = env::var("POLYMARKET_SIGNATURE_TYPE")
            .unwrap_or_else(|_| "eoa".to_string())
            .parse::<WalletSignatureType>()?;
        cfg.clob_host = env::var("POLYMARKET_CLOB_HOST")
            .unwrap_or_else(|_| market_polymarket::SdkExecutionConfig::default_host());
        cfg.execution_state_path = env::var("PHASE4_EXECUTION_STATE_PATH")
            .unwrap_or_else(|_| cfg.execution_state_path.clone());
        if cfg.execution_state_path.trim().is_empty() {
            return Err("PHASE4_EXECUTION_STATE_PATH must not be empty".to_string());
        }
        let loss = env_price(
            "PHASE3_MAX_DAILY_LOSS",
            Price::from_f64(cfg.max_daily_loss.raw() as f64 / 1_000_000_000_f64),
        )?;
        if loss.raw() < 0 {
            return Err("PHASE3_MAX_DAILY_LOSS must be non-negative".to_string());
        }
        cfg.max_daily_loss = Value::from_raw(i128::from(loss.raw()));
        if cfg.live_execution_enabled {
            return Err(
                "PHASE3_LIVE_EXECUTION_ENABLED must remain false; this build is shadow/read-only"
                    .to_string(),
            );
        }
        Ok(cfg)
    }
}

fn env_bool(key: &str, default: bool) -> Result<bool, String> {
    match env::var(key) {
        Ok(v) => match v.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            _ => Err(format!("{key} must be true/false")),
        },
        Err(_) => Ok(default),
    }
}

fn env_u64(key: &str, default: u64) -> Result<u64, String> {
    match env::var(key) {
        Ok(v) => v.parse::<u64>().map_err(|e| format!("{key}: {e}")),
        Err(_) => Ok(default),
    }
}

fn env_usize(key: &str, default: usize) -> Result<usize, String> {
    match env::var(key) {
        Ok(v) => v.parse::<usize>().map_err(|e| format!("{key}: {e}")),
        Err(_) => Ok(default),
    }
}

fn env_i64(key: &str, default: i64) -> Result<i64, String> {
    match env::var(key) {
        Ok(v) => v.parse::<i64>().map_err(|e| format!("{key}: {e}")),
        Err(_) => Ok(default),
    }
}

fn env_price(key: &str, default: Price) -> Result<Price, String> {
    match env::var(key) {
        Ok(v) => v.parse::<Price>().map_err(|e| format!("{key}: {e}")),
        Err(_) => Ok(default),
    }
}

fn env_qty(key: &str, default: Qty) -> Result<Qty, String> {
    match env::var(key) {
        Ok(v) => v.parse::<Qty>().map_err(|e| format!("{key}: {e}")),
        Err(_) => Ok(default),
    }
}

fn env_rate_required(key: &str) -> Result<Rate, String> {
    let value = env::var(key).map_err(|_| format!("{key} is required when fees are enabled"))?;
    let price = value.parse::<Price>().map_err(|e| format!("{key}: {e}"))?;
    Rate::from_raw(price.raw()).map_err(|e| format!("{key}: {e}"))
}

fn env_rate_optional(key: &str) -> Result<Rate, String> {
    match env::var(key) {
        Ok(v) => {
            let price = v.parse::<Price>().map_err(|e| format!("{key}: {e}"))?;
            Rate::from_raw(price.raw()).map_err(|e| format!("{key}: {e}"))
        }
        Err(_) => Ok(Rate::ZERO),
    }
}

fn fee_schedule_from_env() -> Result<FeeSchedule, String> {
    let raw = match env::var("POLYMARKET_FEES_ENABLED") {
        Ok(v) => v,
        Err(_) => return Ok(FeeSchedule::unknown()),
    };
    let enabled = match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => true,
        "false" | "0" | "no" => false,
        _ => return Err("POLYMARKET_FEES_ENABLED must be true/false".to_string()),
    };
    if !enabled {
        return Ok(FeeSchedule::fee_free());
    }
    Ok(FeeSchedule {
        known: true,
        fees_enabled: true,
        taker_fee_rate: env_rate_required("POLYMARKET_TAKER_FEE_RATE")?,
        maker_fee_rate: env_rate_optional("POLYMARKET_MAKER_FEE_RATE")?,
        maker_rebate_rate: env_rate_optional("POLYMARKET_MAKER_REBATE_RATE")?,
    })
}

fn require_env(key: &str, errors: &mut Vec<String>) -> Option<String> {
    match env::var(key) {
        Ok(v) if !v.is_empty() => Some(v),
        _ => {
            errors.push(key.to_string());
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn cfg_no_creds() -> Config {
        Config {
            binance_symbol: "BTCUSDT".to_string(),
            polymarket_market_id: "0xabc".to_string(),
            polymarket_token_id: "token1".to_string(),
            polymarket_api_key: None,
            polymarket_api_secret: None,
            polymarket_api_passphrase: None,
            polymarket_signer_address: None,
            phase2: Phase2Config::default(),
            phase3: Phase3Config::default(),
            phase5: Phase5Config::default(),
            log_level: "info".to_string(),
        }
    }
    fn cfg_with_creds() -> Config {
        Config {
            binance_symbol: "BTCUSDT".to_string(),
            polymarket_market_id: "0xabc".to_string(),
            polymarket_token_id: "token1".to_string(),
            polymarket_api_key: Some("k".to_string()),
            polymarket_api_secret: Some("s".to_string()),
            polymarket_api_passphrase: Some("p".to_string()),
            polymarket_signer_address: Some("0xabc".to_string()),
            phase2: Phase2Config::default(),
            phase3: Phase3Config::default(),
            phase5: Phase5Config::default(),
            log_level: "info".to_string(),
        }
    }
    #[test]
    fn test_no_creds() {
        assert!(!cfg_no_creds().has_polymarket_credentials());
    }
    #[test]
    fn test_with_creds() {
        assert!(cfg_with_creds().has_polymarket_credentials());
    }

    #[test]
    fn phase2_default_is_valid_and_fee_unknown() {
        let cfg = Phase2Config::default();
        assert!(cfg.validate().is_ok());
        assert!(!cfg.fee_schedule.known);
        assert!(cfg.shadow_enabled);
    }

    #[test]
    fn phase2_rejects_invalid_exposure_ordering() {
        let mut cfg = Phase2Config::default();
        cfg.risk.max_order_qty = Qty::from_f64(6.0);
        cfg.risk.max_market_exposure = Qty::from_f64(5.0);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn phase2_rejects_zero_decision_interval() {
        let cfg = Phase2Config {
            decision_interval_ms: 0,
            ..Phase2Config::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn phase3_defaults_to_live_execution_off() {
        let cfg = Phase3Config::default();
        assert!(!cfg.live_execution_enabled);
        assert_eq!(cfg.max_daily_loss, Value::ZERO);
    }

    #[test]
    fn phase5_defaults_to_disabled_read_only_capture() {
        let cfg = Phase5Config::default();
        assert!(!cfg.enabled);
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.reprice_ticks, 1);
    }
}
