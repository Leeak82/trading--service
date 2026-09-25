use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub binance_symbol: String,
    pub polymarket_market_id: String,
    pub polymarket_token_id: String,
    pub polymarket_api_key: Option<String>,
    pub polymarket_api_secret: Option<String>,
    pub polymarket_api_passphrase: Option<String>,
    pub polymarket_signer_address: Option<String>,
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
        Ok(Self {
            binance_symbol: binance_symbol.unwrap(),
            polymarket_market_id: polymarket_market_id.unwrap(),
            polymarket_token_id: polymarket_token_id.unwrap(),
            polymarket_api_key,
            polymarket_api_secret,
            polymarket_api_passphrase,
            polymarket_signer_address,
            log_level: env::var("LOG_LEVEL").unwrap_or_else(|_| "info".to_string()),
        })
    }
    pub fn has_polymarket_credentials(&self) -> bool {
        self.polymarket_api_key.is_some()
            && self.polymarket_api_secret.is_some()
            && self.polymarket_api_passphrase.is_some()
            && self.polymarket_signer_address.is_some()
    }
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
}
