use alloy_signer_local::PrivateKeySigner;
use core_types::{
    error::BotError,
    numeric::{Price, Qty},
    order::{Side, TokenId},
};
use execution_engine::{LiquidityIntent, OrderIntent, TimeInForce};
use polymarket_client_sdk_v2::{
    auth::{state::Authenticated, Credentials, Normal, Signer, Uuid},
    clob::{
        types::{
            request::BalanceAllowanceRequest, AssetType, OrderType, Side as ClobSide,
            SignatureType, SignedOrder,
        },
        Client, Config as ClobConfig,
    },
    derive_proxy_wallet, derive_safe_wallet,
    types::{Address, Decimal, U256},
    POLYGON,
};
use sha2::{Digest, Sha256};
use std::str::FromStr;

const DEFAULT_CLOB_HOST: &str = "https://clob.polymarket.com";

type AuthClient = Client<Authenticated<Normal>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalletSignatureType {
    Eoa,
    Proxy,
    GnosisSafe,
    Poly1271,
}

impl WalletSignatureType {
    fn sdk(self) -> SignatureType {
        match self {
            Self::Eoa => SignatureType::Eoa,
            Self::Proxy => SignatureType::Proxy,
            Self::GnosisSafe => SignatureType::GnosisSafe,
            Self::Poly1271 => SignatureType::Poly1271,
        }
    }
}

impl FromStr for WalletSignatureType {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "0" | "eoa" => Ok(Self::Eoa),
            "1" | "proxy" | "magic" => Ok(Self::Proxy),
            "2" | "safe" | "gnosis" | "gnosis_safe" => Ok(Self::GnosisSafe),
            "3" | "poly1271" | "1271" => Ok(Self::Poly1271),
            other => Err(format!("unsupported Polymarket signature type: {other}")),
        }
    }
}

#[derive(Clone)]
pub struct SdkExecutionConfig {
    pub host: String,
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    pub private_key: String,
    pub expected_signer_address: String,
    pub funder_address: Option<String>,
    pub signature_type: WalletSignatureType,
}

impl SdkExecutionConfig {
    pub fn default_host() -> String {
        DEFAULT_CLOB_HOST.to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionPreflight {
    pub account_address: String,
    pub collateral_balance: String,
    pub collateral_allowance_present: bool,
    pub collateral_allowance: Option<String>,
    pub conditional_balance: String,
    pub conditional_allowance_present: bool,
    pub conditional_allowance: Option<String>,
    pub closed_only: bool,
}

impl ExecutionPreflight {
    pub fn buy_ready(&self) -> bool {
        decimal_is_positive(&self.collateral_balance)
            && self.collateral_allowance_present
            && !self.closed_only
    }

    pub fn sell_ready(&self) -> bool {
        decimal_is_positive(&self.conditional_balance)
            && self.conditional_allowance_present
            && !self.closed_only
    }

    pub fn balance_sufficient_for(&self, intent: &OrderIntent) -> bool {
        let required = match intent.side {
            Side::Bid => match decimal_from_price(intent.price)
                .and_then(|price| decimal_from_qty(intent.qty).map(|qty| price * qty))
            {
                Ok(value) => value,
                Err(_) => return false,
            },
            Side::Ask => match decimal_from_qty(intent.qty) {
                Ok(value) => value,
                Err(_) => return false,
            },
        };
        let available = match intent.side {
            Side::Bid => &self.collateral_balance,
            Side::Ask => &self.conditional_balance,
        };
        Decimal::from_str(available)
            .map(|balance| balance >= required)
            .unwrap_or(false)
    }

    pub fn allowance_sufficient_for(&self, intent: &OrderIntent) -> bool {
        let required = match required_amount(intent) {
            Ok(value) => value,
            Err(_) => return false,
        };
        let allowance = match intent.side {
            Side::Bid => self.collateral_allowance.as_deref(),
            Side::Ask => self.conditional_allowance.as_deref(),
        };
        allowance
            .and_then(|value| Decimal::from_str(value).ok())
            .map(|value| value >= required)
            .unwrap_or(false)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionReceipt {
    pub order_id: String,
    pub status: String,
    pub success: bool,
    pub error_message: Option<String>,
    pub trade_ids: Vec<String>,
}

pub struct PreparedOrder {
    signed: SignedOrder,
    pub fingerprint: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelReceipt {
    pub order_id: String,
    pub canceled: bool,
    pub reason: Option<String>,
}

pub struct PolymarketSdkExecution {
    signer: PrivateKeySigner,
    client: AuthClient,
    account_address: Address,
}

impl PolymarketSdkExecution {
    pub async fn connect(cfg: SdkExecutionConfig) -> Result<Self, BotError> {
        let signer = PrivateKeySigner::from_str(&cfg.private_key)
            .map_err(|e| BotError::AuthFailed(format!("invalid private key: {e}")))?
            .with_chain_id(Some(POLYGON));

        let expected = Address::from_str(&cfg.expected_signer_address)
            .map_err(|e| BotError::AuthFailed(format!("invalid signer address: {e}")))?;
        if signer.address() != expected {
            return Err(BotError::AuthFailed(
                "private key does not match POLYMARKET_SIGNER_ADDRESS".to_string(),
            ));
        }

        let api_key = Uuid::parse_str(&cfg.api_key)
            .map_err(|e| BotError::AuthFailed(format!("invalid API key UUID: {e}")))?;
        let credentials = Credentials::new(api_key, cfg.api_secret, cfg.api_passphrase);
        let host = if cfg.host.trim().is_empty() {
            DEFAULT_CLOB_HOST
        } else {
            cfg.host.trim()
        };

        let clob_config = ClobConfig::builder().use_server_time(true).build();
        let base = Client::new(host, clob_config)
            .map_err(|e| BotError::Http(format!("create official CLOB client: {e}")))?;
        let mut auth = base
            .authentication_builder(&signer)
            .credentials(credentials)
            .signature_type(cfg.signature_type.sdk());

        let explicit_funder = cfg
            .funder_address
            .as_deref()
            .map(Address::from_str)
            .transpose()
            .map_err(|e| BotError::AuthFailed(format!("invalid funder address: {e}")))?;

        if cfg.signature_type == WalletSignatureType::Eoa {
            if let Some(funder) = explicit_funder {
                if funder != signer.address() {
                    return Err(BotError::AuthFailed(
                        "EOA funder must equal signer address".to_string(),
                    ));
                }
            }
        } else if let Some(funder) = explicit_funder {
            auth = auth.funder(funder);
        }

        let account_address =
            resolve_account_address(signer.address(), cfg.signature_type, explicit_funder)?;
        let client = auth
            .authenticate()
            .await
            .map_err(|e| BotError::AuthFailed(format!("official CLOB authentication: {e}")))?;

        Ok(Self {
            signer,
            client,
            account_address,
        })
    }

    pub fn account_address(&self) -> String {
        self.account_address.to_checksum(None)
    }

    pub fn signer_address(&self) -> String {
        self.signer.address().to_checksum(None)
    }

    pub async fn preflight(&self, token_id: &TokenId) -> Result<ExecutionPreflight, BotError> {
        let token = parse_token_id(token_id)?;
        let collateral = self
            .client
            .balance_allowance(
                BalanceAllowanceRequest::builder()
                    .asset_type(AssetType::Collateral)
                    .build(),
            )
            .await
            .map_err(|e| BotError::Http(format!("collateral balance/allowance: {e}")))?;
        let conditional = self
            .client
            .balance_allowance(
                BalanceAllowanceRequest::builder()
                    .asset_type(AssetType::Conditional)
                    .token_id(token)
                    .build(),
            )
            .await
            .map_err(|e| BotError::Http(format!("conditional balance/allowance: {e}")))?;
        let closed_only = self
            .client
            .closed_only_mode()
            .await
            .map_err(|e| BotError::Http(format!("closed-only status: {e}")))?
            .closed_only;

        let collateral_allowance = max_allowance(collateral.allowances.values());
        let conditional_allowance = max_allowance(conditional.allowances.values());
        Ok(ExecutionPreflight {
            account_address: self.account_address(),
            collateral_balance: collateral.balance.to_string(),
            collateral_allowance_present: collateral_allowance
                .as_deref()
                .is_some_and(decimal_is_positive),
            collateral_allowance,
            conditional_balance: conditional.balance.to_string(),
            conditional_allowance_present: conditional_allowance
                .as_deref()
                .is_some_and(decimal_is_positive),
            conditional_allowance,
            closed_only,
        })
    }

    pub async fn prepare_limit_order(
        &self,
        intent: &OrderIntent,
    ) -> Result<PreparedOrder, BotError> {
        intent
            .validate()
            .map_err(|e| BotError::Internal(format!("invalid order intent: {e}")))?;

        let token_id = parse_token_id(&intent.token_id)?;
        let price = decimal_from_price(intent.price)?;
        let size = decimal_from_qty(intent.qty)?;
        let side = match intent.side {
            Side::Bid => ClobSide::Buy,
            Side::Ask => ClobSide::Sell,
        };
        let order_type = match intent.time_in_force {
            TimeInForce::GoodTilCancelled => OrderType::GTC,
            TimeInForce::GoodTilDate => OrderType::GTD,
            TimeInForce::FillOrKill => OrderType::FOK,
            TimeInForce::FillAndKill => OrderType::FAK,
        };

        let mut builder = self
            .client
            .limit_order()
            .token_id(token_id)
            .side(side)
            .price(price)
            .size(size)
            .order_type(order_type)
            .post_only(matches!(intent.liquidity, LiquidityIntent::Maker));

        if let Some(expires_at) = intent.expires_at {
            let millis = i64::try_from(expires_at.as_ms())
                .map_err(|_| BotError::Internal("expiration timestamp overflow".to_string()))?;
            let expiration = polymarket_client_sdk_v2::types::DateTime::<
                polymarket_client_sdk_v2::types::Utc,
            >::from_timestamp_millis(millis)
            .ok_or_else(|| BotError::Internal("invalid GTD expiration".to_string()))?;
            builder = builder.expiration(expiration);
        }

        let signable = builder
            .build()
            .await
            .map_err(|e| BotError::Http(format!("build order: {e}")))?;
        let signed = self
            .client
            .sign(&self.signer, signable)
            .await
            .map_err(|e| BotError::AuthFailed(format!("sign order: {e}")))?;
        let encoded = serde_json::to_vec(&signed)
            .map_err(|e| BotError::Json(format!("serialize signed order identity: {e}")))?;
        let fingerprint = hex::encode(Sha256::digest(encoded));
        Ok(PreparedOrder {
            signed,
            fingerprint,
        })
    }

    pub async fn submit_prepared_order(
        &self,
        prepared: PreparedOrder,
    ) -> Result<ExecutionReceipt, BotError> {
        let response = self
            .client
            .post_order(prepared.signed)
            .await
            .map_err(|e| BotError::Http(format!("post signed order once: {e}")))?;

        Ok(ExecutionReceipt {
            order_id: response.order_id,
            status: format!("{:?}", response.status),
            success: response.success,
            error_message: response.error_msg,
            trade_ids: response.trade_ids,
        })
    }

    pub async fn submit_limit_order(
        &self,
        intent: &OrderIntent,
    ) -> Result<ExecutionReceipt, BotError> {
        let prepared = self.prepare_limit_order(intent).await?;
        self.submit_prepared_order(prepared).await
    }

    pub async fn cancel_order(&self, order_id: &str) -> Result<CancelReceipt, BotError> {
        if order_id.trim().is_empty() {
            return Err(BotError::Internal("order id is empty".to_string()));
        }
        let response = self
            .client
            .cancel_order(order_id)
            .await
            .map_err(|e| BotError::Http(format!("cancel order: {e}")))?;
        let canceled = response.canceled.iter().any(|id| id == order_id);
        let reason = response.not_canceled.get(order_id).cloned();
        Ok(CancelReceipt {
            order_id: order_id.to_string(),
            canceled,
            reason,
        })
    }
}

fn resolve_account_address(
    signer: Address,
    signature_type: WalletSignatureType,
    explicit_funder: Option<Address>,
) -> Result<Address, BotError> {
    match signature_type {
        WalletSignatureType::Eoa => Ok(signer),
        WalletSignatureType::Proxy => explicit_funder
            .or_else(|| derive_proxy_wallet(signer, POLYGON))
            .ok_or_else(|| BotError::AuthFailed("unable to derive proxy funder".to_string())),
        WalletSignatureType::GnosisSafe => explicit_funder
            .or_else(|| derive_safe_wallet(signer, POLYGON))
            .ok_or_else(|| BotError::AuthFailed("unable to derive Safe funder".to_string())),
        WalletSignatureType::Poly1271 => explicit_funder.ok_or_else(|| {
            BotError::AuthFailed("Poly1271 requires an explicit funder address".to_string())
        }),
    }
}

fn parse_token_id(token_id: &TokenId) -> Result<U256, BotError> {
    U256::from_str(token_id.as_str())
        .map_err(|e| BotError::Internal(format!("invalid token id: {e}")))
}

fn decimal_from_price(value: Price) -> Result<Decimal, BotError> {
    decimal_from_fixed(value.to_string(), "price")
}

fn decimal_from_qty(value: Qty) -> Result<Decimal, BotError> {
    decimal_from_fixed(value.to_string(), "quantity")
}

fn required_amount(intent: &OrderIntent) -> Result<Decimal, BotError> {
    match intent.side {
        Side::Bid => Ok(decimal_from_price(intent.price)? * decimal_from_qty(intent.qty)?),
        Side::Ask => decimal_from_qty(intent.qty),
    }
}

fn max_allowance<'a>(values: impl Iterator<Item = &'a String>) -> Option<String> {
    let mut maximum: Option<Decimal> = None;
    for value in values {
        let Ok(parsed) = Decimal::from_str(value) else {
            continue;
        };
        if maximum.as_ref().is_none_or(|current| parsed > *current) {
            maximum = Some(parsed);
        }
    }
    maximum.map(|value| value.to_string())
}

fn decimal_from_fixed(value: String, label: &str) -> Result<Decimal, BotError> {
    let normalized = value.trim_end_matches('0').trim_end_matches('.');
    let text = if normalized.is_empty() {
        "0"
    } else {
        normalized
    };
    Decimal::from_str(text).map_err(|e| BotError::Internal(format!("invalid {label} decimal: {e}")))
}

fn decimal_is_positive(value: &str) -> bool {
    value.chars().any(|c| matches!(c, '1'..='9'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_type_parsing_is_explicit() {
        assert_eq!("eoa".parse(), Ok(WalletSignatureType::Eoa));
        assert_eq!("1".parse(), Ok(WalletSignatureType::Proxy));
        assert_eq!("safe".parse(), Ok(WalletSignatureType::GnosisSafe));
        assert_eq!("1271".parse(), Ok(WalletSignatureType::Poly1271));
        assert!("unknown".parse::<WalletSignatureType>().is_err());
    }

    #[test]
    fn fixed_point_decimal_drops_only_trailing_zeroes() {
        assert_eq!(
            decimal_from_price(Price::from_f64(0.55))
                .unwrap()
                .to_string(),
            "0.55"
        );
        assert_eq!(
            decimal_from_qty(Qty::from_f64(2.0)).unwrap().to_string(),
            "2"
        );
    }

    #[test]
    fn allowance_zero_detection_is_conservative() {
        assert!(!decimal_is_positive("0"));
        assert!(!decimal_is_positive("0.000"));
        assert!(decimal_is_positive("100000000000000000000000000000"));
    }

    #[test]
    fn eoa_account_address_is_signer() {
        let signer = Address::from_str("0x0000000000000000000000000000000000000001").unwrap();
        assert_eq!(
            resolve_account_address(signer, WalletSignatureType::Eoa, None).unwrap(),
            signer
        );
    }

    #[test]
    fn preflight_readiness_fails_closed() {
        let mut preflight = ExecutionPreflight {
            account_address: "0x1".to_string(),
            collateral_balance: "10".to_string(),
            collateral_allowance_present: true,
            collateral_allowance: Some("10".to_string()),
            conditional_balance: "5".to_string(),
            conditional_allowance_present: true,
            conditional_allowance: Some("5".to_string()),
            closed_only: false,
        };
        assert!(preflight.buy_ready());
        assert!(preflight.sell_ready());
        preflight.closed_only = true;
        assert!(!preflight.buy_ready());
        assert!(!preflight.sell_ready());
        preflight.closed_only = false;
        preflight.collateral_allowance_present = false;
        assert!(!preflight.buy_ready());
    }

    fn test_signer() -> (String, Address) {
        let key = "11".repeat(32);
        let signer = PrivateKeySigner::from_str(&key).unwrap();
        (key, signer.address())
    }

    #[tokio::test]
    async fn signer_address_mismatch_fails_before_authentication() {
        let (private_key, _) = test_signer();
        let result = PolymarketSdkExecution::connect(SdkExecutionConfig {
            host: SdkExecutionConfig::default_host(),
            api_key: "00000000-0000-0000-0000-000000000000".to_string(),
            api_secret: "test".to_string(),
            api_passphrase: "test".to_string(),
            private_key,
            expected_signer_address: "0x0000000000000000000000000000000000000001".to_string(),
            funder_address: None,
            signature_type: WalletSignatureType::Eoa,
        })
        .await;
        assert!(
            matches!(result, Err(BotError::AuthFailed(message)) if message.contains("does not match"))
        );
    }

    #[tokio::test]
    async fn eoa_funder_mismatch_fails_before_authentication() {
        let (private_key, signer) = test_signer();
        let result = PolymarketSdkExecution::connect(SdkExecutionConfig {
            host: SdkExecutionConfig::default_host(),
            api_key: "00000000-0000-0000-0000-000000000000".to_string(),
            api_secret: "test".to_string(),
            api_passphrase: "test".to_string(),
            private_key,
            expected_signer_address: signer.to_checksum(None),
            funder_address: Some("0x0000000000000000000000000000000000000002".to_string()),
            signature_type: WalletSignatureType::Eoa,
        })
        .await;
        assert!(
            matches!(result, Err(BotError::AuthFailed(message)) if message.contains("EOA funder"))
        );
    }
}
