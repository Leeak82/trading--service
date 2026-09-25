use core_types::{
    error::BotError,
    numeric::{Price, Qty, Timestamp},
    order::{MarketId, TokenId},
};
use execution_engine::{BootstrapPosition, LedgerBootstrap, PositionSeed, Value};
use polymarket_client_sdk_v2::{
    data::{types::request::PositionsRequest, Client as DataClient},
    types::Address,
};
use std::str::FromStr;

const POSITION_PAGE_SIZE: i32 = 500;
const MAX_POSITION_OFFSET: i32 = 10_000;

pub async fn fetch_position_bootstrap(account_address: &str) -> Result<LedgerBootstrap, BotError> {
    let user = Address::from_str(account_address)
        .map_err(|e| BotError::AuthFailed(format!("invalid account address: {e}")))?;
    let client = DataClient::default();
    let mut offset = 0_i32;
    let mut positions = Vec::new();

    loop {
        let request = PositionsRequest::builder()
            .user(user)
            .limit(POSITION_PAGE_SIZE)
            .map_err(|e| BotError::Http(format!("position page limit: {e}")))?
            .offset(offset)
            .map_err(|e| BotError::Http(format!("position page offset: {e}")))?
            .build();
        let page = client
            .positions(&request)
            .await
            .map_err(|e| BotError::Http(format!("fetch account positions: {e}")))?;

        let count = page.len();
        for position in page {
            if position.size.is_sign_negative() || position.avg_price.is_sign_negative() {
                return Err(BotError::MalformedMessage {
                    reason: "Data API returned a negative position".to_string(),
                });
            }
            if position.size.is_zero() {
                continue;
            }

            let qty = decimal_to_qty(&position.size.to_string())?;
            let average_entry_price = decimal_to_price(&position.avg_price.to_string())?;
            positions.push(BootstrapPosition {
                market_id: MarketId::new(position.condition_id.to_string()),
                token_id: TokenId::new(position.asset.to_string()),
                position: PositionSeed {
                    qty,
                    average_entry_price,
                },
            });
        }

        if count < POSITION_PAGE_SIZE as usize {
            break;
        }
        offset = offset
            .checked_add(POSITION_PAGE_SIZE)
            .ok_or_else(|| BotError::Internal("position offset overflow".to_string()))?;
        if offset > MAX_POSITION_OFFSET {
            return Err(BotError::Internal(
                "position history exceeds Data API pagination safety bound".to_string(),
            ));
        }
    }

    Ok(LedgerBootstrap {
        as_of: Timestamp::now_ms(),
        positions,
        realized_pnl_today: Value::ZERO,
        daily_pnl_known: false,
        fees_paid_today: Value::ZERO,
    })
}

fn decimal_to_qty(value: &str) -> Result<Qty, BotError> {
    value
        .parse::<Qty>()
        .map_err(|e| BotError::MalformedMessage {
            reason: format!("invalid Data API position size {value}: {e}"),
        })
}

fn decimal_to_price(value: &str) -> Result<Price, BotError> {
    let price = value
        .parse::<Price>()
        .map_err(|e| BotError::MalformedMessage {
            reason: format!("invalid Data API average price {value}: {e}"),
        })?;
    if price.raw() <= 0 || price.raw() >= 1_000_000_000 {
        return Err(BotError::MalformedMessage {
            reason: format!("Data API average price outside (0,1): {value}"),
        });
    }
    Ok(price)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_conversions_are_exact_fixed_point() {
        assert_eq!(decimal_to_qty("12.345").unwrap(), Qty::from_f64(12.345));
        assert_eq!(decimal_to_price("0.625").unwrap(), Price::from_f64(0.625));
    }

    #[test]
    fn average_price_boundaries_are_rejected() {
        assert!(decimal_to_price("0").is_err());
        assert!(decimal_to_price("1").is_err());
    }
}
