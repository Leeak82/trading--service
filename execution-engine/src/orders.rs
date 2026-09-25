use core_types::{
    numeric::{Price, Qty, Timestamp},
    order::{MarketId, OrderState, Side, TokenId},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LiquidityIntent {
    Maker,
    Taker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    GoodTilCancelled,
    GoodTilDate,
    FillOrKill,
    FillAndKill,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIntent {
    pub client_order_id: String,
    pub market_id: MarketId,
    pub token_id: TokenId,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    pub liquidity: LiquidityIntent,
    pub time_in_force: TimeInForce,
    pub created_at: Timestamp,
    pub expires_at: Option<Timestamp>,
}

impl OrderIntent {
    pub fn validate(&self) -> Result<(), OrderLifecycleError> {
        if self.client_order_id.trim().is_empty() {
            return Err(OrderLifecycleError::InvalidIntent(
                "client_order_id is empty".to_string(),
            ));
        }
        if self.price.raw() <= 0 || self.price.raw() >= 1_000_000_000 {
            return Err(OrderLifecycleError::InvalidIntent(
                "prediction-market price must be strictly between 0 and 1".to_string(),
            ));
        }
        if self.qty.raw() <= 0 {
            return Err(OrderLifecycleError::InvalidIntent(
                "order quantity must be positive".to_string(),
            ));
        }
        match (self.time_in_force, self.expires_at) {
            (TimeInForce::GoodTilDate, Some(expires_at))
                if expires_at.as_ms() > self.created_at.as_ms() => {}
            (TimeInForce::GoodTilDate, _) => {
                return Err(OrderLifecycleError::InvalidIntent(
                    "GTD orders require an expiration after creation".to_string(),
                ));
            }
            (_, Some(_)) => {
                return Err(OrderLifecycleError::InvalidIntent(
                    "expiration is only valid for GTD orders".to_string(),
                ));
            }
            (_, None) => {}
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedOrder {
    pub intent: OrderIntent,
    pub venue_order_id: Option<String>,
    pub state: OrderState,
    pub filled_qty: Qty,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum OrderLifecycleError {
    #[error("invalid order intent: {0}")]
    InvalidIntent(String),
    #[error("invalid order transition: {0}")]
    InvalidTransition(String),
    #[error("fill quantity exceeds remaining order quantity")]
    Overfill,
    #[error("quantity overflow")]
    QuantityOverflow,
}

impl ManagedOrder {
    pub fn new(intent: OrderIntent) -> Result<Self, OrderLifecycleError> {
        intent.validate()?;
        Ok(Self {
            intent,
            venue_order_id: None,
            state: OrderState::Pending,
            filled_qty: Qty::ZERO,
        })
    }

    pub fn acknowledge(&mut self, venue_order_id: String) -> Result<(), OrderLifecycleError> {
        if self.state != OrderState::Pending || venue_order_id.trim().is_empty() {
            return Err(OrderLifecycleError::InvalidTransition(
                "acknowledge requires pending state and a venue order id".to_string(),
            ));
        }
        self.venue_order_id = Some(venue_order_id);
        self.state = OrderState::Open;
        Ok(())
    }

    pub fn reject(&mut self) -> Result<(), OrderLifecycleError> {
        if self.state != OrderState::Pending {
            return Err(OrderLifecycleError::InvalidTransition(
                "only pending orders may be rejected".to_string(),
            ));
        }
        self.state = OrderState::Rejected;
        Ok(())
    }

    pub fn cancel(&mut self) -> Result<(), OrderLifecycleError> {
        if !matches!(self.state, OrderState::Open | OrderState::PartiallyFilled) {
            return Err(OrderLifecycleError::InvalidTransition(
                "only open or partially filled orders may be cancelled".to_string(),
            ));
        }
        self.state = OrderState::Cancelled;
        Ok(())
    }

    pub fn apply_fill(&mut self, qty: Qty) -> Result<(), OrderLifecycleError> {
        if !matches!(self.state, OrderState::Open | OrderState::PartiallyFilled) {
            return Err(OrderLifecycleError::InvalidTransition(
                "fill requires open or partially filled state".to_string(),
            ));
        }
        if qty.raw() <= 0 {
            return Err(OrderLifecycleError::InvalidTransition(
                "fill quantity must be positive".to_string(),
            ));
        }
        let next = self
            .filled_qty
            .raw()
            .checked_add(qty.raw())
            .ok_or(OrderLifecycleError::QuantityOverflow)?;
        if next > self.intent.qty.raw() {
            return Err(OrderLifecycleError::Overfill);
        }
        self.filled_qty = Qty(next);
        self.state = if next == self.intent.qty.raw() {
            OrderState::Filled
        } else {
            OrderState::PartiallyFilled
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent() -> OrderIntent {
        OrderIntent {
            client_order_id: "client-1".to_string(),
            market_id: MarketId::new("market"),
            token_id: TokenId::new("token"),
            side: Side::Bid,
            price: Price::from_f64(0.55),
            qty: Qty::from_f64(2.0),
            liquidity: LiquidityIntent::Maker,
            time_in_force: TimeInForce::GoodTilCancelled,
            created_at: Timestamp(1),
            expires_at: None,
        }
    }

    #[test]
    fn lifecycle_partial_then_filled() {
        let mut order = ManagedOrder::new(intent()).unwrap();
        order.acknowledge("venue-1".to_string()).unwrap();
        order.apply_fill(Qty::from_f64(0.5)).unwrap();
        assert_eq!(order.state, OrderState::PartiallyFilled);
        order.apply_fill(Qty::from_f64(1.5)).unwrap();
        assert_eq!(order.state, OrderState::Filled);
    }

    #[test]
    fn lifecycle_rejects_overfill() {
        let mut order = ManagedOrder::new(intent()).unwrap();
        order.acknowledge("venue-1".to_string()).unwrap();
        assert_eq!(
            order.apply_fill(Qty::from_f64(3.0)),
            Err(OrderLifecycleError::Overfill)
        );
    }

    #[test]
    fn lifecycle_allows_cancel_after_partial_fill() {
        let mut order = ManagedOrder::new(intent()).unwrap();
        order.acknowledge("venue-1".to_string()).unwrap();
        order.apply_fill(Qty::from_f64(0.5)).unwrap();
        order.cancel().unwrap();
        assert_eq!(order.state, OrderState::Cancelled);
        assert_eq!(order.filled_qty, Qty::from_f64(0.5));
    }

    #[test]
    fn intent_rejects_boundary_prices() {
        let mut value = intent();
        value.price = Price::ZERO;
        assert!(value.validate().is_err());
        value.price = Price::from_f64(1.0);
        assert!(value.validate().is_err());
    }

    #[test]
    fn gtd_requires_future_expiration() {
        let mut value = intent();
        value.time_in_force = TimeInForce::GoodTilDate;
        assert!(value.validate().is_err());
        value.expires_at = Some(Timestamp(1));
        assert!(value.validate().is_err());
        value.expires_at = Some(Timestamp(2));
        assert!(value.validate().is_ok());
    }

    #[test]
    fn non_gtd_rejects_expiration() {
        let mut value = intent();
        value.expires_at = Some(Timestamp(2));
        assert!(value.validate().is_err());
    }
}
