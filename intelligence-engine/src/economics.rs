use crate::probability::{Edge, Probability, Rate};
use core_types::{
    book::{BookLevel, BookSnapshot},
    numeric::{Price, Qty, SCALE},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActionSide {
    BuyYes,
    SellYes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeSchedule {
    pub known: bool,
    pub fees_enabled: bool,
    pub taker_fee_rate: Rate,
    pub maker_fee_rate: Rate,
    pub maker_rebate_rate: Rate,
}

impl FeeSchedule {
    pub fn unknown() -> Self {
        Self {
            known: false,
            fees_enabled: false,
            taker_fee_rate: Rate::ZERO,
            maker_fee_rate: Rate::ZERO,
            maker_rebate_rate: Rate::ZERO,
        }
    }

    pub fn fee_free() -> Self {
        Self {
            known: true,
            fees_enabled: false,
            taker_fee_rate: Rate::ZERO,
            maker_fee_rate: Rate::ZERO,
            maker_rebate_rate: Rate::ZERO,
        }
    }

    pub fn taker_fee_per_share(self, price: Price) -> Price {
        if !self.fees_enabled {
            return Price::ZERO;
        }
        let p = price.raw().clamp(0, SCALE) as i128;
        let s = SCALE as i128;
        Price((self.taker_fee_rate.raw() as i128 * p * (s - p) / (s * s)) as i64)
    }

    pub fn taker_fee_total(self, price: Price, qty: Qty) -> Price {
        if !self.fees_enabled || qty.raw() <= 0 {
            return Price::ZERO;
        }
        let per_share = self.taker_fee_per_share(price).raw() as i128;
        let raw_total = per_share * qty.raw() as i128 / SCALE as i128;
        const FEE_QUANTUM_RAW: i128 = 10_000;
        let rounded = ((raw_total + FEE_QUANTUM_RAW / 2) / FEE_QUANTUM_RAW) * FEE_QUANTUM_RAW;
        Price(rounded as i64)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepthExecution {
    pub average_price: Price,
    pub requested_qty: Qty,
    pub filled_qty: Qty,
    pub worst_price: Price,
    pub levels_used: usize,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EconError {
    #[error("quantity must be positive")]
    InvalidQuantity,
    #[error("book is invalid or empty")]
    InvalidBook,
    #[error("insufficient liquidity: requested {requested}, available {available}")]
    InsufficientLiquidity { requested: i64, available: i64 },
}

fn levels_for_side(book: &BookSnapshot, side: ActionSide) -> &[BookLevel] {
    match side {
        ActionSide::BuyYes => &book.asks,
        ActionSide::SellYes => &book.bids,
    }
}

pub fn walk_depth(
    book: &BookSnapshot,
    side: ActionSide,
    requested_qty: Qty,
) -> Result<DepthExecution, EconError> {
    if requested_qty.raw() <= 0 {
        return Err(EconError::InvalidQuantity);
    }
    let levels = levels_for_side(book, side);
    if levels.is_empty() {
        return Err(EconError::InvalidBook);
    }

    let mut remaining = requested_qty.raw() as i128;
    let mut filled = 0_i128;
    let mut weighted = 0_i128;
    let mut worst = None;
    let mut used = 0_usize;

    for level in levels {
        if level.qty.raw() <= 0 || level.price.raw() <= 0 {
            continue;
        }
        let take = remaining.min(level.qty.raw() as i128);
        weighted += level.price.raw() as i128 * take;
        filled += take;
        remaining -= take;
        worst = Some(level.price);
        used += 1;
        if remaining == 0 {
            break;
        }
    }

    if remaining > 0 {
        return Err(EconError::InsufficientLiquidity {
            requested: requested_qty.raw(),
            available: filled as i64,
        });
    }

    Ok(DepthExecution {
        average_price: Price((weighted / filled) as i64),
        requested_qty,
        filled_qty: Qty(filled as i64),
        worst_price: worst.ok_or(EconError::InvalidBook)?,
        levels_used: used,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostBreakdown {
    pub gross_edge: Edge,
    pub fee_total: Price,
    pub fee_per_share: Price,
    pub slippage_per_share: Price,
    pub latency_allowance: Price,
    pub safety_buffer: Price,
    pub net_edge: Edge,
    pub execution: DepthExecution,
}

pub fn calculate_executable_edge(
    fair: Probability,
    book: &BookSnapshot,
    fee_schedule: FeeSchedule,
    side: ActionSide,
    qty: Qty,
    latency_allowance: Price,
    safety_buffer: Price,
) -> Result<CostBreakdown, EconError> {
    let execution = walk_depth(book, side, qty)?;
    let top = match side {
        ActionSide::BuyYes => book.best_ask().ok_or(EconError::InvalidBook)?.price,
        ActionSide::SellYes => book.best_bid().ok_or(EconError::InvalidBook)?.price,
    };
    let gross = match side {
        ActionSide::BuyYes => fair.raw() - top.raw(),
        ActionSide::SellYes => top.raw() - fair.raw(),
    };
    let slip = match side {
        ActionSide::BuyYes => execution.average_price.raw() - top.raw(),
        ActionSide::SellYes => top.raw() - execution.average_price.raw(),
    }
    .max(0);
    let fee_total = fee_schedule.taker_fee_total(execution.average_price, qty);
    let fee_per_share = if qty.raw() > 0 {
        Price((fee_total.raw() as i128 * SCALE as i128 / qty.raw() as i128) as i64)
    } else {
        Price::ZERO
    };
    let net = gross - fee_per_share.raw() - slip - latency_allowance.raw() - safety_buffer.raw();

    Ok(CostBreakdown {
        gross_edge: Edge::from_raw(gross),
        fee_total,
        fee_per_share,
        slippage_per_share: Price(slip),
        latency_allowance,
        safety_buffer,
        net_edge: Edge::from_raw(net),
        execution,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::book::BookLevel;

    fn book() -> BookSnapshot {
        BookSnapshot {
            bids: vec![
                BookLevel::new(Price::from_f64(0.49), Qty::from_f64(10.0)),
                BookLevel::new(Price::from_f64(0.48), Qty::from_f64(20.0)),
            ],
            asks: vec![
                BookLevel::new(Price::from_f64(0.51), Qty::from_f64(10.0)),
                BookLevel::new(Price::from_f64(0.52), Qty::from_f64(20.0)),
            ],
            last_update_id: 1,
            captured_at_ms: 1,
        }
    }

    #[test]
    fn multi_level_weighted() {
        let r = walk_depth(&book(), ActionSide::BuyYes, Qty::from_f64(20.0)).unwrap();
        assert_eq!(r.average_price, Price::from_f64(0.515));
        assert_eq!(r.levels_used, 2);
    }

    #[test]
    fn insufficient_liquidity() {
        assert!(matches!(
            walk_depth(&book(), ActionSide::BuyYes, Qty::from_f64(40.0)),
            Err(EconError::InsufficientLiquidity { .. })
        ));
    }

    #[test]
    fn zero_qty_rejected() {
        assert_eq!(
            walk_depth(&book(), ActionSide::BuyYes, Qty::ZERO),
            Err(EconError::InvalidQuantity)
        );
    }

    #[test]
    fn fee_removes_edge() {
        let fees = FeeSchedule {
            known: true,
            fees_enabled: true,
            taker_fee_rate: Rate::from_raw(70_000_000).unwrap(),
            maker_fee_rate: Rate::ZERO,
            maker_rebate_rate: Rate::ZERO,
        };
        let r = calculate_executable_edge(
            Probability::from_raw(520_000_000).unwrap(),
            &book(),
            fees,
            ActionSide::BuyYes,
            Qty::from_f64(5.0),
            Price::ZERO,
            Price::ZERO,
        )
        .unwrap();
        assert!(r.gross_edge.is_positive());
        assert!(!r.net_edge.is_positive());
    }

    #[test]
    fn latency_buffer_remove_edge() {
        let r = calculate_executable_edge(
            Probability::from_raw(530_000_000).unwrap(),
            &book(),
            FeeSchedule::fee_free(),
            ActionSide::BuyYes,
            Qty::from_f64(5.0),
            Price::from_f64(0.01),
            Price::from_f64(0.011),
        )
        .unwrap();
        assert!(!r.net_edge.is_positive());
    }

    #[test]
    fn strong_edge_survives_costs() {
        let r = calculate_executable_edge(
            Probability::from_raw(600_000_000).unwrap(),
            &book(),
            FeeSchedule::fee_free(),
            ActionSide::BuyYes,
            Qty::from_f64(15.0),
            Price::from_f64(0.005),
            Price::from_f64(0.005),
        )
        .unwrap();
        assert!(r.net_edge.is_positive());
    }

    #[test]
    fn slippage_alone_can_remove_edge() {
        let r = calculate_executable_edge(
            Probability::from_raw(515_000_000).unwrap(),
            &book(),
            FeeSchedule::fee_free(),
            ActionSide::BuyYes,
            Qty::from_f64(20.0),
            Price::ZERO,
            Price::ZERO,
        )
        .unwrap();
        assert!(r.gross_edge.is_positive());
        assert!(!r.net_edge.is_positive());
    }

    #[test]
    fn safety_buffer_alone_can_remove_edge() {
        let r = calculate_executable_edge(
            Probability::from_raw(520_000_000).unwrap(),
            &book(),
            FeeSchedule::fee_free(),
            ActionSide::BuyYes,
            Qty::from_f64(5.0),
            Price::ZERO,
            Price::from_f64(0.011),
        )
        .unwrap();
        assert!(r.gross_edge.is_positive());
        assert!(!r.net_edge.is_positive());
    }

    #[test]
    fn empty_book_is_invalid() {
        let empty = BookSnapshot::default();
        assert_eq!(
            walk_depth(&empty, ActionSide::BuyYes, Qty::from_f64(1.0)),
            Err(EconError::InvalidBook)
        );
    }

    #[test]
    fn fee_total_is_rounded_to_five_decimals() {
        let fees = FeeSchedule {
            known: true,
            fees_enabled: true,
            taker_fee_rate: Rate::from_raw(70_000_000).unwrap(),
            maker_fee_rate: Rate::ZERO,
            maker_rebate_rate: Rate::ZERO,
        };
        let total = fees.taker_fee_total(Price::from_f64(0.5), Qty::from_f64(1.0));
        assert_eq!(total.raw() % 10_000, 0);
    }
}
