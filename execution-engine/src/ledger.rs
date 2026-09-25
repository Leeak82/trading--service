use crate::value::Value;
use core_types::{
    numeric::{Price, Qty, Timestamp},
    order::{FillEvent, MarketId, Side, TokenId},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use thiserror::Error;

const MAX_PENDING_FILLS: usize = 4_096;
const MAX_SEEN_FILLS: usize = 16_384;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LedgerStatus {
    Uninitialized,
    Ready,
    Uncertain,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PositionKey {
    market_id: MarketId,
    token_id: TokenId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionSeed {
    pub qty: Qty,
    pub average_entry_price: Price,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapPosition {
    pub market_id: MarketId,
    pub token_id: TokenId,
    pub position: PositionSeed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerBootstrap {
    pub as_of: Timestamp,
    pub positions: Vec<BootstrapPosition>,
    pub realized_pnl_today: Value,
    pub daily_pnl_known: bool,
    pub fees_paid_today: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub qty: Qty,
    pub cost_basis: Value,
}

impl Position {
    pub fn average_entry_price(self) -> Option<Price> {
        if self.qty.raw() <= 0 {
            return None;
        }
        let numerator = self.cost_basis.raw().checked_mul(1_000_000_000_i128)?;
        let raw = numerator / i128::from(self.qty.raw());
        i64::try_from(raw).ok().map(Price)
    }

    pub fn unrealized_pnl(self, mark: Price) -> Result<Value, LedgerError> {
        if self.qty.raw() < 0 || mark.raw() <= 0 || mark.raw() >= 1_000_000_000 {
            return Err(LedgerError::Arithmetic(
                "invalid position or mark price".to_string(),
            ));
        }
        let marked = Value::from_price_qty(mark, self.qty).map_err(LedgerError::Arithmetic)?;
        marked
            .checked_sub(self.cost_basis)
            .map_err(LedgerError::Arithmetic)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketExposure {
    pub market_id: MarketId,
    pub qty: Qty,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortfolioSnapshot {
    pub status: LedgerStatus,
    pub gross_exposure: Qty,
    pub market_exposures: Vec<MarketExposure>,
    pub realized_pnl_today: Value,
    pub daily_pnl_known: bool,
    pub fees_paid_today: Value,
    pub position_count: usize,
    pub fills_applied: u64,
    pub pending_fill_count: usize,
    pub last_fill_at: Option<Timestamp>,
}

impl PortfolioSnapshot {
    pub fn market_exposure(&self, market_id: &MarketId) -> Qty {
        self.market_exposures
            .iter()
            .find(|entry| &entry.market_id == market_id)
            .map(|entry| entry.qty)
            .unwrap_or(Qty::ZERO)
    }

    pub fn daily_loss_limit_reached(&self, max_daily_loss: Value) -> bool {
        if self.status != LedgerStatus::Ready || !self.daily_pnl_known || max_daily_loss.raw() < 0 {
            return true;
        }
        if max_daily_loss == Value::ZERO {
            return self.realized_pnl_today.raw() < 0;
        }
        self.realized_pnl_today.raw() <= -max_daily_loss.raw()
    }
}

impl Default for PortfolioSnapshot {
    fn default() -> Self {
        Self {
            status: LedgerStatus::Uninitialized,
            gross_exposure: Qty::ZERO,
            market_exposures: Vec::new(),
            realized_pnl_today: Value::ZERO,
            daily_pnl_known: false,
            fees_paid_today: Value::ZERO,
            position_count: 0,
            fills_applied: 0,
            pending_fill_count: 0,
            last_fill_at: None,
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum LedgerError {
    #[error("invalid position seed: {0}")]
    InvalidSeed(String),
    #[error("duplicate position seed")]
    DuplicateSeed,
    #[error("pending fill buffer exhausted")]
    PendingFillOverflow,
    #[error("sell fill exceeds known position")]
    Oversell,
    #[error("fixed-point arithmetic failed: {0}")]
    Arithmetic(String),
}

pub struct PortfolioLedger {
    status: LedgerStatus,
    positions: HashMap<PositionKey, Position>,
    realized_pnl_today: Value,
    daily_pnl_known: bool,
    fees_paid_today: Value,
    fills_applied: u64,
    pending_fills: VecDeque<FillEvent>,
    seen_fill_ids: HashSet<String>,
    seen_fill_order: VecDeque<String>,
    last_fill_at: Option<Timestamp>,
}

impl Default for PortfolioLedger {
    fn default() -> Self {
        Self::new()
    }
}

impl PortfolioLedger {
    pub fn new() -> Self {
        Self {
            status: LedgerStatus::Uninitialized,
            positions: HashMap::new(),
            realized_pnl_today: Value::ZERO,
            daily_pnl_known: false,
            fees_paid_today: Value::ZERO,
            fills_applied: 0,
            pending_fills: VecDeque::new(),
            seen_fill_ids: HashSet::new(),
            seen_fill_order: VecDeque::new(),
            last_fill_at: None,
        }
    }

    pub fn status(&self) -> LedgerStatus {
        self.status
    }

    pub fn snapshot(&self) -> PortfolioSnapshot {
        let gross_raw = self
            .positions
            .values()
            .try_fold(0_i64, |acc, p| acc.checked_add(p.qty.raw()))
            .unwrap_or(i64::MAX);

        let mut market_exposures: Vec<MarketExposure> = Vec::new();
        for (key, position) in &self.positions {
            if let Some(existing) = market_exposures
                .iter_mut()
                .find(|entry| entry.market_id == key.market_id)
            {
                existing.qty = Qty(existing.qty.raw().saturating_add(position.qty.raw()));
            } else {
                market_exposures.push(MarketExposure {
                    market_id: key.market_id.clone(),
                    qty: position.qty,
                });
            }
        }
        market_exposures.sort_by(|a, b| a.market_id.as_str().cmp(b.market_id.as_str()));

        PortfolioSnapshot {
            status: self.status,
            gross_exposure: Qty(gross_raw),
            market_exposures,
            realized_pnl_today: self.realized_pnl_today,
            daily_pnl_known: self.daily_pnl_known,
            fees_paid_today: self.fees_paid_today,
            position_count: self.positions.values().filter(|p| p.qty.raw() > 0).count(),
            fills_applied: self.fills_applied,
            pending_fill_count: self.pending_fills.len(),
            last_fill_at: self.last_fill_at,
        }
    }

    pub fn position(&self, market_id: &MarketId, token_id: &TokenId) -> Option<Position> {
        self.positions
            .get(&PositionKey {
                market_id: market_id.clone(),
                token_id: token_id.clone(),
            })
            .copied()
    }

    pub fn market_exposure(&self, market_id: &MarketId) -> Qty {
        let raw = self
            .positions
            .iter()
            .filter(|(key, _)| &key.market_id == market_id)
            .try_fold(0_i64, |acc, (_, p)| acc.checked_add(p.qty.raw()))
            .unwrap_or(i64::MAX);
        Qty(raw)
    }

    pub fn daily_loss_limit_reached(&self, max_daily_loss: Value) -> bool {
        if self.status != LedgerStatus::Ready || !self.daily_pnl_known || max_daily_loss.raw() < 0 {
            return true;
        }
        if max_daily_loss == Value::ZERO {
            return self.realized_pnl_today.raw() < 0;
        }
        self.realized_pnl_today.raw() <= -max_daily_loss.raw()
    }

    pub fn bootstrap(&mut self, bootstrap: LedgerBootstrap) -> Result<(), LedgerError> {
        let mut positions = HashMap::new();
        for item in bootstrap.positions {
            if item.position.qty.raw() < 0 {
                return Err(LedgerError::InvalidSeed(
                    "position quantity cannot be negative".to_string(),
                ));
            }
            if item.position.qty.raw() > 0
                && (item.position.average_entry_price.raw() <= 0
                    || item.position.average_entry_price.raw() >= 1_000_000_000)
            {
                return Err(LedgerError::InvalidSeed(
                    "average entry price must be strictly between 0 and 1".to_string(),
                ));
            }
            let key = PositionKey {
                market_id: item.market_id,
                token_id: item.token_id,
            };
            let cost_basis =
                Value::from_price_qty(item.position.average_entry_price, item.position.qty)
                    .map_err(LedgerError::Arithmetic)?;
            if positions
                .insert(
                    key,
                    Position {
                        qty: item.position.qty,
                        cost_basis,
                    },
                )
                .is_some()
            {
                return Err(LedgerError::DuplicateSeed);
            }
        }

        self.positions = positions;
        self.realized_pnl_today = bootstrap.realized_pnl_today;
        self.daily_pnl_known = bootstrap.daily_pnl_known;
        self.fees_paid_today = bootstrap.fees_paid_today;
        self.status = LedgerStatus::Ready;

        let mut pending = std::mem::take(&mut self.pending_fills);
        while let Some(fill) = pending.pop_front() {
            if fill.timestamp > bootstrap.as_of {
                if let Err(error) = self.apply_fill_inner(&fill) {
                    self.status = LedgerStatus::Uncertain;
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    pub fn observe_fill(&mut self, fill: FillEvent) -> Result<bool, LedgerError> {
        if self.seen_fill_ids.contains(&fill.fill_id) {
            return Ok(false);
        }
        self.remember_fill_id(fill.fill_id.clone());

        if self.status != LedgerStatus::Ready {
            if self.pending_fills.len() >= MAX_PENDING_FILLS {
                self.status = LedgerStatus::Uncertain;
                return Err(LedgerError::PendingFillOverflow);
            }
            self.pending_fills.push_back(fill);
            return Ok(true);
        }

        if let Err(error) = self.apply_fill_inner(&fill) {
            self.status = LedgerStatus::Uncertain;
            return Err(error);
        }
        Ok(true)
    }

    fn remember_fill_id(&mut self, fill_id: String) {
        self.seen_fill_ids.insert(fill_id.clone());
        self.seen_fill_order.push_back(fill_id);
        while self.seen_fill_order.len() > MAX_SEEN_FILLS {
            if let Some(expired) = self.seen_fill_order.pop_front() {
                self.seen_fill_ids.remove(&expired);
            }
        }
    }

    fn apply_fill_inner(&mut self, fill: &FillEvent) -> Result<(), LedgerError> {
        if fill.qty.raw() <= 0 || fill.price.raw() <= 0 || fill.price.raw() >= 1_000_000_000 {
            return Err(LedgerError::Arithmetic(
                "fill price/quantity outside valid range".to_string(),
            ));
        }
        let key = PositionKey {
            market_id: fill.market_id.clone(),
            token_id: fill.token_id.clone(),
        };
        let fee = match fill.fee_rate_bps {
            Some(rate) => Value::fee_from_bps(
                Value::from_price_qty(fill.price, fill.qty).map_err(LedgerError::Arithmetic)?,
                rate,
            )
            .map_err(LedgerError::Arithmetic)?,
            None => Value::ZERO,
        };

        match fill.side {
            Side::Bid => {
                let notional =
                    Value::from_price_qty(fill.price, fill.qty).map_err(LedgerError::Arithmetic)?;
                let added_cost = notional.checked_add(fee).map_err(LedgerError::Arithmetic)?;
                let position = self.positions.entry(key).or_insert(Position {
                    qty: Qty::ZERO,
                    cost_basis: Value::ZERO,
                });
                position.qty = Qty(position
                    .qty
                    .raw()
                    .checked_add(fill.qty.raw())
                    .ok_or_else(|| LedgerError::Arithmetic("quantity overflow".to_string()))?);
                position.cost_basis = position
                    .cost_basis
                    .checked_add(added_cost)
                    .map_err(LedgerError::Arithmetic)?;
            }
            Side::Ask => {
                let position = self.positions.get_mut(&key).ok_or(LedgerError::Oversell)?;
                if position.qty.raw() < fill.qty.raw() {
                    return Err(LedgerError::Oversell);
                }
                let qty_before = position.qty.raw();
                let cost_removed_raw = position
                    .cost_basis
                    .raw()
                    .checked_mul(i128::from(fill.qty.raw()))
                    .ok_or_else(|| LedgerError::Arithmetic("cost basis overflow".to_string()))?
                    / i128::from(qty_before);
                let cost_removed = Value::from_raw(cost_removed_raw);
                let proceeds =
                    Value::from_price_qty(fill.price, fill.qty).map_err(LedgerError::Arithmetic)?;
                let net_proceeds = proceeds.checked_sub(fee).map_err(LedgerError::Arithmetic)?;
                let pnl = net_proceeds
                    .checked_sub(cost_removed)
                    .map_err(LedgerError::Arithmetic)?;
                self.realized_pnl_today = self
                    .realized_pnl_today
                    .checked_add(pnl)
                    .map_err(LedgerError::Arithmetic)?;
                position.qty = Qty(position.qty.raw() - fill.qty.raw());
                position.cost_basis = position
                    .cost_basis
                    .checked_sub(cost_removed)
                    .map_err(LedgerError::Arithmetic)?;
                if position.qty.raw() == 0 {
                    position.cost_basis = Value::ZERO;
                }
            }
        }

        self.fees_paid_today = self
            .fees_paid_today
            .checked_add(fee)
            .map_err(LedgerError::Arithmetic)?;
        self.fills_applied = self.fills_applied.saturating_add(1);
        self.last_fill_at = Some(fill.timestamp);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(id: &str, side: Side, price: f64, qty: f64, ts: u64) -> FillEvent {
        FillEvent {
            fill_id: id.to_string(),
            order_id: format!("order-{id}"),
            market_id: MarketId::new("market"),
            token_id: TokenId::new("token"),
            side,
            price: Price::from_f64(price),
            qty: Qty::from_f64(qty),
            fee_rate_bps: Some(Qty::ZERO),
            timestamp: Timestamp(ts),
            trader_side: Some("TAKER".to_string()),
            is_taker: true,
        }
    }

    fn empty_bootstrap(as_of: u64) -> LedgerBootstrap {
        LedgerBootstrap {
            as_of: Timestamp(as_of),
            positions: vec![],
            realized_pnl_today: Value::ZERO,
            daily_pnl_known: true,
            fees_paid_today: Value::ZERO,
        }
    }

    #[test]
    fn starts_uninitialized_and_queues_fills() {
        let mut ledger = PortfolioLedger::new();
        assert_eq!(ledger.status(), LedgerStatus::Uninitialized);
        assert!(ledger
            .observe_fill(fill("1", Side::Bid, 0.4, 2.0, 20))
            .unwrap());
        assert_eq!(ledger.snapshot().pending_fill_count, 1);
        assert_eq!(ledger.snapshot().fills_applied, 0);
    }

    #[test]
    fn bootstrap_replays_only_newer_pending_fills() {
        let mut ledger = PortfolioLedger::new();
        ledger
            .observe_fill(fill("old", Side::Bid, 0.4, 1.0, 10))
            .unwrap();
        ledger
            .observe_fill(fill("new", Side::Bid, 0.5, 2.0, 30))
            .unwrap();
        ledger.bootstrap(empty_bootstrap(20)).unwrap();
        let position = ledger
            .position(&MarketId::new("market"), &TokenId::new("token"))
            .unwrap();
        assert_eq!(position.qty, Qty::from_f64(2.0));
        assert_eq!(ledger.snapshot().fills_applied, 1);
        assert_eq!(ledger.status(), LedgerStatus::Ready);
    }

    #[test]
    fn duplicate_fill_is_idempotent() {
        let mut ledger = PortfolioLedger::new();
        ledger.bootstrap(empty_bootstrap(0)).unwrap();
        let event = fill("same", Side::Bid, 0.4, 1.0, 1);
        assert!(ledger.observe_fill(event.clone()).unwrap());
        assert!(!ledger.observe_fill(event).unwrap());
        assert_eq!(ledger.snapshot().fills_applied, 1);
    }

    #[test]
    fn buy_then_sell_realizes_pnl() {
        let mut ledger = PortfolioLedger::new();
        ledger.bootstrap(empty_bootstrap(0)).unwrap();
        ledger
            .observe_fill(fill("buy", Side::Bid, 0.4, 2.0, 1))
            .unwrap();
        ledger
            .observe_fill(fill("sell", Side::Ask, 0.6, 1.0, 2))
            .unwrap();

        let snap = ledger.snapshot();
        assert_eq!(snap.realized_pnl_today, Value::from_raw(200_000_000));
        let position = ledger
            .position(&MarketId::new("market"), &TokenId::new("token"))
            .unwrap();
        assert_eq!(position.qty, Qty::from_f64(1.0));
        assert_eq!(position.average_entry_price(), Some(Price::from_f64(0.4)));
        assert_eq!(
            position.unrealized_pnl(Price::from_f64(0.5)).unwrap(),
            Value::from_raw(100_000_000)
        );
    }

    #[test]
    fn oversell_marks_ledger_uncertain() {
        let mut ledger = PortfolioLedger::new();
        ledger.bootstrap(empty_bootstrap(0)).unwrap();
        let result = ledger.observe_fill(fill("sell", Side::Ask, 0.5, 1.0, 1));
        assert_eq!(result, Err(LedgerError::Oversell));
        assert_eq!(ledger.status(), LedgerStatus::Uncertain);
    }

    #[test]
    fn seeded_position_counts_toward_exposure() {
        let mut ledger = PortfolioLedger::new();
        ledger
            .bootstrap(LedgerBootstrap {
                as_of: Timestamp(5),
                positions: vec![BootstrapPosition {
                    market_id: MarketId::new("market"),
                    token_id: TokenId::new("token"),
                    position: PositionSeed {
                        qty: Qty::from_f64(3.0),
                        average_entry_price: Price::from_f64(0.25),
                    },
                }],
                realized_pnl_today: Value::ZERO,
                daily_pnl_known: true,
                fees_paid_today: Value::ZERO,
            })
            .unwrap();
        assert_eq!(
            ledger.market_exposure(&MarketId::new("market")),
            Qty::from_f64(3.0)
        );
        assert_eq!(ledger.snapshot().gross_exposure, Qty::from_f64(3.0));
    }

    #[test]
    fn zero_daily_loss_limit_stops_after_first_loss() {
        let mut ledger = PortfolioLedger::new();
        ledger.bootstrap(empty_bootstrap(0)).unwrap();
        ledger
            .observe_fill(fill("buy", Side::Bid, 0.6, 1.0, 1))
            .unwrap();
        ledger
            .observe_fill(fill("sell", Side::Ask, 0.5, 1.0, 2))
            .unwrap();
        assert!(ledger.daily_loss_limit_reached(Value::ZERO));
    }

    #[test]
    fn unknown_daily_pnl_fails_closed() {
        let mut ledger = PortfolioLedger::new();
        let mut bootstrap = empty_bootstrap(0);
        bootstrap.daily_pnl_known = false;
        ledger.bootstrap(bootstrap).unwrap();
        assert!(ledger.daily_loss_limit_reached(Value::from_raw(1_000_000_000)));
        assert!(ledger
            .snapshot()
            .daily_loss_limit_reached(Value::from_raw(1_000_000_000)));
    }
}
