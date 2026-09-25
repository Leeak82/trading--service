use crate::numeric::{Price, Qty};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: Price,
    pub qty: Qty,
}

impl BookLevel {
    pub fn new(price: Price, qty: Qty) -> Self {
        Self { price, qty }
    }
    pub fn is_empty(&self) -> bool {
        self.qty.is_zero()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BookSnapshot {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub last_update_id: u64,
    pub captured_at_ms: u64,
}

impl BookSnapshot {
    pub fn best_bid(&self) -> Option<&BookLevel> {
        self.bids.first()
    }
    pub fn best_ask(&self) -> Option<&BookLevel> {
        self.asks.first()
    }
    pub fn mid_price(&self) -> Option<Price> {
        let bid = self.best_bid()?.price.0;
        let ask = self.best_ask()?.price.0;
        Some(Price((bid + ask) / 2))
    }
    pub fn spread(&self) -> Option<Price> {
        let bid = self.best_bid()?.price.0;
        let ask = self.best_ask()?.price.0;
        Some(Price(ask - bid))
    }
    pub fn walk_depth(&self, depth: usize) -> (&[BookLevel], &[BookLevel]) {
        (
            &self.bids[..depth.min(self.bids.len())],
            &self.asks[..depth.min(self.asks.len())],
        )
    }
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn make_snap() -> BookSnapshot {
        BookSnapshot {
            bids: vec![
                BookLevel::new(Price::from_f64(0.65), Qty::from_f64(100.0)),
                BookLevel::new(Price::from_f64(0.64), Qty::from_f64(200.0)),
            ],
            asks: vec![
                BookLevel::new(Price::from_f64(0.66), Qty::from_f64(150.0)),
                BookLevel::new(Price::from_f64(0.67), Qty::from_f64(300.0)),
            ],
            last_update_id: 1000,
            captured_at_ms: 0,
        }
    }
    #[test]
    fn best_bid_ask() {
        let s = make_snap();
        assert_eq!(s.best_bid().unwrap().price, Price::from_f64(0.65));
        assert_eq!(s.best_ask().unwrap().price, Price::from_f64(0.66));
    }
    #[test]
    fn walk_depth_bounded() {
        let s = make_snap();
        let (b, a) = s.walk_depth(1);
        assert_eq!(b.len(), 1);
        assert_eq!(a.len(), 1);
    }
    #[test]
    fn spread() {
        assert_eq!(make_snap().spread().unwrap(), Price::from_f64(0.01));
    }
}
