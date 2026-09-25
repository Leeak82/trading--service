use core_types::{
    book::{BookLevel, BookSnapshot},
    numeric::{Price, Qty, Timestamp},
};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookState {
    Uninitialized,
    Synchronized,
    Invalid,
}

impl BookState {
    pub fn is_usable(self) -> bool {
        self == BookState::Synchronized
    }
}

#[derive(Debug, Clone, Default)]
pub struct LevelMap {
    levels: BTreeMap<Price, Qty>,
}

impl LevelMap {
    pub fn new() -> Self {
        Self {
            levels: BTreeMap::new(),
        }
    }
    pub fn apply(&mut self, price: Price, qty: Qty) {
        if qty.is_zero() {
            self.levels.remove(&price);
        } else {
            self.levels.insert(price, qty);
        }
    }
    pub fn to_vec_ascending(&self) -> Vec<BookLevel> {
        self.levels
            .iter()
            .map(|(&p, &q)| BookLevel::new(p, q))
            .collect()
    }
    pub fn to_vec_descending(&self) -> Vec<BookLevel> {
        self.levels
            .iter()
            .rev()
            .map(|(&p, &q)| BookLevel::new(p, q))
            .collect()
    }
    pub fn best_ascending(&self) -> Option<BookLevel> {
        self.levels
            .iter()
            .next()
            .map(|(&p, &q)| BookLevel::new(p, q))
    }
    pub fn best_descending(&self) -> Option<BookLevel> {
        self.levels
            .iter()
            .next_back()
            .map(|(&p, &q)| BookLevel::new(p, q))
    }
    pub fn len(&self) -> usize {
        self.levels.len()
    }
    pub fn is_empty(&self) -> bool {
        self.levels.is_empty()
    }
    pub fn clear(&mut self) {
        self.levels.clear();
    }
    pub fn load_snapshot(&mut self, levels: &[BookLevel]) {
        self.levels.clear();
        for l in levels {
            if !l.qty.is_zero() {
                self.levels.insert(l.price, l.qty);
            }
        }
    }
    pub fn build_snapshot(bids: &LevelMap, asks: &LevelMap, last_update_id: u64) -> BookSnapshot {
        BookSnapshot {
            bids: bids.to_vec_descending(),
            asks: asks.to_vec_ascending(),
            last_update_id,
            captured_at_ms: Timestamp::now_ms().as_ms(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn level_map_apply_and_remove() {
        let mut m = LevelMap::new();
        m.apply(Price::from_f64(0.65), Qty::from_f64(100.0));
        m.apply(Price::from_f64(0.64), Qty::from_f64(200.0));
        assert_eq!(m.len(), 2);
        m.apply(Price::from_f64(0.65), Qty::ZERO);
        assert_eq!(m.len(), 1);
    }
    #[test]
    fn level_map_descending_order() {
        let mut m = LevelMap::new();
        m.apply(Price::from_f64(0.60), Qty::from_f64(10.0));
        m.apply(Price::from_f64(0.65), Qty::from_f64(20.0));
        m.apply(Price::from_f64(0.62), Qty::from_f64(30.0));
        let v = m.to_vec_descending();
        assert_eq!(v[0].price, Price::from_f64(0.65));
    }
}
