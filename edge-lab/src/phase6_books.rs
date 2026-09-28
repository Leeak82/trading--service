use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::phase6::ExecutableLevel;

fn decimal(value: &Value) -> Option<Decimal> {
    value.as_str()?.parse().ok()
}

fn snapshot_levels(value: &Value) -> Option<BTreeMap<Decimal, Decimal>> {
    let mut levels = BTreeMap::new();
    for level in value.as_array()? {
        let pair = level.as_array()?;
        if pair.len() != 2 {
            return None;
        }
        let price = decimal(&pair[0])?;
        let quantity = decimal(&pair[1])?;
        if price < Decimal::ZERO
            || price > Decimal::ONE
            || quantity <= Decimal::ZERO
            || levels.insert(price, quantity).is_some()
        {
            return None;
        }
    }
    Some(levels)
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct KalshiBinaryBook {
    pub yes_bids: BTreeMap<Decimal, Decimal>,
    pub no_bids: BTreeMap<Decimal, Decimal>,
    pub snapshot_seen: bool,
}

impl KalshiBinaryBook {
    pub fn apply_snapshot(&mut self, payload: &Value) -> Option<()> {
        if payload["type"].as_str()? != "orderbook_snapshot" {
            return None;
        }
        let yes = snapshot_levels(&payload["msg"]["yes_dollars_fp"])?;
        let no = snapshot_levels(&payload["msg"]["no_dollars_fp"])?;
        self.yes_bids = yes;
        self.no_bids = no;
        self.snapshot_seen = true;
        Some(())
    }

    pub fn apply_delta(&mut self, payload: &Value) -> Option<()> {
        if !self.snapshot_seen || payload["type"].as_str()? != "orderbook_delta" {
            return None;
        }
        let side = payload["msg"]["side"].as_str()?;
        let price = decimal(&payload["msg"]["price_dollars"])?;
        let delta = decimal(&payload["msg"]["delta_fp"])?;
        if !(Decimal::ZERO..=Decimal::ONE).contains(&price) || delta == Decimal::ZERO {
            return None;
        }
        let book = match side {
            "yes" => &mut self.yes_bids,
            "no" => &mut self.no_bids,
            _ => return None,
        };
        let old = book.get(&price).copied().unwrap_or(Decimal::ZERO);
        let new = old + delta;
        if new < Decimal::ZERO {
            return None;
        }
        if new == Decimal::ZERO {
            book.remove(&price);
        } else {
            book.insert(price, new);
        }
        Some(())
    }

    pub fn yes_asks(&self) -> Vec<ExecutableLevel> {
        self.no_bids
            .iter()
            .rev()
            .map(|(price, quantity)| ExecutableLevel {
                price: Decimal::ONE - *price,
                quantity: *quantity,
            })
            .collect()
    }

    pub fn no_asks(&self) -> Vec<ExecutableLevel> {
        self.yes_bids
            .iter()
            .rev()
            .map(|(price, quantity)| ExecutableLevel {
                price: Decimal::ONE - *price,
                quantity: *quantity,
            })
            .collect()
    }

    pub fn best_yes_bid(&self) -> Option<ExecutableLevel> {
        self.yes_bids
            .iter()
            .next_back()
            .map(|(price, quantity)| ExecutableLevel {
                price: *price,
                quantity: *quantity,
            })
    }

    pub fn best_no_bid(&self) -> Option<ExecutableLevel> {
        self.no_bids
            .iter()
            .next_back()
            .map(|(price, quantity)| ExecutableLevel {
                price: *price,
                quantity: *quantity,
            })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CoinbaseLevel2Book {
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub snapshot_seen: bool,
}

impl CoinbaseLevel2Book {
    pub fn apply_payload(&mut self, payload: &Value) -> Option<usize> {
        if payload["channel"].as_str()? != "l2_data" {
            return None;
        }
        let events = payload["events"].as_array()?;
        let mut next = self.clone();
        let mut changes = 0usize;

        for event in events {
            match event["type"].as_str()? {
                "snapshot" => {
                    next.bids.clear();
                    next.asks.clear();
                    next.snapshot_seen = true;
                }
                "update" if next.snapshot_seen => {}
                _ => return None,
            }
            for update in event["updates"].as_array()? {
                let side = update["side"].as_str()?;
                let price: Decimal = update["price_level"].as_str()?.parse().ok()?;
                let quantity: Decimal = update["new_quantity"].as_str()?.parse().ok()?;
                if price <= Decimal::ZERO || quantity < Decimal::ZERO {
                    return None;
                }
                let book = match side {
                    "bid" => &mut next.bids,
                    "offer" => &mut next.asks,
                    _ => return None,
                };
                if quantity == Decimal::ZERO {
                    book.remove(&price);
                } else {
                    book.insert(price, quantity);
                }
                changes = changes.saturating_add(1);
            }
        }
        *self = next;
        Some(changes)
    }

    pub fn best_bid_ask(&self) -> Option<(Decimal, Decimal)> {
        if !self.snapshot_seen {
            return None;
        }
        let bid = *self.bids.keys().next_back()?;
        let ask = *self.asks.keys().next()?;
        (bid < ask).then_some((bid, ask))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn kalshi_snapshot_reconstructs_executable_complement_asks() {
        let mut book = KalshiBinaryBook::default();
        let snapshot = json!({
            "type":"orderbook_snapshot",
            "msg":{
                "yes_dollars_fp":[["0.4000","10.00"]],
                "no_dollars_fp":[["0.5000","10.00"],["0.5500","5.00"]]
            }
        });
        book.apply_snapshot(&snapshot).unwrap();
        let asks = book.yes_asks();
        assert_eq!(asks[0].price, Decimal::new(45, 2));
        assert_eq!(asks[0].quantity, Decimal::new(5, 0));
        assert_eq!(asks[1].price, Decimal::new(50, 2));
        assert_eq!(book.no_asks()[0].price, Decimal::new(60, 2));
    }

    #[test]
    fn kalshi_delta_removes_level_and_fails_closed_on_negative_depth() {
        let mut book = KalshiBinaryBook::default();
        book.apply_snapshot(&json!({
            "type":"orderbook_snapshot",
            "msg":{"yes_dollars_fp":[["0.4000","10.00"]],"no_dollars_fp":[]}
        }))
        .unwrap();
        book.apply_delta(&json!({
            "type":"orderbook_delta",
            "msg":{"side":"yes","price_dollars":"0.4000","delta_fp":"-10.00"}
        }))
        .unwrap();
        assert!(book.yes_bids.is_empty());
        assert!(book
            .apply_delta(&json!({
                "type":"orderbook_delta",
                "msg":{"side":"yes","price_dollars":"0.4000","delta_fp":"-1.00"}
            }))
            .is_none());
        assert!(book.yes_bids.is_empty());
    }

    #[test]
    fn coinbase_level2_uses_absolute_new_quantity() {
        let mut book = CoinbaseLevel2Book::default();
        book.apply_payload(&json!({
            "channel":"l2_data",
            "events":[{
                "type":"snapshot",
                "updates":[
                    {"side":"bid","price_level":"83000.00","new_quantity":"2.0"},
                    {"side":"offer","price_level":"83001.00","new_quantity":"3.0"}
                ]
            }]
        }))
        .unwrap();
        assert_eq!(
            book.best_bid_ask(),
            Some((Decimal::new(8300000, 2), Decimal::new(8300100, 2)))
        );
        book.apply_payload(&json!({
            "channel":"l2_data",
            "events":[{
                "type":"update",
                "updates":[
                    {"side":"bid","price_level":"83000.00","new_quantity":"0"},
                    {"side":"bid","price_level":"82999.00","new_quantity":"4.0"}
                ]
            }]
        }))
        .unwrap();
        assert_eq!(
            book.best_bid_ask(),
            Some((Decimal::new(8299900, 2), Decimal::new(8300100, 2)))
        );
    }

    #[test]
    fn coinbase_update_before_snapshot_is_rejected_without_mutation() {
        let mut book = CoinbaseLevel2Book::default();
        assert!(book
            .apply_payload(&json!({
                "channel":"l2_data",
                "events":[{
                    "type":"update",
                    "updates":[{"side":"bid","price_level":"1","new_quantity":"1"}]
                }]
            }))
            .is_none());
        assert_eq!(book, CoinbaseLevel2Book::default());
    }
}
