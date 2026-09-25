use core_types::numeric::{Price, SCALE};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Probability(i64);

/// Domain name used by the decision layer for a model-produced probability.
pub type FairProbability = Probability;

impl Probability {
    pub const ZERO: Self = Self(0);
    pub const ONE: Self = Self(SCALE);
    pub fn from_raw(raw: i64) -> Result<Self, String> {
        if !(0..=SCALE).contains(&raw) {
            return Err(format!("probability out of range: {raw}"));
        }
        Ok(Self(raw))
    }
    pub fn from_price(price: Price) -> Result<Self, String> {
        Self::from_raw(price.raw())
    }
    pub fn raw(self) -> i64 {
        self.0
    }
    pub fn to_price(self) -> Price {
        Price(self.0)
    }
    pub fn complement(self) -> Self {
        Self(SCALE - self.0)
    }
}
impl fmt::Display for Probability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.9}", self.0 as f64 / SCALE as f64)
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct Edge(i64);
impl Edge {
    pub fn from_raw(raw: i64) -> Self {
        Self(raw)
    }
    pub fn raw(self) -> i64 {
        self.0
    }
    pub fn is_positive(self) -> bool {
        self.0 > 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Rate(i64);
impl Rate {
    pub const ZERO: Self = Self(0);
    pub fn from_raw(raw: i64) -> Result<Self, String> {
        if !(0..=SCALE).contains(&raw) {
            return Err(format!("rate out of range: {raw}"));
        }
        Ok(Self(raw))
    }
    pub fn raw(self) -> i64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boundaries() {
        assert_eq!(Probability::from_raw(0).unwrap(), Probability::ZERO);
        assert_eq!(Probability::from_raw(SCALE).unwrap(), Probability::ONE);
    }
    #[test]
    fn rejects_invalid() {
        assert!(Probability::from_raw(-1).is_err());
        assert!(Probability::from_raw(SCALE + 1).is_err());
    }
    #[test]
    fn conversion_exact() {
        let p = Probability::from_raw(543_210_987).unwrap();
        assert_eq!(Probability::from_price(p.to_price()).unwrap(), p);
    }
}
