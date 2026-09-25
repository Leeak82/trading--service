use core_types::numeric::{Price, Qty, SCALE};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
pub struct Value(i128);

impl Value {
    pub const ZERO: Self = Self(0);

    pub const fn from_raw(raw: i128) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> i128 {
        self.0
    }

    pub fn from_price_qty(price: Price, qty: Qty) -> Result<Self, String> {
        let product = i128::from(price.raw())
            .checked_mul(i128::from(qty.raw()))
            .ok_or_else(|| "notional overflow".to_string())?;
        Ok(Self(product / i128::from(SCALE)))
    }

    pub fn checked_add(self, other: Self) -> Result<Self, String> {
        self.0
            .checked_add(other.0)
            .map(Self)
            .ok_or_else(|| "value overflow".to_string())
    }

    pub fn checked_sub(self, other: Self) -> Result<Self, String> {
        self.0
            .checked_sub(other.0)
            .map(Self)
            .ok_or_else(|| "value overflow".to_string())
    }

    pub fn fee_from_bps(notional: Self, fee_rate_bps: Qty) -> Result<Self, String> {
        if notional.0 < 0 || fee_rate_bps.raw() < 0 {
            return Err("fee inputs must be non-negative".to_string());
        }
        let numerator = notional
            .0
            .checked_mul(i128::from(fee_rate_bps.raw()))
            .ok_or_else(|| "fee overflow".to_string())?;
        let denominator = i128::from(SCALE) * 10_000_i128;
        Ok(Self(numerator / denominator))
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scale = i128::from(SCALE);
        let negative = self.0 < 0;
        let abs = self.0.abs();
        let whole = abs / scale;
        let frac = abs % scale;
        if negative {
            write!(f, "-{whole}.{frac:09}")
        } else {
            write!(f, "{whole}.{frac:09}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notional_is_fixed_point() {
        let value = Value::from_price_qty(Price::from_f64(0.25), Qty::from_f64(4.0)).unwrap();
        assert_eq!(value, Value::from_raw(i128::from(SCALE)));
    }

    #[test]
    fn fee_bps_is_fixed_point() {
        let notional = Value::from_raw(i128::from(SCALE) * 100);
        let fee = Value::fee_from_bps(notional, Qty::from_f64(25.0)).unwrap();
        assert_eq!(fee.raw(), 250_000_000);
    }
}
