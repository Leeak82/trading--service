use serde::{Deserialize, Serialize};
use std::fmt;

pub const SCALE: i64 = 1_000_000_000;

fn parse_scaled_decimal(input: &str) -> Result<i64, String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("empty decimal".to_string());
    }

    let (negative, body) = match input.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, input),
    };
    if body.is_empty() {
        return Err("invalid decimal".to_string());
    }

    let mut parts = body.split('.');
    let whole = parts
        .next()
        .unwrap_or("0")
        .parse::<i128>()
        .map_err(|e| e.to_string())?;
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid decimal".to_string());
    }
    if fraction.len() > 9 {
        return Err("more than 9 decimal places".to_string());
    }

    let mut fractional = fraction.to_string();
    while fractional.len() < 9 {
        fractional.push('0');
    }
    let fractional = if fractional.is_empty() {
        0_i128
    } else {
        fractional.parse::<i128>().map_err(|e| e.to_string())?
    };

    let scale = i128::from(SCALE);
    let raw = whole
        .checked_mul(scale)
        .and_then(|value| value.checked_add(fractional))
        .ok_or_else(|| "fixed-point overflow".to_string())?;
    let signed = if negative { -raw } else { raw };
    i64::try_from(signed).map_err(|_| "fixed-point overflow".to_string())
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct Price(pub i64);

impl Price {
    pub const ZERO: Price = Price(0);
    pub const MAX: Price = Price(i64::MAX);

    pub fn from_f64(v: f64) -> Self {
        Price((v * SCALE as f64).round() as i64)
    }
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / SCALE as f64
    }
    pub fn raw(self) -> i64 {
        self.0
    }
    pub fn is_zero(self) -> bool {
        self.0 == 0
    }
    pub fn is_positive(self) -> bool {
        self.0 > 0
    }
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.9}", self.to_f64())
    }
}

impl std::str::FromStr for Price {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_scaled_decimal(s).map(Self)
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct Qty(pub i64);

impl Qty {
    pub const ZERO: Qty = Qty(0);
    pub fn from_f64(v: f64) -> Self {
        Qty((v * SCALE as f64).round() as i64)
    }
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / SCALE as f64
    }
    pub fn raw(self) -> i64 {
        self.0
    }
    pub fn is_zero(self) -> bool {
        self.0 == 0
    }
}

impl fmt::Display for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.9}", self.to_f64())
    }
}

impl std::str::FromStr for Qty {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_scaled_decimal(s).map(Self)
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct Timestamp(pub u64);

impl Timestamp {
    pub fn now_ms() -> Self {
        use std::time::{SystemTime, UNIX_EPOCH};
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before epoch")
            .as_millis() as u64;
        Timestamp(ms)
    }
    pub fn as_ms(self) -> u64 {
        self.0
    }
    pub fn elapsed_ms(self) -> u64 {
        Timestamp::now_ms().0.saturating_sub(self.0)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}ms", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn price_round_trip() {
        let p = Price::from_f64(0.65);
        assert!((p.to_f64() - 0.65).abs() < 1e-9);
    }
    #[test]
    fn price_ordering() {
        assert!(Price::from_f64(0.50) < Price::from_f64(0.65));
    }
    #[test]
    fn qty_round_trip() {
        let q = Qty::from_f64(100.5);
        assert!((q.to_f64() - 100.5).abs() < 1e-9);
    }
    #[test]
    fn price_from_str() {
        assert_eq!("0.65".parse::<Price>().unwrap(), Price::from_f64(0.65));
    }
    #[test]
    fn exact_nine_decimal_parse() {
        assert_eq!("0.123456789".parse::<Price>().unwrap().raw(), 123_456_789);
        assert!("0.1234567891".parse::<Price>().is_err());
    }
}
