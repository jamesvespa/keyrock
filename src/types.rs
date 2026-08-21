//! Core domain types.
//!
//! Prices and quantities are fixed-point `u64` values scaled by 1e8, parsed
//! directly from the decimal strings both exchanges send. This keeps the hot
//! path free of floating point: comparisons are exact integer comparisons and
//! there are no rounding artifacts. Conversion to `f64` happens only at the
//! gRPC boundary, where the (given) proto schema mandates `double`.

use arrayvec::ArrayVec;

/// Fixed-point scale: 8 decimal places, enough for Binance/Bitstamp spot
/// tick sizes and amount precision.
pub const SCALE: u64 = 100_000_000;
const MAX_FRAC_DIGITS: u32 = 8;

/// Depth we retain per exchange feed (Binance's partial-book stream caps at 20).
pub const FEED_DEPTH: usize = 20;

/// Parse a decimal string such as `"0.06823311"` into a fixed-point `u64`.
///
/// Fractional digits beyond 8 are truncated. Returns `None` on empty/malformed
/// input or overflow. Hand-rolled so parsing never routes through `f64`.
pub fn parse_fixed(s: &str) -> Option<u64> {
    let bytes = s.as_bytes();
    let (int_part, frac_part) = match bytes.iter().position(|&b| b == b'.') {
        Some(dot) => (&bytes[..dot], &bytes[dot + 1..]),
        None => (bytes, &[][..]),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }

    let mut value: u64 = 0;
    for &b in int_part {
        let digit = (b as char).to_digit(10)? as u64;
        value = value.checked_mul(10)?.checked_add(digit)?;
    }
    value = value.checked_mul(SCALE)?;

    let mut frac: u64 = 0;
    let mut digits: u32 = 0;
    for &b in frac_part {
        let digit = (b as char).to_digit(10)?;
        if digits < MAX_FRAC_DIGITS {
            frac = frac * 10 + digit as u64;
            digits += 1;
        }
        // digits beyond the 8th are validated but truncated
    }
    frac *= 10u64.pow(MAX_FRAC_DIGITS - digits);

    value.checked_add(frac)
}

/// Convert a fixed-point value to `f64` (gRPC boundary only).
pub fn fixed_to_f64(v: u64) -> f64 {
    v as f64 / SCALE as f64
}

/// Fixed-point price.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Px(pub u64);

/// Fixed-point quantity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Qty(pub u64);

/// Source exchange, kept as a niche-sized enum so `Level` stays `Copy` and
/// exchange names are `&'static str` (no per-level string allocation).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Exchange {
    Binance,
    Bitstamp,
}

impl Exchange {
    pub const COUNT: usize = 2;

    pub fn name(self) -> &'static str {
        match self {
            Exchange::Binance => "binance",
            Exchange::Bitstamp => "bitstamp",
        }
    }

    pub fn index(self) -> usize {
        self as usize
    }
}

/// One price level. 24 bytes, `Copy`, no heap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Level {
    pub price: Px,
    pub qty: Qty,
    pub exchange: Exchange,
}

/// A top-of-book snapshot from a single exchange.
///
/// Both sides are stored best-first (bids: highest price first; asks: lowest
/// price first) in fixed-capacity, stack-allocated arrays.
#[derive(Clone, Debug, Default)]
pub struct BookSnapshot {
    pub bids: ArrayVec<Level, FEED_DEPTH>,
    pub asks: ArrayVec<Level, FEED_DEPTH>,
}

impl BookSnapshot {
    /// Exchanges document their feeds as sorted; verify cheaply and repair if
    /// a malformed frame ever violates that, so the merge invariant holds.
    pub fn ensure_sorted(&mut self) {
        if !self.bids.windows(2).all(|w| w[0].price >= w[1].price) {
            self.bids
                .sort_unstable_by_key(|l| std::cmp::Reverse(l.price));
        }
        if !self.asks.windows(2).all(|w| w[0].price <= w[1].price) {
            self.asks.sort_unstable_by_key(|l| l.price);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_integers_and_decimals() {
        assert_eq!(parse_fixed("0"), Some(0));
        assert_eq!(parse_fixed("1"), Some(SCALE));
        assert_eq!(parse_fixed("8491.25"), Some(8491_25000000));
        assert_eq!(parse_fixed("0.06823311"), Some(6823311));
        assert_eq!(parse_fixed(".5"), Some(50_000_000));
        assert_eq!(parse_fixed("5."), Some(5 * SCALE));
    }

    #[test]
    fn truncates_beyond_eight_decimals() {
        assert_eq!(parse_fixed("0.123456789"), Some(12345678));
    }

    #[test]
    fn rejects_malformed_input() {
        assert_eq!(parse_fixed(""), None);
        assert_eq!(parse_fixed("."), None);
        assert_eq!(parse_fixed("-1"), None);
        assert_eq!(parse_fixed("1e5"), None);
        assert_eq!(parse_fixed("12a.3"), None);
        assert_eq!(parse_fixed("0.12x"), None);
    }

    #[test]
    fn rejects_overflow() {
        assert_eq!(parse_fixed("999999999999999999999"), None);
    }

    #[test]
    fn round_trips_to_f64() {
        assert_eq!(fixed_to_f64(parse_fixed("8491.25").unwrap()), 8491.25);
        assert_eq!(fixed_to_f64(parse_fixed("0.00000001").unwrap()), 1e-8);
    }

    #[test]
    fn repairs_unsorted_snapshot() {
        let level = |p: u64| Level {
            price: Px(p),
            qty: Qty(1),
            exchange: Exchange::Binance,
        };
        let mut snap = BookSnapshot::default();
        snap.bids.extend([level(1), level(3), level(2)]);
        snap.asks.extend([level(5), level(4)]);
        snap.ensure_sorted();
        let bid_prices: Vec<u64> = snap.bids.iter().map(|l| l.price.0).collect();
        let ask_prices: Vec<u64> = snap.asks.iter().map(|l| l.price.0).collect();
        assert_eq!(bid_prices, [3, 2, 1]);
        assert_eq!(ask_prices, [4, 5]);
    }
}
