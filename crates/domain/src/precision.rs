//! Decimal precision and rounding helpers.
//!
//! These exist because the broker/venue contract is exact about quantity and
//! price precision: prices round to `tick_size`, quantities round **down** to
//! `step_size` (never up, to avoid oversizing), and quantity comparisons use
//! half a quantum to support eight-decimal markets.

use core::fmt;
use rust_decimal::Decimal;

/// Errors produced by the precision helpers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrecisionError {
    /// The quantum (`tick_size` / `step_size`) must be strictly positive.
    NonPositiveQuantum,
    /// A `Decimal` arithmetic operation overflowed.
    Overflow,
}

impl fmt::Display for PrecisionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonPositiveQuantum => write!(f, "quantum must be strictly positive"),
            Self::Overflow => write!(f, "decimal arithmetic overflow"),
        }
    }
}

impl std::error::Error for PrecisionError {}

/// Round `value` down to the nearest multiple of `quantum`.
///
/// For non-negative `value` (prices and quantities in this system are
/// non-negative), this returns the largest `n * quantum` that is `<= value`.
pub fn round_down(value: Decimal, quantum: Decimal) -> Result<Decimal, PrecisionError> {
    if quantum <= Decimal::ZERO {
        return Err(PrecisionError::NonPositiveQuantum);
    }
    let rem = value.checked_rem(quantum).ok_or(PrecisionError::Overflow)?;
    Ok(value - rem)
}

/// Round `value` to the nearest multiple of `quantum`, using half-up rounding.
///
/// Used for prices when the venue expects rounding to the tick (not floor).
pub fn round_to_nearest(value: Decimal, quantum: Decimal) -> Result<Decimal, PrecisionError> {
    if quantum <= Decimal::ZERO {
        return Err(PrecisionError::NonPositiveQuantum);
    }
    let half = quantum / Decimal::TWO;
    let shifted = value.checked_add(half).ok_or(PrecisionError::Overflow)?;
    round_down(shifted, quantum)
}

/// True when `a` and `b` differ by at most half a quantum.
///
/// Quantity comparisons across the codebase use this tolerance instead of
/// exact equality so that eight-decimal markets do not spuriously mismatch.
pub fn within_half_quantum(a: Decimal, b: Decimal, quantum: Decimal) -> bool {
    let diff = (a - b).abs();
    let half = quantum / Decimal::TWO;
    diff <= half
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn round_down_floors_to_quantum() {
        assert_eq!(round_down(d("1.005"), d("0.01")).unwrap(), d("1.00"));
        assert_eq!(round_down(d("1.000"), d("0.01")).unwrap(), d("1.00"));
        assert_eq!(round_down(d("2.5"), d("1")).unwrap(), d("2"));
    }

    #[test]
    fn round_to_nearest_half_up() {
        assert_eq!(round_to_nearest(d("1.005"), d("0.01")).unwrap(), d("1.01"));
        assert_eq!(round_to_nearest(d("1.004"), d("0.01")).unwrap(), d("1.00"));
    }

    #[test]
    fn rejects_non_positive_quantum() {
        assert_eq!(
            round_down(d("1.0"), d("0")),
            Err(PrecisionError::NonPositiveQuantum)
        );
        assert_eq!(
            round_down(d("1.0"), d("-0.1")),
            Err(PrecisionError::NonPositiveQuantum)
        );
    }

    #[test]
    fn half_quantum_comparison_tolerates_eight_decimals() {
        let q = d("0.00000001");
        assert!(within_half_quantum(d("1.000000004"), d("1.000000000"), q));
        assert!(!within_half_quantum(d("1.000000010"), d("1.000000000"), q));
    }
}
