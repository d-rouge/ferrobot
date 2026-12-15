//! Exchange quantity-precision helpers (`f64`), reproduced bit-for-bit from
//! `sampleBot/src/safety/quantity.ts`.
//!
//! These mirror the reference implementation's `number` arithmetic exactly:
//! floor-to-grid quantization with a `1e-9` float guard, half-quantum
//! comparisons, and a `1e-12` tolerance floor for very fine markets. They are
//! the grid rules shared by the paper model, risk sizing and safety
//! reconciliation; the parity-sensitive `f64` paths use them verbatim.

use core::fmt;

/// A precision/quantity validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuantityError(pub String);

impl fmt::Display for QuantityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for QuantityError {}

/// One quantum for the given size precision (`10^-sizeDecimals`).
pub fn quantity_quantum(size_decimals: u8) -> f64 {
    10f64.powi(-(size_decimals as i32))
}

/// Half a quantum, with a floor for very fine markets.
pub fn quantity_tolerance(size_decimals: u8) -> f64 {
    (1e-12_f64).max(quantity_quantum(size_decimals) / 2.0)
}

/// True when two quantities differ by at most half a quantum.
pub fn quantities_match(left: f64, right: f64, size_decimals: u8) -> bool {
    left.is_finite()
        && right.is_finite()
        && (left - right).abs() <= quantity_tolerance(size_decimals)
}

/// Floor to the exchange grid without losing a quantum to float rounding.
///
/// Mirrors the reference `quantizeQuantity`: `floor(value * 10^d + 1e-9) / 10^d`.
pub fn quantize_quantity(value: f64, size_decimals: u8) -> Result<f64, QuantityError> {
    if !value.is_finite() || value < 0.0 {
        return Err(QuantityError("Invalid quantity".to_string()));
    }
    let scale = 10f64.powi(size_decimals as i32);
    Ok((value * scale + 1e-9).floor() / scale)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn quantum_and_tolerance() {
        assert_eq!(quantity_quantum(5), 1e-5);
        assert_eq!(quantity_tolerance(5), 5e-6);
        assert_eq!(quantity_tolerance(8), 5e-9);
        assert_eq!(quantity_tolerance(16), 1e-12);
    }

    #[test]
    fn quantize_floors_to_the_grid() {
        assert_eq!(quantize_quantity(0.123456, 5).unwrap(), 0.12345);
        assert_eq!(quantize_quantity(0.000009, 5).unwrap(), 0.00000);
        assert!(quantize_quantity(-1.0, 5).is_err());
        assert!(quantize_quantity(f64::NAN, 5).is_err());
    }

    #[test]
    fn match_uses_half_quantum() {
        assert!(quantities_match(1.000000004, 1.0, 8));
        assert!(!quantities_match(1.000000010, 1.0, 8));
    }
}
