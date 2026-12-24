//! EMA/ATR pullback strategy parameters.
//!
//! Mirrors `@algo-trading/strategies` `parameters.ts`: four integer periods
//! with the same default values and the same validation messages, so an invalid
//! parameter fails with the same reason the reference implementation reports.

use core::fmt;

/// The four numeric EMA/ATR periods.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EmaAtrParameters {
    pub fast_period: u32,
    pub slow_period: u32,
    pub signal_period: u32,
    pub atr_period: u32,
}

/// Default parameters, matching `emaAtrDefaults`.
pub const EMA_ATR_DEFAULTS: EmaAtrParameters = EmaAtrParameters {
    fast_period: 20,
    slow_period: 50,
    signal_period: 20,
    atr_period: 14,
};

impl Default for EmaAtrParameters {
    fn default() -> Self {
        EMA_ATR_DEFAULTS
    }
}

/// A strategy validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrategyError(pub String);

impl StrategyError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for StrategyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StrategyError {}

/// Validate the four periods against their bounds and the slow > fast rule.
///
/// Bounds mirror the reference: fast `2..=49`, slow `3..=200`, signal `2..=100`,
/// atr `2..=100`, and `slow_period` must strictly exceed `fast_period`.
pub fn validate_ema_atr_parameters(parameters: &EmaAtrParameters) -> Result<(), StrategyError> {
    for (name, value, min, max) in [
        ("fastPeriod", parameters.fast_period, 2u32, 49u32),
        ("slowPeriod", parameters.slow_period, 3u32, 200u32),
        ("signalPeriod", parameters.signal_period, 2u32, 100u32),
        ("atrPeriod", parameters.atr_period, 2u32, 100u32),
    ] {
        if value < min || value > max {
            return Err(StrategyError::new(format!(
                "Invalid EMA/ATR parameter: {name}"
            )));
        }
    }
    if parameters.slow_period <= parameters.fast_period {
        return Err(StrategyError::new(
            "Slow EMA period must exceed fast EMA period",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        assert!(validate_ema_atr_parameters(&EMA_ATR_DEFAULTS).is_ok());
    }

    #[test]
    fn rejects_out_of_range_period() {
        let err = validate_ema_atr_parameters(&EmaAtrParameters {
            atr_period: 0,
            ..EMA_ATR_DEFAULTS
        })
        .unwrap_err();
        assert!(err.0.contains("atrPeriod"), "message: {}", err.0);
    }

    #[test]
    fn rejects_slow_not_exceeding_fast() {
        let err = validate_ema_atr_parameters(&EmaAtrParameters {
            slow_period: 20,
            ..EMA_ATR_DEFAULTS
        })
        .unwrap_err();
        assert!(err.0.contains("exceed"), "message: {}", err.0);
    }
}
