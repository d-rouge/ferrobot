#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! Shared candle-history cache and renewable retention leases.
//!
//! Ported from `sampleBot/src/market-data` (`candle-window.ts`,
//! `candle-cache.service.ts`). The deterministic core — window boundaries,
//! OHLC validation, retention sizing and the canonical candle revision — is
//! reproduced here so the cache paging contract and retention formula match the
//! reference bit-for-bit (`ARCHITECTURE.md` §8). The database-backed store and
//! lease operations are the adapter layer.

pub mod dataset;

use core::fmt;
use core::fmt::Write as _;

use sha2::{Digest, Sha256};

/// Consumer lease duration (five minutes).
pub const CONSUMER_LEASE_MS: i64 = 5 * 60_000;
/// Extra retention grace beyond the required bars (one hour).
pub const RETENTION_GRACE_MS: i64 = 60 * 60_000;

/// A candle interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CandleInterval {
    FiveM,
    FifteenM,
}

impl CandleInterval {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FiveM => "5m",
            Self::FifteenM => "15m",
        }
    }

    pub fn duration_ms(&self) -> i64 {
        match self {
            Self::FiveM => 300_000,
            Self::FifteenM => 900_000,
        }
    }
}

/// A closed candle, matching the reference `MarketCandle`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MarketCandle {
    pub open_time: i64,
    pub close_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub trades: i64,
}

/// The aligned `[startTime, endBoundary)` window for a candle request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CandleWindow {
    pub duration: i64,
    pub start_time: i64,
    pub end_boundary: i64,
}

/// A candle-window or history-validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandleHistoryError {
    pub message: String,
    pub received_bars: usize,
}

impl CandleHistoryError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            received_bars: 0,
        }
    }

    fn with_bars(message: impl Into<String>, received_bars: usize) -> Self {
        Self {
            message: message.into(),
            received_bars,
        }
    }
}

impl fmt::Display for CandleHistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CandleHistoryError {}

/// Compute the aligned `[startTime, endBoundary)` window for `count` candles.
pub fn candle_window(
    interval: CandleInterval,
    count: usize,
    now: i64,
) -> Result<CandleWindow, CandleHistoryError> {
    if !(1..=500).contains(&count) {
        return Err(CandleHistoryError::new(
            "Candle count must be between 1 and 500",
        ));
    }
    let duration = interval.duration_ms();
    if now < duration {
        return Err(CandleHistoryError::new("Invalid interval or timestamp"));
    }
    let end_boundary = now / duration * duration;
    let start_time = end_boundary - count as i64 * duration;
    if start_time < 0 {
        return Err(CandleHistoryError::new(
            "Requested history precedes the Unix epoch",
        ));
    }
    Ok(CandleWindow {
        duration,
        start_time,
        end_boundary,
    })
}

/// Validate a window of closed candles: exact count, continuity and valid OHLC.
pub fn validate_candle_window(
    candles: &[MarketCandle],
    interval: CandleInterval,
    count: usize,
    now: i64,
) -> Result<(), CandleHistoryError> {
    let window = candle_window(interval, count, now)?;
    if candles.len() != count {
        return Err(CandleHistoryError::with_bars(
            format!(
                "Incomplete {} history: expected {count} candles, received {}",
                interval.as_str(),
                candles.len()
            ),
            candles.len(),
        ));
    }
    for (index, candle) in candles.iter().enumerate() {
        let open_time = window.start_time + index as i64 * window.duration;
        if candle.open_time != open_time || candle.close_time != open_time + window.duration {
            return Err(CandleHistoryError::with_bars(
                format!(
                    "Discontinuous or incomplete {} candle at {open_time}",
                    interval.as_str()
                ),
                candles.len(),
            ));
        }
        let valid_ohlc = candle.open.is_finite()
            && candle.open > 0.0
            && candle.high.is_finite()
            && candle.high > 0.0
            && candle.low.is_finite()
            && candle.low > 0.0
            && candle.close.is_finite()
            && candle.close > 0.0
            && candle.volume.is_finite()
            && candle.volume >= 0.0
            && candle.trades >= 0
            && candle.low <= candle.open.min(candle.close)
            && candle.high >= candle.open.max(candle.close)
            && candle.low <= candle.high;
        if !valid_ohlc {
            return Err(CandleHistoryError::new(format!(
                "Invalid {} candle OHLC or trade count at {open_time}",
                interval.as_str()
            )));
        }
    }
    Ok(())
}

/// Retention for a timeframe, from `(requiredBars + max(2, ceil(requiredBars * 0.1)))`
/// bars plus the one-hour grace.
pub fn candle_retention_ms(
    interval: CandleInterval,
    required_bars: usize,
) -> Result<i64, CandleHistoryError> {
    if !(1..=500).contains(&required_bars) {
        return Err(CandleHistoryError::new(
            "Invalid candle retention requirement",
        ));
    }
    let bars = required_bars as i64 + (2_i64).max((required_bars as f64 * 0.1).ceil() as i64);
    Ok(bars * interval.duration_ms() + RETENTION_GRACE_MS)
}

/// The canonical candle revision: SHA-256 of the `JSON.stringify` of the candle,
/// with the reference field order.
pub fn candle_revision(candle: &MarketCandle) -> String {
    let json = format!(
        r#"{{"openTime":{},"closeTime":{},"open":{},"high":{},"low":{},"close":{},"volume":{},"trades":{}}}"#,
        js_number(candle.open_time as f64),
        js_number(candle.close_time as f64),
        js_number(candle.open),
        js_number(candle.high),
        js_number(candle.low),
        js_number(candle.close),
        js_number(candle.volume),
        candle.trades,
    );
    let digest = Sha256::digest(json.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Format an `f64` the way the reference `JSON.stringify` does for this range
/// (whole numbers without a trailing `.0`).
fn js_number(value: f64) -> String {
    let text = value.to_string();
    if text.ends_with(".0") {
        text.trim_end_matches(".0").to_string()
    } else {
        text
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;

    fn candle(open_time: i64, duration: i64) -> MarketCandle {
        MarketCandle {
            open_time,
            close_time: open_time + duration,
            open: 100.0,
            high: 110.0,
            low: 90.0,
            close: 105.0,
            volume: 10.0,
            trades: 2,
        }
    }

    #[test]
    fn retention_matches_the_reference_baselines() {
        assert_eq!(
            candle_retention_ms(CandleInterval::FifteenM, 200).unwrap(),
            56 * 3_600_000
        );
        assert_eq!(
            candle_retention_ms(CandleInterval::FiveM, 120).unwrap(),
            12 * 3_600_000
        );
        assert!(candle_retention_ms(CandleInterval::FiveM, 501).is_err());
    }

    #[test]
    fn window_is_aligned_and_bounded() {
        let window = candle_window(CandleInterval::FiveM, 10, 1_800_000_060_000).unwrap();
        assert_eq!(window.end_boundary, 1_800_000_000_000);
        assert_eq!(window.start_time, 1_800_000_000_000 - 10 * 300_000);
        assert!(candle_window(CandleInterval::FiveM, 501, 1_800_000_000_000).is_err());
        assert!(candle_window(CandleInterval::FiveM, 2, 0).is_err());
    }

    #[test]
    fn validates_a_well_formed_window() {
        let candles: Vec<MarketCandle> = (0..10)
            .map(|index| candle(1_800_000_000_000 - 10 * 300_000 + index * 300_000, 300_000))
            .collect();
        assert!(
            validate_candle_window(&candles, CandleInterval::FiveM, 10, 1_800_000_000_000).is_ok()
        );
    }

    #[test]
    fn rejects_incomplete_and_discontinuous_windows() {
        let mut candles: Vec<MarketCandle> = (0..10)
            .map(|index| candle(1_800_000_000_000 - 10 * 300_000 + index * 300_000, 300_000))
            .collect();
        let incomplete = &candles[..9];
        let err = validate_candle_window(incomplete, CandleInterval::FiveM, 10, 1_800_000_000_000)
            .unwrap_err();
        assert!(err.message.contains("Incomplete"), "{}", err.message);

        candles[4].open_time += 1;
        let err = validate_candle_window(&candles, CandleInterval::FiveM, 10, 1_800_000_000_000)
            .unwrap_err();
        assert!(err.message.contains("Discontinuous"), "{}", err.message);
    }

    #[test]
    fn rejects_invalid_ohlc() {
        let mut candles: Vec<MarketCandle> = (0..10)
            .map(|index| candle(1_800_000_000_000 - 10 * 300_000 + index * 300_000, 300_000))
            .collect();
        candles[0].high = 99.0; // below the open/close
        let err = validate_candle_window(&candles, CandleInterval::FiveM, 10, 1_800_000_000_000)
            .unwrap_err();
        assert!(err.message.contains("OHLC"), "{}", err.message);
    }

    #[test]
    fn revision_is_deterministic_and_content_sensitive() {
        let a = candle(1_800_000_000_000, 300_000);
        let mut b = a;
        b.close = 106.0;
        assert_eq!(candle_revision(&a), candle_revision(&a));
        assert_ne!(candle_revision(&a), candle_revision(&b));
        assert_eq!(candle_revision(&a).len(), 64);
    }

    #[test]
    fn revision_matches_the_reference_hash() {
        // The reference `candleRevision` for open 100 / high 110 / low 90 /
        // close 105 / volume 10 / trades 2 at the aligned open time.
        let candle = MarketCandle {
            open_time: 1_799_999_700_000,
            close_time: 1_800_000_000_000,
            open: 100.0,
            high: 110.0,
            low: 90.0,
            close: 105.0,
            volume: 10.0,
            trades: 2,
        };
        assert_eq!(
            candle_revision(&candle),
            "efea2bc67a5773f52674d2f81068aa43f50fae9cb3a87b4ebbdf025a3e3163e5"
        );
    }
}
