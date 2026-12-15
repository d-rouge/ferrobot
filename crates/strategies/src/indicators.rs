//! EMA and ATR indicators.
//!
//! These reproduce the `@algo-trading/strategies` indicators *bit-for-bit*:
//! they use IEEE-754 `f64` exactly as the TypeScript `number` type does, with
//! an SMA seed for EMA and a Wilder seed for ATR. The `strategies` crate is the
//! one place where `f64` is used by design — it must match the reference
//! oracle's floating-point math, and indicator values are not "domain, risk or
//! journal" values (`ARCHITECTURE.md` §2).

use crate::Candle;

/// Exponential moving average with an SMA seed, one value per input.
///
/// Positions `0..period-1` are `None`; the first seeded value lands at
/// `period - 1`, exactly as the reference implementation.
pub fn ema(values: &[f64], period: usize) -> Vec<Option<f64>> {
    let mut result = vec![None; values.len()];
    if values.len() < period {
        return result;
    }
    let seed: f64 = values.iter().take(period).sum::<f64>() / period as f64;
    let mut current = seed;
    if let Some(slot) = result.get_mut(period - 1) {
        *slot = Some(seed);
    }
    for (index, value) in values.iter().enumerate().skip(period) {
        current += (value - current) * (2.0 / (period as f64 + 1.0));
        if let Some(slot) = result.get_mut(index) {
            *slot = Some(current);
        }
    }
    result
}

/// Average true range with a Wilder seed, one value per candle.
///
/// The first seeded value lands at index `period` (one true range per adjacent
/// pair), exactly as the reference implementation.
pub fn atr(candles: &[Candle], period: usize) -> Vec<Option<f64>> {
    let mut result = vec![None; candles.len()];
    if candles.len() <= period {
        return result;
    }

    let ranges: Vec<f64> = candles
        .iter()
        .zip(candles.iter().skip(1))
        .map(|(previous, current)| {
            (current.high - current.low)
                .max((current.high - previous.close).abs())
                .max((current.low - previous.close).abs())
        })
        .collect();

    let mut current = ranges.iter().take(period).sum::<f64>() / period as f64;
    if let Some(slot) = result.get_mut(period) {
        *slot = Some(current);
    }
    for index in (period + 1)..candles.len() {
        let range = match ranges.get(index - 1) {
            Some(range) => *range,
            None => break,
        };
        current = (current * (period as f64 - 1.0) + range) / period as f64;
        if let Some(slot) = result.get_mut(index) {
            *slot = Some(current);
        }
    }
    result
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

    #[test]
    fn ema_uses_sma_seed() {
        // Mirrors the reference test: ema([1,2,3,4], 3) -> [null, null, 2, 3].
        let result = ema(&[1.0, 2.0, 3.0, 4.0], 3);
        assert_eq!(result[0], None);
        assert_eq!(result[1], None);
        assert_eq!(result[2], Some(2.0));
        assert_eq!(result[3], Some(3.0));
    }

    #[test]
    fn atr_uses_wilder_seed() {
        // 16 candles, period 14: index 13 null, 14 = 2, 15 = 2.
        let candles = series(16, 300_000);
        let result = atr(&candles, 14);
        assert_eq!(result[13], None);
        assert_eq!(result[14], Some(2.0));
        assert_eq!(result[15], Some(2.0));
    }

    fn series(length: usize, duration: i64) -> Vec<Candle> {
        let now = 1_800_000_000_000_i64 / 900_000 * 900_000;
        (0..length)
            .map(|index| {
                let close = 100.0 + index as f64 * 0.1;
                let open_time = now - (length - index) as i64 * duration;
                Candle {
                    open_time,
                    close_time: open_time + duration,
                    open: close,
                    high: close + 1.0,
                    low: close - 1.0,
                    close,
                }
            })
            .collect()
    }
}
