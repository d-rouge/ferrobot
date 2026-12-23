//! EMA, Wilder smoothing, true range and ATR.
//!
//! The free EMA and ATR batch functions match the SampleBot oracle and are
//! retained for strategy call sites that validate their parameters and candles.

use super::{
    finite_result, Indicator, IndicatorError, IndicatorMetadata, InputKind, IntegerParameter,
    Period, PERIOD,
};
use crate::Candle;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmaV1;

#[derive(Debug, Clone, Copy)]
pub struct EmaState(Smoother);

impl Indicator for EmaV1 {
    type Input = f64;
    type Output = Option<f64>;
    type Params = Period;
    type State = EmaState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "ema",
            version: 1,
            parameters: &[PERIOD],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Source,
            outputs: &["value"],
        }
    }

    fn warmup(&self, period: Period) -> usize {
        period.get()
    }

    fn init(&self, period: Period) -> EmaState {
        EmaState(Smoother::new(period))
    }

    fn update(&self, state: &mut EmaState, value: &f64) -> Result<Option<f64>, IndicatorError> {
        if !value.is_finite() {
            return Err(IndicatorError::NonFiniteInput);
        }
        state.0.update(*value, ema_next)
    }
}

/// Wilder's moving average, seeded with the mean of the first period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RmaV1;

#[derive(Debug, Clone, Copy)]
pub struct RmaState(Smoother);

impl Indicator for RmaV1 {
    type Input = f64;
    type Output = Option<f64>;
    type Params = Period;
    type State = RmaState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "rma",
            version: 1,
            parameters: &[PERIOD],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Source,
            outputs: &["value"],
        }
    }

    fn warmup(&self, period: Period) -> usize {
        period.get()
    }

    fn init(&self, period: Period) -> RmaState {
        RmaState(Smoother::new(period))
    }

    fn update(&self, state: &mut RmaState, value: &f64) -> Result<Option<f64>, IndicatorError> {
        if !value.is_finite() {
            return Err(IndicatorError::NonFiniteInput);
        }
        state.0.update(*value, wilder_next)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrV1;

#[derive(Debug, Clone, Copy)]
pub struct TrState(Option<(i64, f64)>);

impl Indicator for TrV1 {
    type Input = Candle;
    type Output = Option<f64>;
    type Params = ();
    type State = TrState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "tr",
            version: 1,
            parameters: &[],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Ohlc,
            outputs: &["value"],
        }
    }

    fn warmup(&self, (): ()) -> usize {
        2
    }

    fn init(&self, (): ()) -> TrState {
        TrState(None)
    }

    fn update(&self, state: &mut TrState, candle: &Candle) -> Result<Option<f64>, IndicatorError> {
        let value = checked_true_range(state.0, candle)?;
        state.0 = Some((candle.close_time, candle.close));
        Ok(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AtrV1;

#[derive(Debug, Clone, Copy)]
pub struct AtrState {
    previous_close: Option<(i64, f64)>,
    smoother: Smoother,
}

impl Indicator for AtrV1 {
    type Input = Candle;
    type Output = Option<f64>;
    type Params = Period;
    type State = AtrState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "atr",
            version: 1,
            parameters: &[IntegerParameter {
                default: Some(14),
                ..PERIOD
            }],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Ohlc,
            outputs: &["value"],
        }
    }

    fn warmup(&self, period: Period) -> usize {
        period.get() + 1
    }

    fn init(&self, period: Period) -> AtrState {
        AtrState {
            previous_close: None,
            smoother: Smoother::new(period),
        }
    }

    fn update(&self, state: &mut AtrState, candle: &Candle) -> Result<Option<f64>, IndicatorError> {
        let value = match checked_true_range(state.previous_close, candle)? {
            Some(range) => state.smoother.update(range, wilder_next)?,
            None => None,
        };
        state.previous_close = Some((candle.close_time, candle.close));
        Ok(value)
    }
}

fn checked_true_range(
    previous: Option<(i64, f64)>,
    candle: &Candle,
) -> Result<Option<f64>, IndicatorError> {
    validate_ohlc(candle, previous.map(|(close, _)| close))?;
    previous
        .map(|(_, close)| finite_result(true_range(close, candle)))
        .transpose()
}

pub(super) fn validate_ohlc(
    candle: &Candle,
    previous_close: Option<i64>,
) -> Result<(), IndicatorError> {
    if let Some(volume) = candle.volume {
        if !volume.is_finite() {
            return Err(IndicatorError::NonFiniteInput);
        }
        if volume < 0.0 {
            return Err(IndicatorError::InvalidVolume);
        }
    }
    if ![candle.open, candle.high, candle.low, candle.close]
        .iter()
        .all(|value| value.is_finite())
    {
        return Err(IndicatorError::NonFiniteInput);
    }
    if candle.open_time >= candle.close_time
        || candle.low > candle.open.min(candle.close)
        || candle.high < candle.open.max(candle.close)
        || previous_close.is_some_and(|close| candle.open_time < close)
    {
        return Err(IndicatorError::InvalidCandle);
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
struct Smoother {
    period: usize,
    pending: usize,
    seed_sum: f64,
    current: Option<f64>,
}

impl Smoother {
    fn new(period: Period) -> Self {
        Self {
            period: period.get(),
            pending: period.get(),
            // Use the same starting value as the legacy batch sum.
            seed_sum: std::iter::empty::<f64>().sum(),
            current: None,
        }
    }

    fn update(
        &mut self,
        input: f64,
        next: fn(f64, f64, usize) -> f64,
    ) -> Result<Option<f64>, IndicatorError> {
        if let Some(current) = self.current {
            let value = finite_result(next(current, input, self.period))?;
            self.current = Some(value);
        } else {
            let seed_sum = finite_result(self.seed_sum + input)?;
            self.seed_sum = seed_sum;
            self.pending -= 1;
            if self.pending == 0 {
                self.current = Some(seed_sum / self.period as f64);
            }
        }
        Ok(self.current)
    }
}

fn ema_next(current: f64, input: f64, period: usize) -> f64 {
    current + (input - current) * (2.0 / (period as f64 + 1.0))
}

fn wilder_next(current: f64, input: f64, period: usize) -> f64 {
    (current * (period as f64 - 1.0) + input) / period as f64
}

fn true_range(previous_close: f64, current: &Candle) -> f64 {
    (current.high - current.low)
        .max((current.high - previous_close).abs())
        .max((current.low - previous_close).abs())
}

/// Invalid periods and non-finite results are represented as missing.
///
/// Exponential moving average with an SMA seed, one value per input.
///
/// Positions `0..period-1` are `None`; the first seeded value lands at
/// `period - 1`, exactly as the reference implementation.
pub fn ema(values: &[f64], period: usize) -> Vec<Option<f64>> {
    let mut result = vec![None; values.len()];
    let Some(seed_index) = period.checked_sub(1) else {
        return result;
    };
    if values.len() < period {
        return result;
    }
    let seed: f64 = values.iter().take(period).sum::<f64>() / period as f64;
    let mut current = seed;
    if let Some(slot) = result.get_mut(seed_index) {
        *slot = seed.is_finite().then_some(seed);
    }
    for (index, value) in values.iter().enumerate().skip(period) {
        current = ema_next(current, *value, period);
        if let Some(slot) = result.get_mut(index) {
            *slot = current.is_finite().then_some(current);
        }
    }
    result
}

/// Invalid periods and non-finite results are represented as missing.
///
/// Average true range with a Wilder seed, one value per candle.
///
/// The first seeded value lands at index `period` (one true range per adjacent
/// pair), exactly as the reference implementation.
pub fn atr(candles: &[Candle], period: usize) -> Vec<Option<f64>> {
    let mut result = vec![None; candles.len()];
    if period == 0 || candles.len() <= period {
        return result;
    }

    let ranges: Vec<f64> = candles
        .iter()
        .zip(candles.iter().skip(1))
        .map(|(previous, current)| true_range(previous.close, current))
        .collect();

    let mut current = ranges.iter().take(period).sum::<f64>() / period as f64;
    if let Some(slot) = result.get_mut(period) {
        *slot = current.is_finite().then_some(current);
    }
    for index in (period + 1)..candles.len() {
        let range = match ranges.get(index - 1) {
            Some(range) => *range,
            None => break,
        };
        current = wilder_next(current, range, period);
        if let Some(slot) = result.get_mut(index) {
            *slot = current.is_finite().then_some(current);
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
                    volume: None,
                }
            })
            .collect()
    }
}
