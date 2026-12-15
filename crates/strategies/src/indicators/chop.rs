//! Choppiness Index over a bounded window of true ranges and candle extremes.

use std::collections::VecDeque;

use super::{
    finite_result, Indicator, IndicatorError, IndicatorMetadata, InputKind, IntegerParameter,
    Period, TrState, TrV1, PERIOD,
};
use crate::Candle;

/// Choppiness Index. The first possible result needs `n + 1` candles,
/// including the candle that supplies the initial previous close.
/// A zero window range or period one gives a missing result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChopV1;

#[derive(Debug, Clone)]
pub struct ChopState {
    period: Period,
    log_period: f64,
    true_range: TrState,
    window: VecDeque<RangeCandle>,
}

#[derive(Debug, Clone, Copy)]
struct RangeCandle {
    range: f64,
    high: f64,
    low: f64,
}

impl Indicator for ChopV1 {
    type Input = Candle;
    type Output = Option<f64>;
    type Params = Period;
    type State = ChopState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "chop",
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

    fn init(&self, period: Period) -> ChopState {
        ChopState {
            period,
            log_period: libm::log10(period.get() as f64),
            true_range: TrV1.init(()),
            window: VecDeque::with_capacity(period.get()),
        }
    }

    fn update(
        &self,
        state: &mut ChopState,
        candle: &Candle,
    ) -> Result<Option<f64>, IndicatorError> {
        if candle.volume.is_some_and(|volume| !volume.is_finite()) {
            return Err(IndicatorError::NonFiniteInput);
        }
        let mut true_range = state.true_range;
        let value = match TrV1.update(&mut true_range, candle)? {
            Some(range) => state.push(RangeCandle {
                range,
                high: candle.high,
                low: candle.low,
            })?,
            None => None,
        };
        state.true_range = true_range;
        Ok(value)
    }
}

impl ChopState {
    fn push(&mut self, next: RangeCandle) -> Result<Option<f64>, IndicatorError> {
        let period = self.period.get();
        let full = self.window.len() == period;
        let result = if self.window.len() + 1 >= period && self.log_period != 0.0 {
            self.evaluate(next, full)?
        } else {
            None
        };
        if full {
            self.window.pop_front();
        }
        self.window.push_back(next);
        Ok(result)
    }

    fn evaluate(
        &self,
        next: RangeCandle,
        skip_oldest: bool,
    ) -> Result<Option<f64>, IndicatorError> {
        let (total, high, low) = self
            .window
            .iter()
            .copied()
            .skip(usize::from(skip_oldest))
            .chain(std::iter::once(next))
            .fold(
                (0.0, f64::NEG_INFINITY, f64::INFINITY),
                |(total, high, low), candle| {
                    (
                        total + candle.range,
                        high.max(candle.high),
                        low.min(candle.low),
                    )
                },
            );
        let span = finite_result(high - low)?;
        if span == 0.0 {
            return Ok(None);
        }
        let ratio = finite_result(total / span)?;
        let value = finite_result(100.0 * libm::log10(ratio) / self.log_period)?;
        Ok(Some(value))
    }
}
