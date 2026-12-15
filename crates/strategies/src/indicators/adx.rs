//! Wilder's average directional index and directional indicators.

use super::{
    finite_result, Indicator, IndicatorError, IndicatorMetadata, InputKind, IntegerParameter,
    Period, RmaState, RmaV1, TrState, TrV1, PERIOD,
};
use crate::Candle;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdxV1;

/// DI values begin after `n` candle transitions. ADX requires `n` valid
/// DX values, so it normally begins at index `2n - 1`. A zero smoothed
/// true range makes all outputs missing and does not advance the DX average.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct AdxValues {
    pub main: Option<f64>,
    pub plus_di: Option<f64>,
    pub minus_di: Option<f64>,
}

#[derive(Debug, Clone, Copy)]
pub struct AdxState {
    true_range: TrState,
    previous_extremes: Option<(f64, f64)>,
    totals: WilderTotals,
    average_dx: RmaState,
}

impl AdxV1 {
    /// Observations required for the first DI values when true range is positive.
    pub fn directional_warmup(&self, period: Period) -> usize {
        period.get() + 1
    }
}

impl Indicator for AdxV1 {
    type Input = Candle;
    type Output = AdxValues;
    type Params = Period;
    type State = AdxState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "adx",
            version: 1,
            parameters: &[IntegerParameter {
                default: Some(14),
                ..PERIOD
            }],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Ohlc,
            outputs: &["main", "plus_di", "minus_di"],
        }
    }

    fn warmup(&self, period: Period) -> usize {
        2 * period.get()
    }

    fn init(&self, period: Period) -> AdxState {
        AdxState {
            true_range: TrV1.init(()),
            previous_extremes: None,
            totals: WilderTotals {
                period,
                remaining: period.get(),
                values: Movement::default(),
            },
            average_dx: RmaV1.init(period),
        }
    }

    fn update(&self, state: &mut AdxState, candle: &Candle) -> Result<AdxValues, IndicatorError> {
        if candle.volume.is_some_and(|volume| !volume.is_finite()) {
            return Err(IndicatorError::NonFiniteInput);
        }
        let mut next = *state;
        let range = TrV1.update(&mut next.true_range, candle)?;
        let mut output = AdxValues::default();
        if let Some((range, (high, low))) = range.zip(next.previous_extremes) {
            let up = finite_result(candle.high - high)?;
            let down = finite_result(low - candle.low)?;
            let plus = if up > down && up > 0.0 { up } else { 0.0 };
            let minus = if down > up && down > 0.0 { down } else { 0.0 };
            next.totals.update(Movement { range, plus, minus })?;
            let totals = next.totals.values;
            if next.totals.remaining == 0 && totals.range > 0.0 {
                let plus_di = finite_result(100.0 * totals.plus / totals.range)?;
                let minus_di = finite_result(100.0 * totals.minus / totals.range)?;
                let sum = finite_result(plus_di + minus_di)?;
                let dx = if sum == 0.0 {
                    0.0
                } else {
                    finite_result(100.0 * (plus_di - minus_di).abs() / sum)?
                };
                output = AdxValues {
                    main: RmaV1.update(&mut next.average_dx, &dx)?,
                    plus_di: Some(plus_di),
                    minus_di: Some(minus_di),
                };
            }
        }
        next.previous_extremes = Some((candle.high, candle.low));
        *state = next;
        Ok(output)
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Movement {
    range: f64,
    plus: f64,
    minus: f64,
}

#[derive(Debug, Clone, Copy)]
struct WilderTotals {
    period: Period,
    remaining: usize,
    values: Movement,
}

impl WilderTotals {
    fn update(&mut self, next: Movement) -> Result<(), IndicatorError> {
        let period = self.period.get() as f64;
        let update = |total, input| {
            let base = if self.remaining == 0 {
                total - total / period
            } else {
                total
            };
            finite_result(base + input)
        };
        self.values = Movement {
            range: update(self.values.range, next.range)?,
            plus: update(self.values.plus, next.plus)?,
            minus: update(self.values.minus, next.minus)?,
        };
        self.remaining = self.remaining.saturating_sub(1);
        Ok(())
    }
}
