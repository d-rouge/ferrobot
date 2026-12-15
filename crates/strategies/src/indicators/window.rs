//! Fixed-window scalar indicators.

use std::collections::VecDeque;

use super::{
    finite_result, FloatParameter, Indicator, IndicatorError, IndicatorMetadata, InputKind,
    IntegerParameter, Period, PERIOD,
};

/// Arithmetic mean over the last period, seeded by the first full window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SmaV1;

/// Two-pass population standard deviation over the last period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StdevV1;

/// Bounded scalar observations ordered oldest to newest.
#[derive(Debug, Clone)]
pub struct WindowState {
    period: Period,
    values: VecDeque<f64>,
}

impl WindowState {
    pub(super) fn new(period: Period) -> Self {
        Self {
            period,
            values: VecDeque::with_capacity(period.get()),
        }
    }

    pub(super) fn update<T>(
        &mut self,
        input: f64,
        evaluate: impl FnOnce(Window<'_>) -> Result<T, IndicatorError>,
    ) -> Result<Option<T>, IndicatorError> {
        if !input.is_finite() {
            return Err(IndicatorError::NonFiniteInput);
        }
        let period = self.period.get();
        let full = self.values.len() == period;
        // Evaluate the candidate window before changing the retained observations.
        let output = if self.values.len() + 1 >= period {
            Some(evaluate(Window {
                values: &self.values,
                skip_oldest: full,
                latest: input,
                count: period as f64,
            })?)
        } else {
            None
        };
        if full {
            self.values.pop_front();
        }
        self.values.push_back(input);
        Ok(output)
    }
}

pub(super) struct Window<'a> {
    values: &'a VecDeque<f64>,
    skip_oldest: bool,
    latest: f64,
    count: f64,
}

impl Window<'_> {
    fn observations(&self) -> impl Iterator<Item = f64> + '_ {
        self.values
            .iter()
            .skip(usize::from(self.skip_oldest))
            .copied()
            .chain(std::iter::once(self.latest))
    }

    pub(super) fn mean(&self) -> Result<f64, IndicatorError> {
        finite_result(self.observations().sum::<f64>() / self.count)
    }

    fn population_deviation(&self, mean: f64) -> Result<f64, IndicatorError> {
        let squared_deviations = self.observations().map(|value| {
            let deviation = value - mean;
            deviation * deviation
        });
        let variance = squared_deviations.sum::<f64>() / self.count;
        finite_result(variance.sqrt())
    }
}

impl Indicator for SmaV1 {
    type Input = f64;
    type Output = Option<f64>;
    type Params = Period;
    type State = WindowState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "sma",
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

    fn init(&self, period: Period) -> WindowState {
        WindowState::new(period)
    }

    fn update(&self, state: &mut WindowState, value: &f64) -> Result<Option<f64>, IndicatorError> {
        state.update(*value, |window| window.mean())
    }
}

impl Indicator for StdevV1 {
    type Input = f64;
    type Output = Option<f64>;
    type Params = Period;
    type State = WindowState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "stdev",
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

    fn init(&self, period: Period) -> WindowState {
        WindowState::new(period)
    }

    fn update(&self, state: &mut WindowState, value: &f64) -> Result<Option<f64>, IndicatorError> {
        state.update(*value, |window| window.population_deviation(window.mean()?))
    }
}

/// Bollinger bands and their derived ratios for a full window.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BollingerBands {
    pub middle: f64,
    pub upper: f64,
    pub lower: f64,
    /// Missing when the band has zero width.
    pub percent_b: Option<f64>,
    /// Missing when the middle band is zero.
    pub bandwidth: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BollingerParams {
    period: Period,
    multiplier: f64,
}

impl BollingerParams {
    const DEFAULT_PERIOD: Period = Period(20);
    const DEFAULT_MULTIPLIER: f64 = 2.0;
    pub const MAX_MULTIPLIER: f64 = 100.0;

    pub fn new(period: Period, multiplier: f64) -> Result<Self, IndicatorError> {
        if multiplier.is_finite() && multiplier > 0.0 && multiplier <= Self::MAX_MULTIPLIER {
            Ok(Self { period, multiplier })
        } else {
            Err(IndicatorError::InvalidMultiplier)
        }
    }
}

impl Default for BollingerParams {
    fn default() -> Self {
        Self {
            period: Self::DEFAULT_PERIOD,
            multiplier: Self::DEFAULT_MULTIPLIER,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BollingerV1;

#[derive(Debug, Clone)]
pub struct BollingerState {
    window: WindowState,
    multiplier: f64,
}

impl Indicator for BollingerV1 {
    type Input = f64;
    type Output = Option<BollingerBands>;
    type Params = BollingerParams;
    type State = BollingerState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "bollinger",
            version: 1,
            parameters: &[IntegerParameter {
                default: Some(BollingerParams::DEFAULT_PERIOD.0),
                ..PERIOD
            }],
            float_parameters: &[FloatParameter {
                name: "k",
                min_exclusive: 0.0,
                max_inclusive: BollingerParams::MAX_MULTIPLIER,
                default: BollingerParams::DEFAULT_MULTIPLIER,
            }],
            choice_parameters: &[],
            input: InputKind::Source,
            outputs: &["middle", "upper", "lower", "percent_b", "bandwidth"],
        }
    }

    fn warmup(&self, params: BollingerParams) -> usize {
        params.period.get()
    }

    fn init(&self, params: BollingerParams) -> BollingerState {
        BollingerState {
            window: WindowState::new(params.period),
            multiplier: params.multiplier,
        }
    }

    fn update(
        &self,
        state: &mut BollingerState,
        value: &f64,
    ) -> Result<Option<BollingerBands>, IndicatorError> {
        let multiplier = state.multiplier;
        state.window.update(*value, |window| {
            let middle = window.mean()?;
            let offset = multiplier * window.population_deviation(middle)?;
            let upper = finite_result(middle + offset)?;
            let lower = finite_result(middle - offset)?;
            let width = finite_result(upper - lower)?;
            let percent_b = if width == 0.0 {
                None
            } else {
                Some(finite_result((value - lower) / width)?)
            };
            let bandwidth = if middle == 0.0 {
                None
            } else {
                Some(finite_result(width / middle)?)
            };
            Ok(BollingerBands {
                middle,
                upper,
                lower,
                percent_b,
                bandwidth,
            })
        })
    }
}
