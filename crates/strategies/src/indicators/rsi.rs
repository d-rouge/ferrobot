//! Wilder's relative strength index.

use super::{
    finite_result, Indicator, IndicatorError, IndicatorMetadata, InputKind, IntegerParameter,
    Period, RmaState, RmaV1, PERIOD,
};

/// Relative strength index over the gains and losses of a scalar source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RsiV1;

#[derive(Debug, Clone, Copy)]
pub struct RsiState {
    previous: Option<f64>,
    gains: RmaState,
    losses: RmaState,
}

impl Indicator for RsiV1 {
    type Input = f64;
    type Output = Option<f64>;
    type Params = Period;
    type State = RsiState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "rsi",
            version: 1,
            parameters: &[IntegerParameter {
                default: Some(14),
                ..PERIOD
            }],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Source,
            outputs: &["value"],
        }
    }

    fn warmup(&self, period: Period) -> usize {
        period.get() + 1
    }

    fn init(&self, period: Period) -> RsiState {
        RsiState {
            previous: None,
            gains: RmaV1.init(period),
            losses: RmaV1.init(period),
        }
    }

    fn update(&self, state: &mut RsiState, value: &f64) -> Result<Option<f64>, IndicatorError> {
        if !value.is_finite() {
            return Err(IndicatorError::NonFiniteInput);
        }
        let mut next = *state;
        next.previous = Some(*value);
        let result = match state.previous {
            Some(previous) => {
                let change = finite_result(*value - previous)?;
                let gain = RmaV1.update(&mut next.gains, &change.max(0.0))?;
                let loss = RmaV1.update(&mut next.losses, &(-change).max(0.0))?;
                gain.zip(loss).map(|(gain, loss)| {
                    if loss != 0.0 {
                        100.0 - 100.0 / (1.0 + gain / loss)
                    } else if gain == 0.0 {
                        50.0
                    } else {
                        100.0
                    }
                })
            }
            None => None,
        };
        *state = next;
        Ok(result)
    }
}
