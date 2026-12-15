use std::collections::VecDeque;

use super::{finite_result, integer, metadata, validate_source, Lookback, Primitive};
use crate::indicators::{IndicatorError, IndicatorMetadata, InputKind, Period};

/// Bounded, aligned history of optional scalar observations.
#[derive(Debug, Clone)]
pub struct PrimitiveWindowState<P> {
    params: P,
    width: usize,
    history: VecDeque<Option<f64>>,
}

impl<P: Copy> PrimitiveWindowState<P> {
    fn new(params: P, width: usize) -> Self {
        Self {
            params,
            width,
            history: VecDeque::with_capacity(width),
        }
    }

    fn update<T>(
        &mut self,
        value: Option<f64>,
        evaluate: impl FnOnce(Window<'_>, P) -> Result<Option<T>, IndicatorError>,
    ) -> Result<Option<T>, IndicatorError> {
        validate_source(value)?;
        let full = self.history.len() == self.width;
        let result = if self.history.len() + 1 >= self.width {
            evaluate(
                Window {
                    history: &self.history,
                    skip_oldest: full,
                    current: value,
                },
                self.params,
            )?
        } else {
            None
        };
        if full {
            self.history.pop_front();
        }
        self.history.push_back(value);
        Ok(result)
    }
}

struct Window<'a> {
    history: &'a VecDeque<Option<f64>>,
    skip_oldest: bool,
    current: Option<f64>,
}

impl Window<'_> {
    fn observations(&self) -> impl DoubleEndedIterator<Item = Option<f64>> + '_ {
        self.history
            .iter()
            .skip(usize::from(self.skip_oldest))
            .copied()
            .chain(std::iter::once(self.current))
    }

    fn present(&self) -> Option<impl DoubleEndedIterator<Item = f64> + '_> {
        self.observations()
            .all(|value| value.is_some())
            .then(|| self.observations().flatten())
    }
}

/// Left and right widths of a strict pivot. The pivot publishes after the
/// right-hand observations have closed. Tied prices do not form a pivot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PivotParams {
    left: Lookback,
    right: Lookback,
}

impl PivotParams {
    pub fn new(left: Lookback, right: Lookback) -> Result<Self, IndicatorError> {
        Lookback::new(left.get() + right.get())?;
        Ok(Self { left, right })
    }
}

fn period_width(period: Period) -> usize {
    period.get()
}
fn offset_width(offset: Lookback) -> usize {
    offset.get() + 1
}
fn rank_width(period: Period) -> usize {
    period.get() + 1
}
fn pivot_width(params: PivotParams) -> usize {
    params.left.get() + params.right.get() + 1
}

macro_rules! window_primitive {
    ($name:ident, $id:literal, $params:ty, $schema:expr, $width:ident, $output:ty, $evaluate:expr) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $name;

        impl Primitive for $name {
            type Input = Option<f64>;
            type Output = Option<$output>;
            type Params = $params;
            type State = PrimitiveWindowState<$params>;

            fn metadata(&self) -> &'static IndicatorMetadata {
                const META: IndicatorMetadata =
                    metadata($id, $schema, InputKind::Source, &["value"]);
                &META
            }

            fn warmup(&self, params: $params) -> usize {
                $width(params)
            }

            fn init(&self, params: $params) -> Self::State {
                PrimitiveWindowState::new(params, $width(params))
            }

            fn update(
                &self,
                state: &mut Self::State,
                &value: &Option<f64>,
            ) -> Result<Option<$output>, IndicatorError> {
                state.update(value, $evaluate)
            }
        }
    };
}

const PERIOD: &[crate::indicators::IntegerParameter] = &[integer("n", 1)];
const PIVOT: &[crate::indicators::IntegerParameter] = &[integer("l", 0), integer("r", 0)];

window_primitive!(
    OffsetV1,
    "offset",
    Lookback,
    &[integer("k", 0)],
    offset_width,
    f64,
    |window: Window<'_>, _| Ok(window.observations().next().flatten())
);
window_primitive!(
    ChangeV1,
    "change",
    Lookback,
    &[integer("n", 0)],
    offset_width,
    f64,
    |window: Window<'_>, _| window
        .current
        .zip(window.observations().next().flatten())
        .map(|(current, previous)| finite_result(current - previous))
        .transpose()
);

fn extreme(window: Window<'_>, better: impl Fn(f64, f64) -> bool) -> Option<(usize, f64)> {
    window
        .present()?
        .rev()
        .enumerate()
        .reduce(|best, candidate| {
            if better(candidate.1, best.1) {
                candidate
            } else {
                best
            }
        })
}

window_primitive!(
    HighestV1,
    "highest",
    Period,
    PERIOD,
    period_width,
    f64,
    |window, _| Ok(extreme(window, |a, b| a > b).map(|(_, value)| value))
);
window_primitive!(
    LowestV1,
    "lowest",
    Period,
    PERIOD,
    period_width,
    f64,
    |window, _| Ok(extreme(window, |a, b| a < b).map(|(_, value)| value))
);
window_primitive!(
    HighestBarsV1,
    "highest_bars",
    Period,
    PERIOD,
    period_width,
    usize,
    |window, _| Ok(extreme(window, |a, b| a > b).map(|(age, _)| age))
);
window_primitive!(
    LowestBarsV1,
    "lowest_bars",
    Period,
    PERIOD,
    period_width,
    usize,
    |window, _| Ok(extreme(window, |a, b| a < b).map(|(age, _)| age))
);
window_primitive!(
    SumV1,
    "sum",
    Period,
    PERIOD,
    period_width,
    f64,
    |window: Window<'_>, _| window
        .present()
        .map(|values| finite_result(values.sum()))
        .transpose()
);

fn monotonic(window: Window<'_>, ordered: impl Fn(f64, f64) -> bool) -> Option<bool> {
    let mut values = window.present()?;
    let mut previous = values.next()?;
    Some(values.all(|value| {
        let follows = ordered(previous, value);
        previous = value;
        follows
    }))
}

window_primitive!(
    RisingV1,
    "rising",
    Period,
    PERIOD,
    period_width,
    bool,
    |window, _| Ok(monotonic(window, |a, b| a < b))
);
window_primitive!(
    FallingV1,
    "falling",
    Period,
    PERIOD,
    period_width,
    bool,
    |window, _| Ok(monotonic(window, |a, b| a > b))
);

fn pivot(
    window: Window<'_>,
    params: PivotParams,
    better: impl Fn(f64, f64) -> bool,
) -> Option<f64> {
    let left = params.left.get();
    let midpoint = window.present()?.nth(left)?;
    window
        .present()?
        .enumerate()
        .all(|(index, value)| index == left || better(midpoint, value))
        .then_some(midpoint)
}

window_primitive!(
    PivotHighV1,
    "pivot_high",
    PivotParams,
    PIVOT,
    pivot_width,
    f64,
    |window, params| Ok(pivot(window, params, |a, b| a > b))
);
window_primitive!(
    PivotLowV1,
    "pivot_low",
    PivotParams,
    PIVOT,
    pivot_width,
    f64,
    |window, params| Ok(pivot(window, params, |a, b| a < b))
);

fn percent_rank(window: Window<'_>, period: Period) -> Option<f64> {
    let mut values = window.present()?;
    let current = values.next_back()?;
    let count = values.filter(|value| *value <= current).count();
    Some(100.0 * count as f64 / period.get() as f64)
}

window_primitive!(
    PercentRankV1,
    "percent_rank",
    Period,
    PERIOD,
    rank_width,
    f64,
    |window, period| Ok(percent_rank(window, period))
);
