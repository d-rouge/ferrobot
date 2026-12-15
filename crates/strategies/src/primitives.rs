//! Versioned building blocks for strategies operating on closed candles.

mod window;

use crate::indicators::{
    finite_result, IndicatorError, IndicatorMetadata, InputKind, IntegerParameter, Period,
    SESSION_ANCHOR,
};
use crate::Candle;

pub use crate::indicators::Indicator as Primitive;
pub use crate::session::{SessionAnchor, SessionPosition, SessionState};
pub use window::{
    ChangeV1, FallingV1, HighestBarsV1, HighestV1, LowestBarsV1, LowestV1, OffsetV1, PercentRankV1,
    PivotHighV1, PivotLowV1, PivotParams, PrimitiveWindowState, RisingV1, SumV1,
};

/// Number of prior observations. Zero addresses the current observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lookback(usize);

impl Lookback {
    pub fn new(value: usize) -> Result<Self, IndicatorError> {
        if value <= Period::MAX {
            Ok(Self(value))
        } else {
            Err(IndicatorError::InvalidLookback(value))
        }
    }

    pub fn get(self) -> usize {
        self.0
    }
}

const fn integer(name: &'static str, min: usize) -> IntegerParameter {
    IntegerParameter {
        name,
        min,
        max: Period::MAX,
        default: None,
    }
}

const fn metadata(
    id: &'static str,
    parameters: &'static [IntegerParameter],
    input: InputKind,
    outputs: &'static [&'static str],
) -> IndicatorMetadata {
    IndicatorMetadata {
        id,
        version: 1,
        parameters,
        float_parameters: &[],
        choice_parameters: &[],
        input,
        outputs,
    }
}

fn validate_source(value: Option<f64>) -> Result<(), IndicatorError> {
    if value.is_some_and(|value| !value.is_finite()) {
        Err(IndicatorError::NonFiniteInput)
    } else {
        Ok(())
    }
}

/// The two aligned operands for a crossover.
pub type SourcePair = (Option<f64>, Option<f64>);

#[derive(Debug, Clone, Copy, Default)]
pub struct CrossState(Option<(f64, f64)>);

macro_rules! crossover {
    ($name:ident, $id:literal, $now:tt, $before:tt) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $name;

        impl Primitive for $name {
            type Input = SourcePair;
            type Output = Option<bool>;
            type Params = ();
            type State = CrossState;

            fn metadata(&self) -> &'static IndicatorMetadata {
                const META: IndicatorMetadata = metadata($id, &[], InputKind::SourcePair, &["value"]);
                &META
            }

            fn warmup(&self, (): ()) -> usize { 2 }

            fn init(&self, (): ()) -> CrossState { CrossState::default() }

            fn update(&self, state: &mut CrossState, &(left, right): &SourcePair)
                -> Result<Option<bool>, IndicatorError>
            {
                validate_source(left)?;
                validate_source(right)?;
                let current = left.zip(right);
                let crossed = state.0.zip(current).map(|((before_left, before_right), (left, right))| {
                    left $now right && before_left $before before_right
                });
                state.0 = current;
                Ok(crossed)
            }
        }
    };
}

crossover!(CrossesOverV1, "crosses_over", >, <=);
crossover!(CrossesUnderV1, "crosses_under", <, >=);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BarsSinceV1;

#[derive(Debug, Clone, Copy)]
pub struct BarsSinceState {
    cap: Lookback,
    age: Option<usize>,
}

impl Primitive for BarsSinceV1 {
    type Input = bool;
    type Output = Option<usize>;
    type Params = Lookback;
    type State = BarsSinceState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        const META: IndicatorMetadata = metadata(
            "bars_since",
            &[integer("cap", 0)],
            InputKind::Condition,
            &["value"],
        );
        &META
    }

    fn warmup(&self, _: Lookback) -> usize {
        1
    }

    fn init(&self, cap: Lookback) -> BarsSinceState {
        BarsSinceState { cap, age: None }
    }

    fn update(
        &self,
        state: &mut BarsSinceState,
        &condition: &bool,
    ) -> Result<Option<usize>, IndicatorError> {
        state.age = if condition {
            Some(0)
        } else {
            state.age.map(|age| (age + 1).min(state.cap.get()))
        };
        Ok(state.age)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SetupInput {
    pub arm: bool,
    pub invalidate: bool,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SetupStatus {
    pub armed: bool,
    pub age: Option<usize>,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetupV1;

#[derive(Debug, Clone, Copy)]
pub struct SetupState {
    timeout: Period,
    status: SetupStatus,
}

impl Primitive for SetupV1 {
    type Input = SetupInput;
    type Output = SetupStatus;
    type Params = Period;
    type State = SetupState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        const META: IndicatorMetadata = metadata(
            "setup",
            &[integer("timeout", 1)],
            InputKind::Setup,
            &["armed", "age", "value"],
        );
        &META
    }

    fn warmup(&self, _: Period) -> usize {
        1
    }

    fn init(&self, timeout: Period) -> SetupState {
        SetupState {
            timeout,
            status: SetupStatus::default(),
        }
    }

    /// Invalidation and timeout take precedence over arming on the same candle.
    /// An already armed setup keeps its original value.
    fn update(
        &self,
        state: &mut SetupState,
        input: &SetupInput,
    ) -> Result<SetupStatus, IndicatorError> {
        validate_source(input.value)?;
        state.status = if input.invalidate {
            SetupStatus::default()
        } else if let Some(age) = state.status.age {
            let age = age + 1;
            if age >= state.timeout.get() {
                SetupStatus::default()
            } else {
                SetupStatus {
                    age: Some(age),
                    ..state.status
                }
            }
        } else if input.arm {
            SetupStatus {
                armed: true,
                age: Some(0),
                value: input.value,
            }
        } else {
            SetupStatus::default()
        };
        Ok(state.status)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionV1;

impl Primitive for SessionV1 {
    type Input = Candle;
    type Output = SessionPosition;
    type Params = SessionAnchor;
    type State = SessionState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        const META: IndicatorMetadata = IndicatorMetadata {
            choice_parameters: &[SESSION_ANCHOR],
            ..metadata(
                "session",
                &[],
                InputKind::CandleTime,
                &["is_first_candle", "candles_into_session"],
            )
        };
        &META
    }

    fn warmup(&self, _: SessionAnchor) -> usize {
        1
    }

    fn init(&self, anchor: SessionAnchor) -> SessionState {
        SessionState::new(anchor)
    }

    fn update(
        &self,
        state: &mut SessionState,
        candle: &Candle,
    ) -> Result<SessionPosition, IndicatorError> {
        state.advance(candle)
    }
}

macro_rules! primitive_registry {
    ($($name:ident),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum RegisteredPrimitive {
            $($name($name)),+
        }

        impl RegisteredPrimitive {
            pub fn metadata(self) -> &'static IndicatorMetadata {
                match self { $(Self::$name(primitive) => primitive.metadata()),+ }
            }
        }

        const REGISTRY: &[RegisteredPrimitive] = &[$(RegisteredPrimitive::$name($name)),+];
    };
}

primitive_registry!(
    OffsetV1,
    HighestV1,
    LowestV1,
    HighestBarsV1,
    LowestBarsV1,
    SumV1,
    ChangeV1,
    CrossesOverV1,
    CrossesUnderV1,
    RisingV1,
    FallingV1,
    BarsSinceV1,
    SetupV1,
    PivotHighV1,
    PivotLowV1,
    PercentRankV1,
    SessionV1,
);

pub fn registry() -> &'static [RegisteredPrimitive] {
    REGISTRY
}

pub fn lookup(id: &str, version: u16) -> Option<RegisteredPrimitive> {
    registry().iter().copied().find(|entry| {
        let metadata = entry.metadata();
        metadata.id == id && metadata.version == version
    })
}
