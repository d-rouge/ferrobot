//! Versioned indicators with aligned batch output and incremental state.

mod adx;
mod chop;
mod rsi;
mod v1;
mod volume;
mod window;

use std::fmt;

pub use crate::session::SessionAnchor;
pub use adx::{AdxState, AdxV1, AdxValues};
pub use chop::{ChopState, ChopV1};
pub use rsi::{RsiState, RsiV1};
pub use v1::{atr, ema, AtrState, AtrV1, EmaState, EmaV1, RmaState, RmaV1, TrState, TrV1};
pub use volume::{
    VolumeSmaState, VolumeSmaV1, VolumeSmaValues, VwapParams, VwapSource, VwapState, VwapV1,
};
pub use window::{
    BollingerBands, BollingerParams, BollingerState, BollingerV1, SmaV1, StdevV1, WindowState,
};

/// A checked lookback for period-based indicators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Period(usize);

impl Period {
    pub const MIN: usize = 1;
    pub const MAX: usize = 1_000;

    pub fn new(value: usize) -> Result<Self, IndicatorError> {
        if (Self::MIN..=Self::MAX).contains(&value) {
            Ok(Self(value))
        } else {
            Err(IndicatorError::InvalidPeriod(value))
        }
    }

    pub fn get(self) -> usize {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndicatorError {
    InvalidPeriod(usize),
    InvalidMultiplier,
    NonFiniteInput,
    InvalidCandle,
    MissingVolume,
    InvalidVolume,
    InvalidLookback(usize),
    NonFiniteOutput,
}

impl fmt::Display for IndicatorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPeriod(value) => write!(
                formatter,
                "indicator period {value} is outside {}..={}",
                Period::MIN,
                Period::MAX
            ),
            Self::InvalidMultiplier => write!(
                formatter,
                "indicator multiplier must be finite and in (0, {}]",
                BollingerParams::MAX_MULTIPLIER
            ),
            Self::NonFiniteInput => formatter.write_str("non-finite indicator input"),
            Self::InvalidCandle => formatter.write_str("invalid OHLC candle or candle order"),
            Self::MissingVolume => formatter.write_str("missing candle volume"),
            Self::InvalidVolume => formatter.write_str("candle volume must be non-negative"),
            Self::InvalidLookback(value) => {
                write!(formatter, "lookback {value} exceeds {}", Period::MAX)
            }
            Self::NonFiniteOutput => formatter.write_str("non-finite indicator result"),
        }
    }
}

impl std::error::Error for IndicatorError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputKind {
    /// A selected scalar source, including the output of another indicator.
    Source,
    Ohlc,
    Ohlcv,
    Volume,
    Condition,
    SourcePair,
    Setup,
    CandleTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntegerParameter {
    pub name: &'static str,
    pub min: usize,
    pub max: usize,
    pub default: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FloatParameter {
    pub name: &'static str,
    pub min_exclusive: f64,
    pub max_inclusive: f64,
    pub default: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChoiceParameter {
    pub name: &'static str,
    pub choices: &'static [&'static str],
    pub default: &'static str,
}

pub(crate) const SESSION_ANCHOR: ChoiceParameter = ChoiceParameter {
    name: "anchor",
    choices: &["utc_day", "utc_week", "activation"],
    default: "utc_day",
};

const PERIOD: IntegerParameter = IntegerParameter {
    name: "n",
    min: Period::MIN,
    max: Period::MAX,
    default: None,
};

pub(crate) fn finite_result(value: f64) -> Result<f64, IndicatorError> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(IndicatorError::NonFiniteOutput)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IndicatorMetadata {
    pub id: &'static str,
    /// Immutable version number, such as 1 in `ema/v1`.
    pub version: u16,
    pub parameters: &'static [IntegerParameter],
    pub float_parameters: &'static [FloatParameter],
    pub choice_parameters: &'static [ChoiceParameter],
    pub input: InputKind,
    pub outputs: &'static [&'static str],
}

/// The typed versioned indicator interface. A scalar output uses
/// `Option<f64>`; multi-output indicators can declare a named output struct.
pub trait Indicator {
    type Input;
    type Output;
    type Params;
    type State;

    fn metadata(&self) -> &'static IndicatorMetadata;

    /// Observations required for the first primary output, including that observation.
    /// Multi-output indicators may publish secondary outputs earlier.
    fn warmup(&self, params: Self::Params) -> usize;

    fn init(&self, params: Self::Params) -> Self::State;

    /// Consume one observation. Errors leave the state at the previous observation.
    fn update(
        &self,
        state: &mut Self::State,
        input: &Self::Input,
    ) -> Result<Self::Output, IndicatorError>;

    /// Evaluate an ordered series with one output per observation.
    fn batch(
        &self,
        series: &[Self::Input],
        params: Self::Params,
    ) -> Result<Vec<Self::Output>, IndicatorError> {
        let mut state = self.init(params);
        series
            .iter()
            .map(|input| self.update(&mut state, input))
            .collect()
    }
}

/// Registry result. The variant provides the corresponding typed API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegisteredIndicator {
    EmaV1(EmaV1),
    AtrV1(AtrV1),
    SmaV1(SmaV1),
    RmaV1(RmaV1),
    StdevV1(StdevV1),
    TrV1(TrV1),
    BollingerV1(BollingerV1),
    RsiV1(RsiV1),
    AdxV1(AdxV1),
    ChopV1(ChopV1),
    VwapV1(VwapV1),
    VolumeSmaV1(VolumeSmaV1),
}

impl RegisteredIndicator {
    pub fn metadata(self) -> &'static IndicatorMetadata {
        match self {
            Self::EmaV1(indicator) => indicator.metadata(),
            Self::AtrV1(indicator) => indicator.metadata(),
            Self::SmaV1(indicator) => indicator.metadata(),
            Self::RmaV1(indicator) => indicator.metadata(),
            Self::StdevV1(indicator) => indicator.metadata(),
            Self::TrV1(indicator) => indicator.metadata(),
            Self::BollingerV1(indicator) => indicator.metadata(),
            Self::RsiV1(indicator) => indicator.metadata(),
            Self::AdxV1(indicator) => indicator.metadata(),
            Self::ChopV1(indicator) => indicator.metadata(),
            Self::VwapV1(indicator) => indicator.metadata(),
            Self::VolumeSmaV1(indicator) => indicator.metadata(),
        }
    }
}

const REGISTRY: &[RegisteredIndicator] = &[
    RegisteredIndicator::EmaV1(EmaV1),
    RegisteredIndicator::AtrV1(AtrV1),
    RegisteredIndicator::SmaV1(SmaV1),
    RegisteredIndicator::RmaV1(RmaV1),
    RegisteredIndicator::StdevV1(StdevV1),
    RegisteredIndicator::TrV1(TrV1),
    RegisteredIndicator::BollingerV1(BollingerV1),
    RegisteredIndicator::RsiV1(RsiV1),
    RegisteredIndicator::AdxV1(AdxV1),
    RegisteredIndicator::ChopV1(ChopV1),
    RegisteredIndicator::VwapV1(VwapV1),
    RegisteredIndicator::VolumeSmaV1(VolumeSmaV1),
];

pub fn registry() -> &'static [RegisteredIndicator] {
    REGISTRY
}

pub fn lookup(id: &str, version: u16) -> Option<RegisteredIndicator> {
    registry().iter().copied().find(|entry| {
        let metadata = entry.metadata();
        metadata.id == id && metadata.version == version
    })
}
