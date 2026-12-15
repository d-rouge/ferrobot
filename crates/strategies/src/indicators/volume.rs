//! Anchored VWAP and rolling volume.

use super::{
    finite_result, v1::validate_ohlc, ChoiceParameter, Indicator, IndicatorError,
    IndicatorMetadata, InputKind, IntegerParameter, Period, WindowState, PERIOD, SESSION_ANCHOR,
};
use crate::session::{SessionAnchor, SessionState};
use crate::Candle;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VwapSource {
    Open,
    High,
    Low,
    Close,
    Hl2,
    #[default]
    Hlc3,
    Ohlc4,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VwapParams {
    pub anchor: SessionAnchor,
    pub source: VwapSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VwapV1;

#[derive(Debug, Clone, Copy)]
pub struct VwapState {
    session: SessionState,
    source: VwapSource,
    weighted_sum: f64,
    volume_sum: f64,
}

impl Indicator for VwapV1 {
    type Input = Candle;
    type Output = Option<f64>;
    type Params = VwapParams;
    type State = VwapState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "vwap",
            version: 1,
            parameters: &[],
            float_parameters: &[],
            choice_parameters: &[
                SESSION_ANCHOR,
                ChoiceParameter {
                    name: "source",
                    choices: &["open", "high", "low", "close", "hl2", "hlc3", "ohlc4"],
                    default: "hlc3",
                },
            ],
            input: InputKind::Ohlcv,
            outputs: &["value"],
        }
    }

    fn warmup(&self, _: VwapParams) -> usize {
        1
    }

    fn init(&self, params: VwapParams) -> VwapState {
        VwapState {
            session: SessionState::new(params.anchor),
            source: params.source,
            weighted_sum: 0.0,
            volume_sum: 0.0,
        }
    }

    fn update(
        &self,
        state: &mut VwapState,
        candle: &Candle,
    ) -> Result<Option<f64>, IndicatorError> {
        validate_ohlc(candle, None)?;
        let volume = required_volume(candle)?;
        let mut next = *state;
        if next.session.advance(candle)?.is_first_candle {
            next.weighted_sum = 0.0;
            next.volume_sum = 0.0;
        }
        if volume > 0.0 {
            let price = match next.source {
                VwapSource::Open => candle.open,
                VwapSource::High => candle.high,
                VwapSource::Low => candle.low,
                VwapSource::Close => candle.close,
                VwapSource::Hl2 => (candle.high + candle.low) / 2.0,
                VwapSource::Hlc3 => (candle.high + candle.low + candle.close) / 3.0,
                VwapSource::Ohlc4 => (candle.open + candle.high + candle.low + candle.close) / 4.0,
            };
            let weighted = finite_result(price * volume)?;
            next.weighted_sum = finite_result(next.weighted_sum + weighted)?;
            next.volume_sum = finite_result(next.volume_sum + volume)?;
        }
        let result = if next.volume_sum == 0.0 {
            None
        } else {
            Some(finite_result(next.weighted_sum / next.volume_sum)?)
        };
        *state = next;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VolumeSmaV1;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VolumeSmaValues {
    pub value: f64,
    /// Missing when the mean volume is zero.
    pub relative: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct VolumeSmaState {
    window: WindowState,
    previous_close: Option<i64>,
}

impl Indicator for VolumeSmaV1 {
    type Input = Candle;
    type Output = Option<VolumeSmaValues>;
    type Params = Period;
    type State = VolumeSmaState;

    fn metadata(&self) -> &'static IndicatorMetadata {
        &IndicatorMetadata {
            id: "volume_sma",
            version: 1,
            parameters: &[IntegerParameter {
                default: Some(20),
                ..PERIOD
            }],
            float_parameters: &[],
            choice_parameters: &[],
            input: InputKind::Volume,
            outputs: &["value", "relative"],
        }
    }

    fn warmup(&self, period: Period) -> usize {
        period.get()
    }

    fn init(&self, period: Period) -> VolumeSmaState {
        VolumeSmaState {
            window: WindowState::new(period),
            previous_close: None,
        }
    }

    fn update(
        &self,
        state: &mut VolumeSmaState,
        candle: &Candle,
    ) -> Result<Option<VolumeSmaValues>, IndicatorError> {
        validate_ohlc(candle, state.previous_close)?;
        let volume = required_volume(candle)?;
        let result = state.window.update(volume, |window| {
            let value = window.mean()?;
            let relative = if value == 0.0 {
                None
            } else {
                Some(finite_result(volume / value)?)
            };
            Ok(VolumeSmaValues { value, relative })
        })?;
        state.previous_close = Some(candle.close_time);
        Ok(result)
    }
}

fn required_volume(candle: &Candle) -> Result<f64, IndicatorError> {
    let volume = candle.volume.ok_or(IndicatorError::MissingVolume)?;
    if !volume.is_finite() {
        return Err(IndicatorError::NonFiniteInput);
    }
    if volume < 0.0 {
        return Err(IndicatorError::InvalidVolume);
    }
    Ok(volume)
}
