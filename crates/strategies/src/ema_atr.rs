//! EMA/ATR as a closed-candle strategy with bounded rolling oracle windows.

use std::collections::{BTreeMap, VecDeque};

use domain::strategy::{
    Action, Decision, Diagnostics, EntryExecution, Readiness, StepInput, StopSpec, StrategyCandle,
    StrategyDescriptor, TargetSpec,
};
use domain::trace::{Direction as TradeDirection, StrategyId, Timeframe};
use serde::{Deserialize, Serialize};

use crate::runtime::Strategy;
use crate::{
    ema_atr_parameter_descriptor, Candle, Direction, EmaAtrPullback, Reason, StrategyError,
    STRATEGY_ID,
};

pub const MISSING_WARMUP: &str = "missing_strategy_warmup";

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EmaAtrState {
    entry: VecDeque<Candle>,
    trend: VecDeque<Candle>,
}

impl EmaAtrState {
    /// Seed with candles closed before the regular step stream starts.
    pub fn warmup(entry: &[Candle], trend: &[Candle]) -> Self {
        let prices = |candle: &Candle| Candle {
            volume: None,
            ..*candle
        };
        Self {
            entry: entry.iter().map(prices).collect(),
            trend: trend.iter().map(prices).collect(),
        }
    }
}

pub struct EmaAtrBlock {
    strategy: EmaAtrPullback,
    descriptor: StrategyDescriptor,
    entry_bars: usize,
    trend_bars: usize,
    stop_atr_multiple: f64,
    target_r_multiple: Option<f64>,
}

impl EmaAtrBlock {
    pub fn new(
        strategy: EmaAtrPullback,
        history_bars: u32,
        entry_bars: usize,
        trend_bars: usize,
        stop_atr_multiple: f64,
        target_r_multiple: Option<f64>,
    ) -> Result<Self, StrategyError> {
        let (min_entry, min_trend) = strategy.minimum_history();
        if !(min_entry..=500).contains(&entry_bars)
            || !(min_trend..=500).contains(&trend_bars)
            || !stop_atr_multiple.is_finite()
            || stop_atr_multiple <= 0.0
            || target_r_multiple.is_some_and(|ratio| !ratio.is_finite() || ratio <= 0.0)
            || strategy.entry_duration_ms() % 60_000 != 0
            || strategy.trend_duration_ms() % 60_000 != 0
        {
            return Err(StrategyError::new("invalid EMA/ATR execution settings"));
        }
        let descriptor = StrategyDescriptor {
            strategy_id: StrategyId(STRATEGY_ID.into()),
            primary: Timeframe(format!("{}m", strategy.entry_duration_ms() / 60_000)),
            secondary: vec![Timeframe(format!(
                "{}m",
                strategy.trend_duration_ms() / 60_000
            ))],
            history_bars,
            max_lookback: entry_bars.max(trend_bars) as u32,
            indicators: BTreeMap::from([("ema".into(), "v1".into()), ("atr".into(), "v1".into())]),
            primitives: BTreeMap::new(),
            capabilities: Default::default(),
            parameters: ema_atr_parameter_descriptor(),
            regime_change_policy: None,
        };
        Ok(Self {
            strategy,
            descriptor,
            entry_bars,
            trend_bars,
            stop_atr_multiple,
            target_r_multiple,
        })
    }
}

impl Strategy for EmaAtrBlock {
    type Params = Result<Option<EmaAtrState>, StrategyError>;
    type State = EmaAtrState;

    fn descriptor(&self) -> &StrategyDescriptor {
        &self.descriptor
    }

    fn init(&self, seed: &Self::Params) -> Result<Self::State, StrategyError> {
        let state = seed
            .clone()?
            .ok_or_else(|| StrategyError::new(MISSING_WARMUP))?;
        if state.entry.len() > self.entry_bars || state.trend.len() > self.trend_bars {
            return Err(StrategyError::new("EMA/ATR warmup exceeds window limits"));
        }
        Ok(state)
    }

    fn step(
        &self,
        state: &Self::State,
        input: &StepInput,
        _: &Self::Params,
    ) -> Result<(Self::State, Decision), StrategyError> {
        let mut next = state.clone();
        let entry = to_window_candle(&input.candle)?;
        push(&mut next.entry, self.entry_bars, entry);
        for candle in input.secondary.values().flatten() {
            push(&mut next.trend, self.trend_bars, to_window_candle(candle)?);
        }
        let analysis = self.strategy.analyze_window(
            next.trend.make_contiguous(),
            next.entry.make_contiguous(),
            entry.close_time,
        )?;
        let indicators = [
            ("trend_fast_ema", analysis.trend_fast_ema),
            ("trend_slow_ema", analysis.trend_slow_ema),
            ("signal_ema", analysis.signal_ema),
            ("previous_signal_ema", analysis.previous_signal_ema),
            ("atr", analysis.atr),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.map(|value| (name.into(), value)))
        .collect();
        let readiness = if analysis.reason == Reason::NotReady {
            Readiness::NotReady {
                reason: analysis.reason.as_str().into(),
            }
        } else {
            Readiness::Ready
        };
        let mut actions = Vec::new();
        if let Some(signal) = analysis
            .signal
            .filter(|_| input.trade.is_none() && input.pending_entry.is_none())
        {
            let stop = signal.indicators.atr * self.stop_atr_multiple;
            if !stop.is_finite() || stop <= 0.0 {
                return Err(StrategyError::new("invalid EMA/ATR stop distance"));
            }
            actions.push(Action::Enter {
                direction: match signal.direction {
                    Direction::Long => TradeDirection::Long,
                    Direction::Short => TradeDirection::Short,
                },
                signal_id: signal.id,
                stop: StopSpec::Distance(stop),
                target_policy: self.target_r_multiple.map(TargetSpec::RiskMultiple),
                execution: EntryExecution::ProtectedIoc,
                reason: analysis.reason.as_str().into(),
            });
        }
        Ok((
            next,
            Decision {
                actions,
                diagnostics: Diagnostics {
                    reason_codes: vec![analysis.reason.as_str().into()],
                    indicators,
                    ..Diagnostics::default()
                },
                readiness,
            },
        ))
    }
}

fn push(window: &mut VecDeque<Candle>, limit: usize, candle: Candle) {
    if window.len() >= limit {
        window.pop_front();
    }
    window.push_back(candle);
}

fn to_window_candle(candle: &StrategyCandle) -> Result<Candle, StrategyError> {
    let time = |value| i64::try_from(value).map_err(|_| StrategyError::new("candle time overflow"));
    Ok(Candle {
        open_time: time(candle.open_time.0)?,
        close_time: time(candle.close_time.0)?,
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: None,
    })
}
