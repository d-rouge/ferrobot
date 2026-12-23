//! The EMA/ATR pullback strategy.
//!
//! Ported from `@algo-trading/strategies` (`ema-atr-pullback.ts`). It is pure,
//! deterministic logic: a 15-minute EMA trend with a 5-minute EMA/ATR entry
//! signal, using an SMA seed for EMA and a Wilder seed for ATR. Signal IDs are
//! stable as `{market}:{openTime}:{direction}`.

use crate::indicators::{atr, ema};
use crate::parameters::{validate_ema_atr_parameters, EmaAtrParameters, StrategyError};
use crate::Candle;

/// 15-minute candle duration in milliseconds.
const TREND_DURATION: i64 = 900_000;
/// 5-minute candle duration in milliseconds.
const SIGNAL_DURATION: i64 = 300_000;

/// Trade direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Long,
    Short,
}

impl Direction {
    /// Uppercase wire name, matching the reference signal ID format.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Long => "LONG",
            Self::Short => "SHORT",
        }
    }
}

/// Why an evaluation produced (or did not produce) a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    NotReady,
    NoTrend,
    NoPullback,
    NoBreakout,
    Signal,
}

impl Reason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NotReady => "not_ready",
            Self::NoTrend => "no_trend",
            Self::NoPullback => "no_pullback",
            Self::NoBreakout => "no_breakout",
            Self::Signal => "signal",
        }
    }
}

/// Indicator values attached to a signal.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Indicators {
    pub trend_fast_ema: f64,
    pub trend_slow_ema: f64,
    pub signal_ema: f64,
    pub previous_signal_ema: f64,
    pub atr: f64,
}

/// A resolved entry signal.
#[derive(Debug, Clone, PartialEq)]
pub struct Signal {
    pub id: String,
    pub market: String,
    pub direction: Direction,
    pub candle: Candle,
    pub previous_candle: Candle,
    pub trend_close_time: i64,
    pub indicators: Indicators,
}

/// The full analysis of one evaluation, including the reason and optional signal.
#[derive(Debug, Clone, PartialEq)]
pub struct Analysis {
    pub trend_close_time: Option<i64>,
    pub signal_close_time: Option<i64>,
    pub trend_fast_ema: Option<f64>,
    pub trend_slow_ema: Option<f64>,
    pub signal_ema: Option<f64>,
    pub previous_signal_ema: Option<f64>,
    pub atr: Option<f64>,
    pub trend_direction: Option<Direction>,
    pub reason: Reason,
    pub signal: Option<Signal>,
}

/// The strategy, bound to validated parameters and a market.
#[derive(Debug, Clone)]
pub struct EmaAtrPullback {
    parameters: EmaAtrParameters,
    market: String,
    trend_duration_ms: i64,
    entry_duration_ms: i64,
}

impl EmaAtrPullback {
    /// The timeframe used to evaluate entries and count cooldown candles.
    pub const ENTRY_INTERVAL_MS: i64 = SIGNAL_DURATION;

    /// Build a strategy, rejecting invalid parameters or an empty market.
    pub fn new(
        parameters: EmaAtrParameters,
        market: impl Into<String>,
    ) -> Result<Self, StrategyError> {
        Self::with_timeframes(parameters, market, TREND_DURATION, SIGNAL_DURATION)
    }

    pub fn with_timeframes(
        parameters: EmaAtrParameters,
        market: impl Into<String>,
        trend_duration_ms: i64,
        entry_duration_ms: i64,
    ) -> Result<Self, StrategyError> {
        let market = market.into();
        if market.is_empty() {
            return Err(StrategyError::new("Market is required"));
        }
        validate_ema_atr_parameters(&parameters)?;
        if entry_duration_ms <= 0
            || trend_duration_ms <= entry_duration_ms
            || trend_duration_ms % entry_duration_ms != 0
        {
            return Err(StrategyError::new("Invalid strategy timeframes"));
        }
        Ok(Self {
            parameters,
            market,
            trend_duration_ms,
            entry_duration_ms,
        })
    }

    pub fn trend_duration_ms(&self) -> i64 {
        self.trend_duration_ms
    }

    pub fn entry_duration_ms(&self) -> i64 {
        self.entry_duration_ms
    }

    pub fn market(&self) -> &str {
        &self.market
    }

    pub fn parameters(&self) -> EmaAtrParameters {
        self.parameters
    }

    /// One extra entry candle is needed for the previous EMA and the first TR.
    pub fn minimum_history(&self) -> (usize, usize) {
        let entry = self
            .parameters
            .signal_period
            .max(self.parameters.atr_period) as usize
            + 1;
        (entry, self.parameters.slow_period as usize)
    }

    pub fn validate_history(
        &self,
        trend: &[Candle],
        entry: &[Candle],
        now: i64,
    ) -> Result<(), StrategyError> {
        validate_candles(trend, self.trend_duration_ms, now)?;
        validate_candles(entry, self.entry_duration_ms, now)
    }

    /// Evaluate and return only the signal, if any.
    pub fn evaluate(
        &self,
        trend: &[Candle],
        signal: &[Candle],
        now: i64,
    ) -> Result<Option<Signal>, StrategyError> {
        Ok(self.analyze(trend, signal, now)?.signal)
    }

    /// Analyze trend + entry candles and resolve a signal or a blocking reason.
    pub fn analyze(
        &self,
        trend: &[Candle],
        signal: &[Candle],
        now: i64,
    ) -> Result<Analysis, StrategyError> {
        self.validate_history(trend, signal, now)?;
        self.analyze_window(trend, signal, now)
    }

    pub(crate) fn analyze_window(
        &self,
        trend: &[Candle],
        signal: &[Candle],
        now: i64,
    ) -> Result<Analysis, StrategyError> {
        let mut values = empty_analysis(trend, signal);
        let (entry_minimum, trend_minimum) = self.minimum_history();
        if trend.len() < trend_minimum || signal.len() < entry_minimum {
            return Ok(values);
        }

        let trend_close: Vec<f64> = trend.iter().map(|candle| candle.close).collect();
        let signal_close: Vec<f64> = signal.iter().map(|candle| candle.close).collect();
        let signal_ema = ema(&signal_close, self.parameters.signal_period as usize);

        values.trend_fast_ema =
            last_value(&ema(&trend_close, self.parameters.fast_period as usize));
        values.trend_slow_ema =
            last_value(&ema(&trend_close, self.parameters.slow_period as usize));
        values.signal_ema = last_value(&signal_ema);
        values.previous_signal_ema = second_last_value(&signal_ema);
        values.atr = last_value(&atr(signal, self.parameters.atr_period as usize));

        self.resolve_signal(trend, signal, values, now)
    }

    /// Incrementally advance a previous analysis with one new candle each stream.
    pub fn advance(
        &self,
        trend: &[Candle],
        signal: &[Candle],
        previous: &Analysis,
        now: i64,
    ) -> Result<Analysis, StrategyError> {
        validate_candles(trend, self.trend_duration_ms, now)?;
        validate_candles(signal, self.entry_duration_ms, now)?;

        let last_trend = trend.last().copied();
        let last_signal = signal.last().copied();
        let prior_signal = second_last(signal).copied();

        let (Some(last_trend), Some(last_signal), Some(prior_signal)) =
            (last_trend, last_signal, prior_signal)
        else {
            return Err(StrategyError::new("Indicators not initialized for update"));
        };
        let (Some(prev_trend_close), Some(prev_signal_close)) =
            (previous.trend_close_time, previous.signal_close_time)
        else {
            return Err(StrategyError::new("Indicators not initialized for update"));
        };
        let (
            Some(prev_trend_fast),
            Some(prev_trend_slow),
            Some(prev_signal_ema),
            Some(prev_previous_signal_ema),
            Some(prev_atr),
        ) = (
            previous.trend_fast_ema,
            previous.trend_slow_ema,
            previous.signal_ema,
            previous.previous_signal_ema,
            previous.atr,
        )
        else {
            return Err(StrategyError::new("Indicators not initialized for update"));
        };

        let trend_changed =
            prev_trend_close.checked_add(self.trend_duration_ms) == Some(last_trend.close_time);
        let signal_changed =
            prev_signal_close.checked_add(self.entry_duration_ms) == Some(last_signal.close_time);
        if (!trend_changed && last_trend.close_time != prev_trend_close)
            || (!signal_changed && last_signal.close_time != prev_signal_close)
            || (signal_changed && prior_signal.close_time != prev_signal_close)
            || (!trend_changed && !signal_changed)
        {
            return Err(StrategyError::new("Discontinuous indicator update"));
        }

        let mut values = empty_analysis(trend, signal);
        values.trend_fast_ema = Some(if trend_changed {
            prev_trend_fast
                + (last_trend.close - prev_trend_fast)
                    * (2.0 / (self.parameters.fast_period as f64 + 1.0))
        } else {
            prev_trend_fast
        });
        values.trend_slow_ema = Some(if trend_changed {
            prev_trend_slow
                + (last_trend.close - prev_trend_slow)
                    * (2.0 / (self.parameters.slow_period as f64 + 1.0))
        } else {
            prev_trend_slow
        });
        values.previous_signal_ema = Some(if signal_changed {
            prev_signal_ema
        } else {
            prev_previous_signal_ema
        });
        values.signal_ema = Some(if signal_changed {
            prev_signal_ema
                + (last_signal.close - prev_signal_ema)
                    * (2.0 / (self.parameters.signal_period as f64 + 1.0))
        } else {
            prev_signal_ema
        });
        let true_range = (last_signal.high - last_signal.low)
            .max((last_signal.high - prior_signal.close).abs())
            .max((last_signal.low - prior_signal.close).abs());
        values.atr = Some(if signal_changed {
            (prev_atr * (self.parameters.atr_period as f64 - 1.0) + true_range)
                / self.parameters.atr_period as f64
        } else {
            prev_atr
        });

        self.resolve_signal(trend, signal, values, now)
    }

    fn resolve_signal(
        &self,
        trend: &[Candle],
        signal: &[Candle],
        mut values: Analysis,
        now: i64,
    ) -> Result<Analysis, StrategyError> {
        let (Some(latest), Some(prior), Some(last_trend)) = (
            signal.last().copied(),
            second_last(signal).copied(),
            trend.last().copied(),
        ) else {
            return Ok(values);
        };
        let diff = latest.close_time - last_trend.close_time;
        if !(0..self.trend_duration_ms).contains(&diff)
            || now - latest.close_time >= self.entry_duration_ms
        {
            return Err(StrategyError::new(
                "Strategy candles are not synchronized or are stale",
            ));
        }
        let (Some(fast), Some(slow), Some(current_ema), Some(previous_ema), Some(current_atr)) = (
            values.trend_fast_ema,
            values.trend_slow_ema,
            values.signal_ema,
            values.previous_signal_ema,
            values.atr,
        ) else {
            return Ok(values);
        };
        if ![fast, slow, current_ema, previous_ema, current_atr]
            .into_iter()
            .all(f64::is_finite)
        {
            return Err(StrategyError::new("Non-finite EMA/ATR update"));
        }
        if current_atr <= 0.0 {
            return Ok(values);
        }
        if fast == slow {
            values.reason = Reason::NoTrend;
            return Ok(values);
        }
        values.trend_direction = Some(if fast > slow {
            Direction::Long
        } else {
            Direction::Short
        });
        if prior.low > previous_ema || prior.high < previous_ema {
            values.reason = Reason::NoPullback;
            return Ok(values);
        }

        let direction = if fast > slow && latest.close > current_ema && latest.close > prior.high {
            Direction::Long
        } else if fast < slow && latest.close < current_ema && latest.close < prior.low {
            Direction::Short
        } else {
            values.reason = Reason::NoBreakout;
            return Ok(values);
        };

        values.reason = Reason::Signal;
        values.signal = Some(Signal {
            id: format!(
                "{}:{}:{}",
                self.market,
                latest.open_time,
                direction.as_str()
            ),
            market: self.market.clone(),
            direction,
            candle: latest,
            previous_candle: prior,
            trend_close_time: last_trend.close_time,
            indicators: Indicators {
                trend_fast_ema: fast,
                trend_slow_ema: slow,
                signal_ema: current_ema,
                previous_signal_ema: previous_ema,
                atr: current_atr,
            },
        });
        Ok(values)
    }
}

fn empty_analysis(trend: &[Candle], signal: &[Candle]) -> Analysis {
    Analysis {
        trend_close_time: trend.last().map(|candle| candle.close_time),
        signal_close_time: signal.last().map(|candle| candle.close_time),
        trend_fast_ema: None,
        trend_slow_ema: None,
        signal_ema: None,
        previous_signal_ema: None,
        atr: None,
        trend_direction: None,
        reason: Reason::NotReady,
        signal: None,
    }
}

fn last_value(values: &[Option<f64>]) -> Option<f64> {
    values.last().copied().flatten()
}

fn second_last_value(values: &[Option<f64>]) -> Option<f64> {
    second_last(values).copied().flatten()
}

pub(crate) fn second_last<T>(slice: &[T]) -> Option<&T> {
    slice
        .len()
        .checked_sub(2)
        .and_then(|index| slice.get(index))
}

pub(crate) fn validate_candles(
    candles: &[Candle],
    duration: i64,
    now: i64,
) -> Result<(), StrategyError> {
    if now < 0 {
        return Err(StrategyError::new("Invalid timestamp or candle series"));
    }
    let mut previous_open: Option<i64> = None;
    for candle in candles {
        let ok = candle.open_time >= 0
            && candle.open_time % duration == 0
            && candle.open_time.checked_add(duration) == Some(candle.close_time)
            && candle.close_time <= now
            && candle.volume.is_none_or(|v| v.is_finite() && v >= 0.0)
            && candle.open.is_finite()
            && candle.open > 0.0
            && candle.high.is_finite()
            && candle.high > 0.0
            && candle.low.is_finite()
            && candle.low > 0.0
            && candle.close.is_finite()
            && candle.close > 0.0
            && candle.low <= candle.open.min(candle.close)
            && candle.high >= candle.open.max(candle.close);
        if !ok {
            return Err(StrategyError::new(format!(
                "Incomplete or discontinuous {}m candles",
                duration / 60_000
            )));
        }
        if let Some(previous) = previous_open {
            if candle.open_time != previous + duration {
                return Err(StrategyError::new(format!(
                    "Incomplete or discontinuous {}m candles",
                    duration / 60_000
                )));
            }
        }
        previous_open = Some(candle.open_time);
    }
    Ok(())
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
    use crate::parameters::EMA_ATR_DEFAULTS;

    const NOW: i64 = 1_800_000_000_000;

    fn series(length: usize, duration: i64, direction: f64) -> Vec<Candle> {
        (0..length)
            .map(|index| {
                let close = 100.0 + direction * index as f64 * 0.1;
                let open_time = NOW - (length - index) as i64 * duration;
                Candle {
                    open_time,
                    close_time: open_time + duration,
                    open: close,
                    high: close + 1.0,
                    low: close - 1.0,
                    close,
                    volume: Some(1.0),
                }
            })
            .collect()
    }

    #[test]
    fn matches_reference_long_signal_and_incremental_update() {
        let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC").unwrap();
        let trend = series(200, 900_000, 1.0);
        let mut signal = series(120, 300_000, 1.0);
        let second_last_high = signal[118].high;
        signal[118].low = 100.0;
        signal[119].close = second_last_high + 1.0;
        signal[119].high = signal[119].close + 1.0;

        let initial = strategy.analyze(&trend, &signal, NOW).unwrap();
        assert_eq!(
            (
                initial.trend_fast_ema,
                initial.trend_slow_ema,
                initial.signal_ema,
                initial.previous_signal_ema,
                initial.atr
            ),
            (
                Some(118.94999999999999),
                Some(117.44999999999997),
                Some(111.13095238095237),
                Some(110.84999999999998),
                Some(2.8520408163265296),
            )
        );
        assert_eq!(initial.reason, Reason::Signal);
        let signal_out = initial.signal.as_ref().unwrap();
        assert_eq!(signal_out.id, "BTC:1799999700000:LONG");
        assert_eq!(signal_out.direction, Direction::Long);

        let next = Candle {
            open_time: NOW,
            close_time: NOW + 300_000,
            open: 112.0,
            high: 114.0,
            low: 110.0,
            close: 113.0,
            volume: Some(2.0),
        };
        let mut advanced_signal = signal.clone();
        advanced_signal.push(next);
        let updated = strategy
            .advance(&trend, &advanced_signal, &initial, NOW + 300_000)
            .unwrap();
        assert_eq!(
            (updated.signal_ema, updated.previous_signal_ema, updated.atr),
            (
                Some(111.30895691609976),
                Some(111.13095238095237),
                Some(2.934037900874635),
            )
        );
        assert_eq!(updated.reason, Reason::NoBreakout);
        assert_eq!(updated.signal, None);
    }

    #[test]
    fn preserves_short_warmup_gap_and_stale_behavior() {
        let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC").unwrap();
        let trend = series(200, 900_000, -1.0);
        let mut signal = series(120, 300_000, -1.0);
        signal[118].high = 101.0;
        signal[119].close = signal[118].low - 1.0;
        signal[119].low = signal[119].close - 1.0;

        let analysis = strategy.analyze(&trend, &signal, NOW).unwrap();
        assert_eq!(
            analysis.signal.as_ref().map(|s| s.direction),
            Some(Direction::Short)
        );

        // Warmup: fewer than `slowPeriod` trend candles -> not_ready.
        let short_trend = &trend[trend.len() - 49..];
        assert_eq!(
            strategy.analyze(short_trend, &signal, NOW).unwrap().reason,
            Reason::NotReady
        );

        // Gap: a discontinuous signal series is rejected.
        let mut gap = signal.clone();
        gap[40].open_time += 300_000;
        assert!(strategy.analyze(&trend, &gap, NOW).is_err());

        // Stale: `now` advanced a full signal duration -> stale.
        assert!(strategy.analyze(&trend, &signal, NOW + 300_000).is_err());
    }
}
