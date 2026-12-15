use domain::model::{Direction, StrategyExit, Timestamp};

use crate::indicators::ema;
use crate::strategy::{second_last, validate_candles};
use crate::{Candle, StrategyError};

/// The strategy's view of the open trade it is allowed to close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitPosition<'a> {
    pub trade_id: &'a str,
    pub market: &'a str,
    pub direction: Direction,
    pub opened_at: Timestamp,
}

/// Evaluates a configured exit rule against closed candles from the position's
/// market. The strategy emits an action when the condition is observed.
pub trait StrategyExitRule {
    fn evaluate(
        &self,
        position: ExitPosition<'_>,
        candles: &[Candle],
        now: i64,
    ) -> Result<Option<StrategyExit>, StrategyError>;
}

/// Close on an adverse crossover of fast and slow exponential moving averages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmaCrossoverExit {
    fast_period: usize,
    slow_period: usize,
    interval_ms: i64,
}

impl EmaCrossoverExit {
    pub fn new(
        fast_period: usize,
        slow_period: usize,
        interval_ms: i64,
    ) -> Result<Self, StrategyError> {
        if fast_period == 0 || slow_period <= fast_period || interval_ms <= 0 {
            return Err(StrategyError::new("Invalid EMA crossover parameters"));
        }
        Ok(Self {
            fast_period,
            slow_period,
            interval_ms,
        })
    }
}

impl StrategyExitRule for EmaCrossoverExit {
    fn evaluate(
        &self,
        position: ExitPosition<'_>,
        candles: &[Candle],
        now: i64,
    ) -> Result<Option<StrategyExit>, StrategyError> {
        if position.trade_id.is_empty() || position.market.is_empty() {
            return Err(StrategyError::new("Exit evaluation requires an open trade"));
        }
        validate_candles(candles, self.interval_ms, now)?;
        let Some(latest) = candles.last() else {
            return Ok(None);
        };
        let closed_at = Timestamp(latest.close_time as u64);
        if candles.len() <= self.slow_period
            || closed_at <= position.opened_at
            || now - latest.close_time >= self.interval_ms
        {
            return Ok(None);
        }

        let closes: Vec<_> = candles.iter().map(|candle| candle.close).collect();
        let fast = ema(&closes, self.fast_period);
        let slow = ema(&closes, self.slow_period);
        let (
            Some(Some(previous_fast)),
            Some(Some(previous_slow)),
            Some(Some(current_fast)),
            Some(Some(current_slow)),
        ) = (
            second_last(&fast),
            second_last(&slow),
            fast.last(),
            slow.last(),
        )
        else {
            return Ok(None);
        };
        let crossed = match position.direction {
            Direction::Long => previous_fast >= previous_slow && current_fast < current_slow,
            Direction::Short => previous_fast <= previous_slow && current_fast > current_slow,
        };
        Ok(crossed.then(|| StrategyExit {
            trade_id: position.trade_id.to_string(),
            market: position.market.to_string(),
            position_direction: position.direction,
            candle_closed_at: closed_at,
        }))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn bars(closes: [f64; 3], interval_ms: i64) -> Vec<Candle> {
        closes
            .into_iter()
            .zip(0..)
            .map(|(price, index)| Candle {
                open_time: index * interval_ms,
                close_time: (index + 1) * interval_ms,
                open: price,
                high: price,
                low: price,
                close: price,
                volume: None,
            })
            .collect()
    }

    #[test]
    fn exits_only_on_a_fresh_adverse_crossover_for_the_current_trade() {
        let interval = 900_000;
        let rule = EmaCrossoverExit::new(1, 2, interval).unwrap();
        let position = ExitPosition {
            trade_id: "trade",
            market: "BTC",
            direction: Direction::Long,
            opened_at: Timestamp(interval as u64),
        };
        let bearish = bars([95.0, 100.0, 90.0], interval);
        let bullish = bars([100.0, 95.0, 105.0], interval);
        let closed_at = 3 * interval;
        let long = rule
            .evaluate(position, &bearish, closed_at)
            .unwrap()
            .unwrap();
        assert_eq!(long.closing_direction(), Direction::Short);
        assert_eq!(long.trade_id, position.trade_id);
        assert_eq!(long.candle_closed_at, Timestamp(closed_at as u64));
        assert!(rule
            .evaluate(position, &bullish, closed_at)
            .unwrap()
            .is_none());
        let short = rule
            .evaluate(
                ExitPosition {
                    direction: Direction::Short,
                    ..position
                },
                &bullish,
                closed_at,
            )
            .unwrap()
            .unwrap();
        assert_eq!(short.closing_direction(), Direction::Long);
        assert!(rule
            .evaluate(position, &bearish, closed_at + interval)
            .unwrap()
            .is_none());
        assert!(rule.evaluate(position, &bearish, closed_at - 1).is_err());
        let new_position = ExitPosition {
            opened_at: Timestamp(closed_at as u64),
            ..position
        };
        assert!(rule
            .evaluate(new_position, &bearish, closed_at)
            .unwrap()
            .is_none());
    }

    #[test]
    fn rejects_a_candle_with_an_unrepresentable_close() {
        let interval = 900_000;
        let open = i64::MAX / interval * interval;
        let rule = EmaCrossoverExit::new(1, 2, interval).unwrap();
        let candle = Candle {
            open_time: open,
            close_time: i64::MAX,
            open: 100.0,
            high: 100.0,
            low: 100.0,
            close: 100.0,
            volume: None,
        };
        let position = ExitPosition {
            trade_id: "trade",
            market: "BTC",
            direction: Direction::Long,
            opened_at: Timestamp(0),
        };
        assert!(rule.evaluate(position, &[candle], i64::MAX).is_err());
    }
}
