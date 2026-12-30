//! Stable, self-contained input for auditing paper EMA-crossover exits.

use domain::model::{Direction, StrategyExit, Timestamp};
use serde::{Deserialize, Serialize};
use strategies::{Candle, EmaCrossoverExit, ExitPosition, StrategyExitRule};

pub(crate) const EXIT_REPLAY_VERSION: &str = "paper-ema-crossover-exit/v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExitReplayInput {
    pub fast_period: usize,
    pub slow_period: usize,
    pub interval_ms: i64,
    pub trade_id: String,
    pub market: String,
    pub direction: Direction,
    pub opened_at: Timestamp,
    pub observed_at_ms: i64,
    pub candles: Vec<Candle>,
}

impl ExitReplayInput {
    pub fn evaluate(&self) -> Result<Option<StrategyExit>, String> {
        if self.interval_ms <= 0 || self.interval_ms % 300_000 != 0 || self.slow_period >= 500 {
            return Err("invalid paper strategy exit input".into());
        }
        EmaCrossoverExit::new(self.fast_period, self.slow_period, self.interval_ms)
            .and_then(|rule| {
                rule.evaluate(
                    ExitPosition {
                        trade_id: &self.trade_id,
                        market: &self.market,
                        direction: self.direction,
                        opened_at: self.opened_at,
                    },
                    &self.candles,
                    self.observed_at_ms,
                )
            })
            .map_err(|error| error.to_string())
    }
}
