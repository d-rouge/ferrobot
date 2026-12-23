use std::collections::BTreeMap;

use chrono::TimeDelta;
use domain::strategy::{
    StepInput, StrategyActivation, StrategyAnchor, StrategyCandle, StrategyDescriptor,
};
use domain::trace::{CursorId, MarketId, Timeframe};
use domain::Timestamp;

use crate::StrategyError;

/// Compute the first history candle on each declared timeframe. The
/// secondary anchor is the last candle closed as of the primary anchor open.
pub fn strategy_anchor(
    descriptor: &StrategyDescriptor,
    market: &MarketId,
    activation_open: Timestamp,
) -> Result<StrategyAnchor, StrategyError> {
    let plan = CandlePlan::new(descriptor, market, activation_open)?;
    Ok(plan.anchor())
}

pub(super) struct CandlePlan {
    market: MarketId,
    primary: Timeframe,
    pub primary_anchor: Timestamp,
    pub primary_duration: u64,
    secondary: BTreeMap<Timeframe, (Timestamp, u64)>,
}

impl CandlePlan {
    fn new(
        descriptor: &StrategyDescriptor,
        market: &MarketId,
        activation_open: Timestamp,
    ) -> Result<Self, StrategyError> {
        let primary_duration = duration(&descriptor.primary)?;
        if market.0.is_empty()
            || market.0.contains('|')
            || !activation_open.0.is_multiple_of(primary_duration)
        {
            return Err(StrategyError::new(
                "invalid market or activation candle time",
            ));
        }
        let primary_anchor = primary_duration
            .checked_mul(u64::from(descriptor.history_bars))
            .and_then(|history| activation_open.0.checked_sub(history))
            .map(Timestamp)
            .ok_or_else(|| StrategyError::new("primary anchor precedes available timestamps"))?;
        let mut secondary = BTreeMap::new();
        for frame in &descriptor.secondary {
            let interval = duration(frame)?;
            let open = (primary_anchor.0 - primary_anchor.0 % interval)
                .checked_sub(interval)
                .map(Timestamp)
                .ok_or_else(|| {
                    StrategyError::new("secondary anchor precedes available timestamps")
                })?;
            if frame == &descriptor.primary
                || secondary.insert(frame.clone(), (open, interval)).is_some()
            {
                return Err(StrategyError::new("duplicate strategy timeframe"));
            }
        }
        Ok(Self {
            market: market.clone(),
            primary: descriptor.primary.clone(),
            primary_anchor,
            primary_duration,
            secondary,
        })
    }

    pub fn from_activation(
        descriptor: &StrategyDescriptor,
        activation: &StrategyActivation,
    ) -> Result<Self, StrategyError> {
        let identity = &activation.identity;
        let (market, _) = identity
            .anchor
            .primary
            .0
            .split_once('|')
            .ok_or_else(|| StrategyError::new("invalid primary anchor ID"))?;
        let market = MarketId(market.into());
        let plan = Self::new(descriptor, &market, activation.activation_open)?;
        if activation.activation_id.is_empty()
            || identity.engine_version.is_empty()
            || identity.strategy_id != descriptor.strategy_id
            || identity.anchor != plan.anchor()
        {
            return Err(StrategyError::new(
                "activation does not match the strategy or its anchor",
            ));
        }
        Ok(plan)
    }

    fn anchor(&self) -> StrategyAnchor {
        StrategyAnchor {
            primary: self.primary_id(self.primary_anchor),
            secondary: self
                .secondary
                .iter()
                .map(|(frame, (open, _))| (frame.clone(), self.id(frame, *open)))
                .collect(),
        }
    }

    fn id(&self, frame: &Timeframe, open: Timestamp) -> CursorId {
        CursorId(format!("{}|{}|{}", self.market.0, frame.0, open.0))
    }

    pub fn primary_id(&self, open: Timestamp) -> CursorId {
        self.id(&self.primary, open)
    }

    pub fn validate_open(&self, open: Timestamp) -> Result<(), StrategyError> {
        if open.0 < self.primary_anchor.0 || !open.0.is_multiple_of(self.primary_duration) {
            return Err(StrategyError::new(
                "primary candle is outside the anchored grid",
            ));
        }
        Ok(())
    }

    pub fn steps_through(&self, open: Timestamp) -> Result<u64, StrategyError> {
        self.validate_open(open)?;
        Ok((open.0 - self.primary_anchor.0) / self.primary_duration + 1)
    }

    /// Secondary inputs contain the newly closed candles since the preceding
    /// primary close. The first step also includes each secondary anchor.
    pub fn validate_input(
        &self,
        open: Timestamp,
        input: &StepInput,
    ) -> Result<bool, StrategyError> {
        self.validate_open(input.candle.open_time)?;
        if input.candle.open_time.0 > open.0 {
            return Ok(false);
        }
        let close =
            self.validate_candle(&self.primary, open, self.primary_duration, &input.candle)?;
        if input
            .secondary
            .keys()
            .any(|frame| !self.secondary.contains_key(frame))
        {
            return Err(StrategyError::new("undeclared secondary timeframe"));
        }
        for (frame, (anchor, interval)) in &self.secondary {
            let first = if open == self.primary_anchor {
                anchor.0
            } else {
                open.0 - open.0 % interval
            };
            let count = (close - close % interval - first) / interval;
            let candles = input
                .secondary
                .get(frame)
                .map_or([].as_slice(), Vec::as_slice);
            if candles.len() as u64 > count {
                return Err(StrategyError::new("unexpected secondary candle"));
            }
            if (candles.len() as u64) < count {
                return Ok(false);
            }
            for (index, candle) in candles.iter().enumerate() {
                self.validate_candle(
                    frame,
                    Timestamp(first + index as u64 * interval),
                    *interval,
                    candle,
                )?;
            }
        }
        Ok(true)
    }

    fn validate_candle(
        &self,
        frame: &Timeframe,
        open: Timestamp,
        interval: u64,
        candle: &StrategyCandle,
    ) -> Result<u64, StrategyError> {
        let close = open
            .0
            .checked_add(interval)
            .ok_or_else(|| StrategyError::new("candle close overflows timestamp"))?;
        let valid = candle.id == self.id(frame, open)
            && candle.open_time == open
            && candle.close_time.0 == close
            && candle.low.is_finite()
            && candle.low > 0.0
            && candle.high.is_finite()
            && candle.open.is_finite()
            && candle.close.is_finite()
            && (candle.low..=candle.high).contains(&candle.open)
            && (candle.low..=candle.high).contains(&candle.close)
            && candle.volume.is_finite()
            && candle.volume >= 0.0;
        if !valid {
            return Err(StrategyError::new(format!(
                "invalid {} candle at {}",
                frame.0, open.0
            )));
        }
        Ok(close)
    }
}

fn duration(frame: &Timeframe) -> Result<u64, StrategyError> {
    let invalid = || StrategyError::new(format!("unsupported strategy timeframe {}", frame.0));
    let (number, unit) = frame
        .0
        .split_at_checked(frame.0.len().saturating_sub(1))
        .ok_or_else(invalid)?;
    let count = number.parse::<i64>().map_err(|_| invalid())?;
    if count <= 0 || count.to_string() != number {
        return Err(invalid());
    }
    let interval = match unit {
        "m" => TimeDelta::try_minutes(count),
        "h" => TimeDelta::try_hours(count),
        "d" => TimeDelta::try_days(count),
        _ => None,
    };
    interval
        .map(|delta| delta.num_milliseconds() as u64)
        .ok_or_else(invalid)
}
