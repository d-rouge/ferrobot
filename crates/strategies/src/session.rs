use chrono::{DateTime, Datelike, NaiveDate};

use crate::{indicators::IndicatorError, Candle};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SessionAnchor {
    #[default]
    UtcDay,
    /// ISO week starting Monday at 00:00 UTC.
    UtcWeek,
    /// Starts with the first candle supplied to this state.
    Activation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionKey {
    Day(NaiveDate),
    Week(i32, u32),
    Activation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionPosition {
    pub is_first_candle: bool,
    /// Zero-based index of the candle within the observed session.
    pub candles_into_session: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct SessionState {
    anchor: SessionAnchor,
    previous: Option<(SessionKey, i64, usize)>,
}

impl SessionState {
    pub(crate) fn new(anchor: SessionAnchor) -> Self {
        Self {
            anchor,
            previous: None,
        }
    }

    /// Candles belong to the session containing their open time.
    pub(crate) fn advance(&mut self, candle: &Candle) -> Result<SessionPosition, IndicatorError> {
        let open = DateTime::from_timestamp_millis(candle.open_time)
            .ok_or(IndicatorError::InvalidCandle)?;
        if candle.open_time >= candle.close_time
            || DateTime::from_timestamp_millis(candle.close_time).is_none()
        {
            return Err(IndicatorError::InvalidCandle);
        }
        let key = match self.anchor {
            SessionAnchor::UtcDay => SessionKey::Day(open.date_naive()),
            SessionAnchor::UtcWeek => {
                let week = open.iso_week();
                SessionKey::Week(week.year(), week.week())
            }
            SessionAnchor::Activation => SessionKey::Activation,
        };
        let (is_first_candle, candles_into_session) = match self.previous {
            Some((prior, close, index)) => {
                if candle.open_time < close {
                    return Err(IndicatorError::InvalidCandle);
                }
                if prior == key {
                    if candle.open_time != close {
                        return Err(IndicatorError::InvalidCandle);
                    }
                    (false, index.saturating_add(1))
                } else {
                    (true, 0)
                }
            }
            None => (true, 0),
        };
        self.previous = Some((key, candle.close_time, candles_into_session));
        Ok(SessionPosition {
            is_first_candle,
            candles_into_session,
        })
    }
}
