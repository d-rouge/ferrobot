#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! Event-sourced execution ledger and deterministic replay.
//!
//! Ported from `sampleBot/src/journal` (`journal.types.ts`, `replay.ts`). The
//! journal is append-only and mode-isolated: `OPEN`, `REDUCE` and `CLOSE`
//! events rebuild the account state through one authoritative, pure
//! [`replay`]. The same function is used by the execution path and the
//! safety/reconciliation path, so the "unknown journal state is never guessed"
//! rule lives in exactly one place (`ARCHITECTURE.md` §6.1).

pub mod submission_log;

use core::fmt;

use domain::model::{Direction, Timestamp};
use domain::trace::{CandleSnapshot, Mode};
use domain::Decimal;
use serde::{Deserialize, Serialize};

mod risk_accounting;
mod trades;

pub use risk_accounting::{RiskAccounting, RiskJournal, SettledFunding};
pub use trades::{trades, Trade};

/// A journal event type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventType {
    Open,
    Close,
    Reduce,
}

/// The reason an entry or exit was recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExitReason {
    Signal,
    Stop,
    Target,
    Strategy,
    Risk,
    Emergency,
    External,
    Liquidation,
}

impl ExitReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Signal => "SIGNAL",
            Self::Stop => "STOP",
            Self::Target => "TARGET",
            Self::Strategy => "STRATEGY",
            Self::Risk => "RISK",
            Self::Emergency => "EMERGENCY",
            Self::External => "EXTERNAL",
            Self::Liquidation => "LIQUIDATION",
        }
    }
}

/// The durable position snapshot carried by an `OPEN` or `REDUCE` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenPosition {
    pub trade_id: String,
    pub market: String,
    pub direction: Direction,
    pub quantity: Decimal,
    pub entry_price: Decimal,
    pub entry_fee: Decimal,
    pub size_decimals: Option<u8>,
    pub stop: Decimal,
    pub target: Option<Decimal>,
    pub opened_at: Timestamp,
    pub signal_candle_time: Timestamp,
    pub protection_generation: Option<u32>,
    pub funding_settled_through: Option<Timestamp>,
    pub protection_evaluated_through: Option<Timestamp>,
}

/// Evidence available at execution time. Order IDs are not venue trade IDs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitEvidence {
    pub quote_source: domain::trace::QuoteSource,
    pub client_order_id: Option<String>,
    pub order_ids: Vec<u64>,
    pub fill_ids: Vec<u64>,
    pub candle_available: bool,
    pub funding_complete_through: Timestamp,
    /// Boundary of the closed candle that generated a strategy exit, when
    /// known. The venue fill remains the source of the execution price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_candle_close: Option<Timestamp>,
}

/// A single immutable execution-journal event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEvent {
    pub bot_name: String,
    pub network: String,
    pub mode: Mode,
    pub event_id: String,
    pub trade_id: String,
    pub event_type: EventType,
    pub market: String,
    pub direction: Direction,
    pub timestamp: Timestamp,
    pub quote_timestamp: Timestamp,
    pub signal_candle_time: Timestamp,
    pub bid: Decimal,
    pub ask: Decimal,
    pub price: Decimal,
    pub quantity: Decimal,
    pub spread: Decimal,
    pub slippage: Decimal,
    pub fee: Decimal,
    pub balance: Decimal,
    pub stop: Decimal,
    pub target: Option<Decimal>,
    pub reason: ExitReason,
    pub realized_pnl: Option<Decimal>,
    /// Funding accrued while the position was open; positive means paid.
    pub funding: Option<Decimal>,
    pub exit_price_source: Option<ExitPriceSource>,
    /// Absent on opens and on historical exits without verified evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_evidence: Option<ExitEvidence>,
    /// Verified paper OHLC candle that triggered this exit. `None` when the
    /// exit is an exchange fill or legacy record with no known trigger candle.
    pub trigger_candle: Option<CandleSnapshot>,
    pub position: Option<OpenPosition>,
}

/// Provenance of an exit reference price (mirrors the trace enum).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExitPriceSource {
    VenueFill,
    TradeOhlc,
    Unknown,
}

/// A closed trade summary used by replay and daily limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedTrade {
    pub timestamp: Timestamp,
    pub pnl: Decimal,
}

/// Rebuilt paper account state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperState {
    pub balance: Decimal,
    pub position: Option<OpenPosition>,
    pub opened_at: Vec<Timestamp>,
    pub closed_trades: Vec<ClosedTrade>,
    pub processed_signals: Vec<String>,
    pub last_closed_at: Option<Timestamp>,
    pub peak_balance: Decimal,
    pub capital_usd: Decimal,
}

/// An immutable capital-allocation epoch used as a balance anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayEpoch {
    pub effective_from: Timestamp,
    pub starting_balance_usd: Decimal,
}

/// A journal replay failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalError(pub String);

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for JournalError {}

/// The same tolerance the reference replay uses (`Math.abs(l - r) < 1e-6`).
const BALANCE_TOLERANCE: Decimal = Decimal::from_parts(1, 0, 0, false, 6);

fn equal(left: Decimal, right: Decimal) -> bool {
    left.checked_sub(right)
        .is_some_and(|difference| difference.abs() < BALANCE_TOLERANCE)
}

/// Entry fee attributed to the closed part of a position, pro rata.
fn closed_entry_fee(position: &OpenPosition, quantity: Decimal) -> Result<Decimal, JournalError> {
    checked_div(quantity, position.quantity)
        .and_then(|ratio| checked_mul(position.entry_fee, ratio))
        .ok_or_else(|| JournalError("entry fee attribution overflow".to_string()))
}

/// A paper OHLC exit must carry the verified trigger candle; an exchange or
/// unknown-source fill must not claim one.
fn validate_exit_trigger(event: &JournalEvent) -> Result<(), JournalError> {
    let error = || {
        JournalError(format!(
            "Inconsistent trigger candle provenance on {} event {}",
            match event.event_type {
                EventType::Open => "open",
                EventType::Reduce => "reduce",
                EventType::Close => "close",
            },
            event.event_id
        ))
    };
    if let Some(close) = event
        .exit_evidence
        .as_ref()
        .and_then(|e| e.strategy_candle_close)
    {
        if event.reason != ExitReason::Strategy
            || close <= event.signal_candle_time
            || close > event.timestamp
        {
            return Err(error());
        }
    }
    match (event.exit_price_source, event.trigger_candle.as_ref()) {
        (Some(ExitPriceSource::TradeOhlc), Some(candle)) => {
            let valid = candle.market.0 == event.market
                && !candle.timeframe.0.is_empty()
                && !candle.source.0.is_empty()
                && candle.open_time.0 < candle.close_time.0
                && candle.close_time.0 == event.timestamp.0
                && candle.open > Decimal::ZERO
                && candle.high > Decimal::ZERO
                && candle.low > Decimal::ZERO
                && candle.close > Decimal::ZERO
                && candle.low <= candle.open.min(candle.close)
                && candle.high >= candle.open.max(candle.close);
            if valid {
                Ok(())
            } else {
                Err(error())
            }
        }
        (Some(ExitPriceSource::TradeOhlc), None) => Err(error()),
        (Some(ExitPriceSource::VenueFill) | Some(ExitPriceSource::Unknown) | None, None) => Ok(()),
        (_, Some(_)) => Err(error()),
    }
}

fn checked_add(a: Decimal, b: Decimal) -> Option<Decimal> {
    a.checked_add(b)
}

fn checked_sub(a: Decimal, b: Decimal) -> Option<Decimal> {
    a.checked_sub(b)
}

fn checked_mul(a: Decimal, b: Decimal) -> Option<Decimal> {
    a.checked_mul(b)
}

fn checked_div(a: Decimal, b: Decimal) -> Option<Decimal> {
    a.checked_div(b)
}

/// Signed gross P&L of a fill against an entry.
pub fn gross_pnl(
    direction: Direction,
    entry_price: Decimal,
    exit_price: Decimal,
    quantity: Decimal,
) -> Result<Decimal, JournalError> {
    let diff = checked_sub(exit_price, entry_price)
        .ok_or_else(|| JournalError("gross P&L overflow".to_string()))?;
    let signed = match direction {
        Direction::Long => diff,
        Direction::Short => checked_sub(Decimal::ZERO, diff)
            .ok_or_else(|| JournalError("gross P&L overflow".to_string()))?,
    };
    checked_mul(signed, quantity).ok_or_else(|| JournalError("gross P&L overflow".to_string()))
}

/// Authoritative, pure replay of the execution journal.
///
/// `events` must be sorted by timestamp ascending (the reader's contract).
/// `epochs` must be sorted by `effective_from`. `now` applies any deposit or
/// withdrawal that lands after the last trade.
pub fn replay(
    events: &[JournalEvent],
    seed_capital: Decimal,
    epochs: &[ReplayEpoch],
    now: Timestamp,
) -> Result<PaperState, JournalError> {
    replay_with_cash_flow(events, seed_capital, epochs, now, None)
}

fn replay_with_cash_flow(
    events: &[JournalEvent],
    seed_capital: Decimal,
    epochs: &[ReplayEpoch],
    now: Timestamp,
    mut cash_flow: Option<&mut Decimal>,
) -> Result<PaperState, JournalError> {
    let mut epochs = epochs.to_vec();
    epochs.sort_by_key(|epoch| epoch.effective_from.0);

    let initial_epoch = epochs
        .first()
        .filter(|epoch| epoch.effective_from.0 == 0)
        .copied();
    let initial_balance = initial_epoch
        .map(|epoch| epoch.starting_balance_usd)
        .unwrap_or(seed_capital);
    let mut state = PaperState {
        balance: initial_balance,
        position: None,
        opened_at: Vec::new(),
        closed_trades: Vec::new(),
        processed_signals: Vec::new(),
        last_closed_at: None,
        peak_balance: initial_balance,
        capital_usd: initial_balance,
    };

    let mut next_epoch = if initial_epoch.is_some() {
        1usize
    } else {
        0usize
    };
    let mut apply_due_epochs = |time: Timestamp, state: &mut PaperState| {
        while next_epoch < epochs.len() {
            let epoch = match epochs.get(next_epoch) {
                Some(epoch) => *epoch,
                None => break,
            };
            if epoch.effective_from.0 > time.0 {
                break;
            }
            state.balance = epoch.starting_balance_usd;
            state.capital_usd = epoch.starting_balance_usd;
            if epoch.starting_balance_usd > state.peak_balance {
                state.peak_balance = epoch.starting_balance_usd;
            }
            next_epoch += 1;
        }
    };

    for event in events {
        apply_due_epochs(event.timestamp, &mut state);
        let before = state.balance;
        match event.event_type {
            EventType::Open => apply_open(event, &mut state)?,
            EventType::Reduce => apply_reduce(event, &mut state)?,
            EventType::Close => apply_close(event, &mut state)?,
        }
        if let Some(total) = cash_flow.as_deref_mut() {
            *total = state
                .balance
                .checked_sub(before)
                .and_then(|change| total.checked_add(change))
                .ok_or_else(|| JournalError("execution cash flow overflow".to_string()))?;
        }
    }
    apply_due_epochs(now, &mut state);
    Ok(state)
}

fn apply_open(event: &JournalEvent, state: &mut PaperState) -> Result<(), JournalError> {
    let position = event.position.as_ref().ok_or_else(|| {
        JournalError(format!(
            "Inconsistent execution journal on open event {}",
            event.event_id
        ))
    })?;
    let inconsistent = || {
        JournalError(format!(
            "Inconsistent execution journal on open event {}",
            event.event_id
        ))
    };

    if state.position.is_some()
        || position.trade_id != event.trade_id
        || event.reason != ExitReason::Signal
        || event.realized_pnl.is_some()
        || !equal(
            event.balance,
            checked_sub(state.balance, event.fee).ok_or_else(inconsistent)?,
        )
        || event.price != position.entry_price
        || event.quantity != position.quantity
        || event.fee != position.entry_fee
        || event.market != position.market
        || event.direction != position.direction
        || event.timestamp != position.opened_at
        || event.stop != position.stop
        || event.target != position.target
        || state
            .processed_signals
            .iter()
            .any(|id| id == &event.trade_id)
    {
        return Err(inconsistent());
    }

    state.position = Some(position.clone());
    state.balance = event.balance;
    if event.balance > state.peak_balance {
        state.peak_balance = event.balance;
    }
    state.opened_at.push(event.timestamp);
    state.processed_signals.push(event.trade_id.clone());
    Ok(())
}

fn apply_reduce(event: &JournalEvent, state: &mut PaperState) -> Result<(), JournalError> {
    validate_exit_trigger(event)?;
    let position = state.position.as_ref().ok_or_else(|| {
        JournalError(format!(
            "Inconsistent execution journal on reduce event {}",
            event.event_id
        ))
    })?;
    let residual = event.position.as_ref().ok_or_else(|| {
        JournalError(format!(
            "Inconsistent execution journal on reduce event {}",
            event.event_id
        ))
    })?;
    let inconsistent = || {
        JournalError(format!(
            "Inconsistent execution journal on reduce event {}",
            event.event_id
        ))
    };

    if event.trade_id != position.trade_id
        || residual.trade_id != position.trade_id
        || event.market != position.market
        || event.direction != position.direction
        || event.stop != position.stop
        || event.target != position.target
        || residual.market != position.market
        || residual.direction != position.direction
        || residual.entry_price != position.entry_price
        || residual.stop != position.stop
        || residual.target != position.target
        || (event.reason == ExitReason::Target && position.target.is_none())
        || event.signal_candle_time != position.signal_candle_time
        || !(event.quantity > Decimal::ZERO)
        || !(event.quantity < position.quantity)
        || !matches!(
            event.reason,
            ExitReason::Stop
                | ExitReason::Target
                | ExitReason::Strategy
                | ExitReason::Risk
                | ExitReason::Emergency
                | ExitReason::External
                | ExitReason::Liquidation
        )
    {
        return Err(inconsistent());
    }

    let residual_quantity =
        checked_sub(position.quantity, event.quantity).ok_or_else(inconsistent)?;
    let residual_entry_fee = checked_sub(
        position.entry_fee,
        closed_entry_fee(position, event.quantity).map_err(|_| inconsistent())?,
    )
    .ok_or_else(inconsistent)?;
    if !equal(residual.quantity, residual_quantity)
        || !equal(residual.entry_fee, residual_entry_fee)
        || event.timestamp < position.opened_at
        || (event.mode == Mode::Paper && event.timestamp == position.opened_at)
    {
        return Err(inconsistent());
    }

    let gross = gross_pnl(
        position.direction,
        position.entry_price,
        event.price,
        event.quantity,
    )
    .map_err(|_| inconsistent())?;
    let funding = event.funding.unwrap_or(Decimal::ZERO);
    let entry_fee = closed_entry_fee(position, event.quantity).map_err(|_| inconsistent())?;
    let expected_pnl = checked_sub(
        checked_sub(gross, entry_fee).ok_or_else(inconsistent)?,
        event.fee,
    )
    .and_then(|value| checked_sub(value, funding))
    .ok_or_else(inconsistent)?;
    let expected_balance = checked_sub(
        checked_add(state.balance, gross).ok_or_else(inconsistent)?,
        event.fee,
    )
    .and_then(|value| checked_sub(value, funding))
    .ok_or_else(inconsistent)?;

    if event.realized_pnl.is_none()
        || !equal(event.realized_pnl.unwrap_or(Decimal::ZERO), expected_pnl)
        || !equal(event.balance, expected_balance)
    {
        return Err(JournalError(format!(
            "Inconsistent realized P&L for reduce event {}",
            event.event_id
        )));
    }

    state.position = Some(residual.clone());
    state.balance = event.balance;
    if event.balance > state.peak_balance {
        state.peak_balance = event.balance;
    }
    state.closed_trades.push(ClosedTrade {
        timestamp: event.timestamp,
        pnl: event.realized_pnl.unwrap_or(Decimal::ZERO),
    });
    Ok(())
}

fn apply_close(event: &JournalEvent, state: &mut PaperState) -> Result<(), JournalError> {
    validate_exit_trigger(event)?;
    let position = state.position.as_ref().ok_or_else(|| {
        JournalError(format!(
            "Inconsistent execution journal on close event {}",
            event.event_id
        ))
    })?;
    let inconsistent = || {
        JournalError(format!(
            "Inconsistent execution journal on close event {}",
            event.event_id
        ))
    };

    if event.trade_id != position.trade_id
        || event.position.is_some()
        || event.timestamp < position.opened_at
        || (event.mode == Mode::Paper && event.timestamp == position.opened_at)
        || event.quantity != position.quantity
        || event.market != position.market
        || event.direction != position.direction
        || event.stop != position.stop
        || event.target != position.target
        || (event.reason == ExitReason::Target && position.target.is_none())
        || event.signal_candle_time != position.signal_candle_time
        || !matches!(
            event.reason,
            ExitReason::Stop
                | ExitReason::Target
                | ExitReason::Strategy
                | ExitReason::Risk
                | ExitReason::Emergency
                | ExitReason::External
                | ExitReason::Liquidation
        )
    {
        return Err(inconsistent());
    }

    let gross = gross_pnl(
        position.direction,
        position.entry_price,
        event.price,
        position.quantity,
    )
    .map_err(|_| inconsistent())?;
    let funding = event.funding.unwrap_or(Decimal::ZERO);
    let expected_pnl = checked_sub(
        checked_sub(gross, position.entry_fee).ok_or_else(inconsistent)?,
        event.fee,
    )
    .and_then(|value| checked_sub(value, funding))
    .ok_or_else(inconsistent)?;
    let expected_balance = checked_sub(
        checked_add(state.balance, gross).ok_or_else(inconsistent)?,
        event.fee,
    )
    .and_then(|value| checked_sub(value, funding))
    .ok_or_else(inconsistent)?;

    if event.realized_pnl.is_none()
        || !equal(event.realized_pnl.unwrap_or(Decimal::ZERO), expected_pnl)
        || !equal(event.balance, expected_balance)
    {
        return Err(JournalError(format!(
            "Inconsistent realized P&L for event {}",
            event.event_id
        )));
    }

    state.position = None;
    state.balance = event.balance;
    if event.balance > state.peak_balance {
        state.peak_balance = event.balance;
    }
    state.closed_trades.push(ClosedTrade {
        timestamp: event.timestamp,
        pnl: event.realized_pnl.unwrap_or(Decimal::ZERO),
    });
    state.last_closed_at = Some(event.timestamp);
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

    fn d(coefficient: i64, scale: u32) -> Decimal {
        Decimal::new(coefficient, scale)
    }

    fn base_event() -> JournalEvent {
        JournalEvent {
            bot_name: "bot".to_string(),
            network: "testnet".to_string(),
            mode: Mode::Paper,
            event_id: "e".to_string(),
            trade_id: "t1".to_string(),
            event_type: EventType::Open,
            market: "BTC-PERP".to_string(),
            direction: Direction::Long,
            timestamp: Timestamp(0),
            quote_timestamp: Timestamp(0),
            signal_candle_time: Timestamp(0),
            bid: Decimal::from(99),
            ask: Decimal::from(100),
            price: Decimal::from(100),
            quantity: d(1, 1),
            spread: Decimal::from(1),
            slippage: Decimal::from(0),
            fee: d(5, 2),
            balance: d(99995, 2),
            stop: Decimal::from(95),
            target: Some(Decimal::from(110)),
            reason: ExitReason::Signal,
            realized_pnl: None,
            funding: Some(Decimal::ZERO),
            exit_price_source: None,
            exit_evidence: None,
            trigger_candle: None,
            position: Some(OpenPosition {
                trade_id: "t1".to_string(),
                market: "BTC-PERP".to_string(),
                direction: Direction::Long,
                quantity: d(1, 1),
                entry_price: Decimal::from(100),
                entry_fee: d(5, 2),
                size_decimals: Some(5),
                stop: Decimal::from(95),
                target: Some(Decimal::from(110)),
                opened_at: Timestamp(100),
                signal_candle_time: Timestamp(0),
                protection_generation: Some(0),
                funding_settled_through: None,
                protection_evaluated_through: None,
            }),
        }
    }

    fn open_event() -> JournalEvent {
        let mut event = base_event();
        event.timestamp = Timestamp(100);
        event.position.as_mut().unwrap().opened_at = Timestamp(100);
        event
    }

    #[test]
    fn replay_rejects_an_extreme_open_balance() {
        let open = JournalEvent {
            balance: Decimal::MIN,
            ..open_event()
        };
        let error = replay(&[open], Decimal::from(1000), &[], Timestamp(100)).unwrap_err();
        assert!(error.0.contains("Inconsistent execution journal on open"));
    }

    #[test]
    fn replays_open_then_close() {
        let mut open = open_event();
        open.event_id = "e1".to_string();
        open.balance = d(99995, 2);

        let mut close = base_event();
        close.event_id = "e2".to_string();
        close.event_type = EventType::Close;
        close.timestamp = Timestamp(200);
        close.quote_timestamp = Timestamp(200);
        close.signal_candle_time = Timestamp(0);
        close.price = Decimal::from(110);
        close.fee = d(55, 3);
        close.reason = ExitReason::Target;
        close.realized_pnl = Some(d(895, 3));
        close.balance = d(1000895, 3);
        close.position = None;

        let state = replay(&[open, close], Decimal::from(1000), &[], Timestamp(200)).unwrap();
        assert_eq!(state.position, None);
        assert_eq!(state.balance, d(1000895, 3));
        assert_eq!(state.closed_trades.len(), 1);
        assert_eq!(state.closed_trades[0].pnl, d(895, 3));
        assert_eq!(state.last_closed_at, Some(Timestamp(200)));
    }

    #[test]
    fn replays_partial_reduce_then_close() {
        let mut open = open_event();
        open.event_id = "e1".to_string();

        let mut reduce = base_event();
        reduce.event_id = "e2".to_string();
        reduce.event_type = EventType::Reduce;
        reduce.timestamp = Timestamp(150);
        reduce.quote_timestamp = Timestamp(150);
        reduce.price = Decimal::from(105);
        reduce.quantity = d(4, 2);
        reduce.fee = d(21, 3);
        reduce.reason = ExitReason::Stop;
        reduce.realized_pnl = Some(d(159, 3));
        reduce.balance = d(1000129, 3);
        reduce.position = Some(OpenPosition {
            trade_id: "t1".to_string(),
            market: "BTC-PERP".to_string(),
            direction: Direction::Long,
            quantity: d(6, 2),
            entry_price: Decimal::from(100),
            entry_fee: d(3, 2),
            size_decimals: Some(5),
            stop: Decimal::from(95),
            target: Some(Decimal::from(110)),
            opened_at: Timestamp(100),
            signal_candle_time: Timestamp(0),
            protection_generation: Some(1),
            funding_settled_through: None,
            protection_evaluated_through: None,
        });

        let state = replay(&[open, reduce], Decimal::from(1000), &[], Timestamp(150)).unwrap();
        let position = state.position.unwrap();
        assert_eq!(position.quantity, d(6, 2));
        assert_eq!(position.entry_fee, d(3, 2));
        assert_eq!(state.balance, d(1000129, 3));
        assert_eq!(state.closed_trades.len(), 1);
    }

    #[test]
    fn rejects_inconsistent_close() {
        let mut open = open_event();
        open.event_id = "e1".to_string();

        let mut close = base_event();
        close.event_id = "e2".to_string();
        close.event_type = EventType::Close;
        close.timestamp = Timestamp(200);
        close.reason = ExitReason::Target;
        close.realized_pnl = Some(d(999, 3)); // wrong
        close.balance = d(1000895, 3);
        close.position = None;

        let err = replay(&[open, close], Decimal::from(1000), &[], Timestamp(200)).unwrap_err();
        assert!(
            err.0.contains("Inconsistent realized P&L"),
            "message: {}",
            err.0
        );
    }

    #[test]
    fn rejects_open_with_preexisting_position() {
        let mut open = open_event();
        open.event_id = "e1".to_string();
        let mut open2 = open.clone();
        open2.event_id = "e2".to_string();
        open2.trade_id = "t2".to_string();
        open2.position.as_mut().unwrap().trade_id = "t2".to_string();

        let err = replay(&[open, open2], Decimal::from(1000), &[], Timestamp(200)).unwrap_err();
        assert!(err.0.contains("Inconsistent"), "message: {}", err.0);
    }

    #[test]
    fn applies_capital_epochs() {
        let mut open = open_event();
        open.event_id = "e1".to_string();
        // With the epoch seeding 5000, the OPEN debits its fee from 5000.
        open.balance = d(499995, 2);

        let epochs = [ReplayEpoch {
            effective_from: Timestamp(0),
            starting_balance_usd: Decimal::from(5000),
        }];

        let state = replay(&[open], Decimal::from(1000), &epochs, Timestamp(200)).unwrap();
        assert_eq!(state.balance, d(499995, 2));
        assert_eq!(state.capital_usd, Decimal::from(5000));
    }

    #[test]
    fn future_allocation_does_not_change_capital_available_for_sizing() {
        let seed = Decimal::from(1000);
        let epochs = [ReplayEpoch {
            effective_from: Timestamp(200),
            starting_balance_usd: Decimal::from(2000),
        }];
        let before = replay(&[], seed, &epochs, Timestamp(199)).unwrap();
        let after = replay(&[], seed, &epochs, Timestamp(200)).unwrap();
        assert_eq!(before.capital_usd, seed);
        assert_eq!(after.capital_usd, epochs[0].starting_balance_usd);
    }

    #[test]
    fn replays_strategy_exit_without_a_fixed_target() {
        let mut open = open_event();
        open.target = None;
        open.position.as_mut().unwrap().target = None;
        let mut exit = base_event();
        exit.event_id = "strategy-close".to_string();
        exit.event_type = EventType::Close;
        exit.timestamp = Timestamp(200);
        exit.quote_timestamp = exit.timestamp;
        exit.price = Decimal::from(110);
        exit.fee = d(55, 3);
        exit.target = None;
        exit.position = None;
        exit.reason = ExitReason::Strategy;
        exit.realized_pnl = Some(d(895, 3));
        exit.balance = d(1000895, 3);
        let seed = Decimal::from(1000);
        let state = replay(&[open.clone(), exit.clone()], seed, &[], exit.timestamp).unwrap();
        assert!(state.position.is_none());
        assert_eq!(state.last_closed_at, Some(exit.timestamp));
        exit.reason = ExitReason::Target;
        assert!(replay(&[open, exit], seed, &[], Timestamp(200)).is_err());
    }

    #[test]
    fn strategy_candle_boundary_must_match_exit_reason_and_precede_fill() {
        let mut event = base_event();
        event.event_type = EventType::Close;
        event.reason = ExitReason::Strategy;
        event.timestamp = Timestamp(200);
        event.exit_price_source = Some(ExitPriceSource::VenueFill);
        event.exit_evidence = Some(ExitEvidence {
            quote_source: domain::trace::QuoteSource::Book,
            client_order_id: None,
            order_ids: vec![1],
            fill_ids: Vec::new(),
            candle_available: false,
            funding_complete_through: Timestamp(200),
            strategy_candle_close: Some(Timestamp(150)),
        });
        assert!(validate_exit_trigger(&event).is_ok());
        event.exit_evidence.as_mut().unwrap().strategy_candle_close = Some(Timestamp(201));
        assert!(validate_exit_trigger(&event).is_err());
        event.exit_evidence.as_mut().unwrap().strategy_candle_close = Some(Timestamp(0));
        assert!(validate_exit_trigger(&event).is_err());
        event.exit_evidence.as_mut().unwrap().strategy_candle_close = Some(Timestamp(150));
        event.reason = ExitReason::Risk;
        assert!(validate_exit_trigger(&event).is_err());
    }

    fn trigger_candle(close_time: u64) -> CandleSnapshot {
        use domain::trace::{MarketId, PriceSource, Timeframe, TimestampMs};
        CandleSnapshot {
            market: MarketId("BTC-PERP".into()),
            timeframe: Timeframe("5m".into()),
            open_time: TimestampMs(close_time - 100),
            close_time: TimestampMs(close_time),
            open: Decimal::from(100),
            high: Decimal::from(110),
            low: Decimal::from(90),
            close: Decimal::from(105),
            volume: Decimal::ONE,
            source: PriceSource("paper_ohlc".into()),
            observed_at: TimestampMs(close_time),
        }
    }

    fn verified_close() -> (JournalEvent, JournalEvent) {
        let mut open = open_event();
        open.event_id = "e1".into();
        let mut close = base_event();
        close.event_id = "e2".into();
        close.event_type = EventType::Close;
        close.timestamp = Timestamp(200);
        close.quote_timestamp = close.timestamp;
        close.price = Decimal::from(110);
        close.fee = d(55, 3);
        close.reason = ExitReason::Target;
        close.realized_pnl = Some(d(895, 3));
        close.balance = d(1000895, 3);
        close.exit_price_source = Some(ExitPriceSource::TradeOhlc);
        close.trigger_candle = Some(trigger_candle(200));
        close.position = None;
        (open, close)
    }

    #[test]
    fn close_distinguishes_a_verified_paper_trigger_from_an_exchange_fill() {
        let (open, close) = verified_close();
        let state = replay(
            &[open.clone(), close.clone()],
            Decimal::from(1000),
            &[],
            Timestamp(200),
        )
        .unwrap();
        assert_eq!(state.position, None);

        let mut exchange = close.clone();
        exchange.exit_price_source = Some(ExitPriceSource::VenueFill);
        exchange.trigger_candle = None;
        assert!(replay(
            &[open.clone(), exchange],
            Decimal::from(1000),
            &[],
            Timestamp(200)
        )
        .is_ok());

        let mut missing = close.clone();
        missing.trigger_candle = None;
        let err = replay(
            &[open.clone(), missing],
            Decimal::from(1000),
            &[],
            Timestamp(200),
        )
        .unwrap_err();
        assert!(
            err.0.contains("trigger candle provenance"),
            "message: {}",
            err.0
        );

        let mut wrong_time = close;
        wrong_time.trigger_candle = Some(trigger_candle(201));
        assert!(replay(
            &[open, wrong_time],
            Decimal::from(1000),
            &[],
            Timestamp(200)
        )
        .is_err());
    }

    #[test]
    fn reduce_carries_a_verified_paper_trigger_candle() {
        let mut open = open_event();
        open.event_id = "e1".into();
        let mut reduce = base_event();
        reduce.event_id = "e2".into();
        reduce.event_type = EventType::Reduce;
        reduce.timestamp = Timestamp(150);
        reduce.quote_timestamp = reduce.timestamp;
        reduce.price = Decimal::from(105);
        reduce.quantity = d(4, 2);
        reduce.fee = d(21, 3);
        reduce.reason = ExitReason::Stop;
        reduce.realized_pnl = Some(d(159, 3));
        reduce.balance = d(1000129, 3);
        reduce.exit_price_source = Some(ExitPriceSource::TradeOhlc);
        reduce.trigger_candle = Some(trigger_candle(150));
        reduce.position = Some(OpenPosition {
            trade_id: "t1".to_string(),
            market: "BTC-PERP".to_string(),
            direction: Direction::Long,
            quantity: d(6, 2),
            entry_price: Decimal::from(100),
            entry_fee: d(3, 2),
            size_decimals: Some(5),
            stop: Decimal::from(95),
            target: Some(Decimal::from(110)),
            opened_at: Timestamp(100),
            signal_candle_time: Timestamp(0),
            protection_generation: Some(1),
            funding_settled_through: None,
            protection_evaluated_through: None,
        });
        assert!(replay(
            &[open.clone(), reduce.clone()],
            Decimal::from(1000),
            &[],
            Timestamp(150)
        )
        .is_ok());
        let mut missing = reduce;
        missing.trigger_candle = None;
        assert!(replay(&[open, missing], Decimal::from(1000), &[], Timestamp(150)).is_err());
    }

    #[test]
    fn risk_equity_counts_funding_at_settlement_and_only_once_after_close() {
        let mut open = open_event();
        open.event_id = "entry".into();
        let mut close = base_event();
        close.event_id = "risk-close".into();
        close.event_type = EventType::Close;
        close.timestamp = Timestamp(200);
        close.quote_timestamp = close.timestamp;
        close.price = Decimal::from(110);
        close.fee = d(55, 3);
        close.funding = Some(d(2, 1));
        close.reason = ExitReason::Risk;
        close.realized_pnl = Some(d(695, 3));
        close.balance = d(1000695, 3);
        close.position = None;
        let events = [open, close];
        let open = events.first().unwrap();
        let payment = SettledFunding {
            id: "hour".into(),
            trade_id: open.trade_id.clone(),
            settled_at: Timestamp(175),
            amount: d(2, 1),
        };
        let duplicate = [payment.clone(), payment];
        let history = RiskJournal {
            bot_name: &open.bot_name,
            network: &open.network,
            market: &open.market,
            mode: open.mode,
            events: &events,
            funding: &duplicate,
            funding_complete_through: Timestamp(200),
            capital_epochs: &[],
            seed_capital: Decimal::from(1000),
        };
        let before = history
            .before(Timestamp(175), Some(Decimal::from(110)))
            .unwrap();
        let settled = history
            .mark_to_market(Timestamp(175), Some(Decimal::from(110)))
            .unwrap();
        assert_eq!(before.equity - settled.equity, d(2, 1));
        assert_eq!(settled.open_trade_cash_pnl, Some(d(-25, 2)));
        let after = history.mark_to_market(Timestamp(200), None).unwrap();
        assert_eq!(after.equity, settled.equity - d(55, 3));
        assert!(after.open_trade_cash_pnl.is_none());
        let [open, mut legacy_close] = events.clone();
        let booked = legacy_close.funding.unwrap();
        legacy_close.funding = Some(Decimal::ZERO);
        legacy_close.balance += booked;
        legacy_close.realized_pnl = legacy_close.realized_pnl.map(|pnl| pnl + booked);
        let legacy_events = [open, legacy_close];
        let legacy = RiskJournal {
            events: &legacy_events,
            ..history
        };
        assert_eq!(
            legacy.mark_to_market(Timestamp(200), None).unwrap().equity,
            after.equity
        );
        let missing = RiskJournal {
            funding: &[],
            ..history
        };
        assert!(missing.mark_to_market(Timestamp(200), None).is_err());

        let [open, mut close] = events.clone();
        let transfer = Decimal::from(200);
        let epochs = [ReplayEpoch {
            effective_from: Timestamp(180),
            starting_balance_usd: history.seed_capital + transfer,
        }];
        // A persisted close balance is anchored at the post-transfer allocation.
        close.balance += transfer + open.fee;
        let events_with_transfer = [open, close];
        let transferred = RiskJournal {
            events: &events_with_transfer,
            capital_epochs: &epochs,
            ..history
        };
        let with_open_position = transferred
            .mark_to_market_with_capital_transfers(Timestamp(180), Some(Decimal::from(110)))
            .unwrap();
        assert_eq!(with_open_position.equity, settled.equity + transfer);
        let with_closed_position = transferred
            .mark_to_market_with_capital_transfers(Timestamp(200), None)
            .unwrap();
        assert_eq!(with_closed_position.equity, after.equity + transfer);
    }
}
