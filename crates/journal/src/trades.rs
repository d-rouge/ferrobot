//! Per-trade totals of the execution journal.

use domain::Decimal;

use crate::{gross_pnl, EventType, JournalError, JournalEvent, SettledFunding};

/// One trade with every execution that belongs to it.
#[derive(Debug, Clone, PartialEq)]
pub struct Trade<'a> {
    pub entry: &'a JournalEvent,
    /// Every execution in order, the entry included.
    pub executions: &'a [JournalEvent],
    /// Quantity-weighted price of the exits so far.
    pub exit_price: Option<Decimal>,
    pub fees: Decimal,
    /// Funding settled so far. A positive amount was paid.
    pub funding: Decimal,
    /// Cash gained so far: price result of the closed quantity, minus all fees
    /// and funding. An open trade has already paid its whole entry fee.
    pub pnl: Decimal,
}

impl<'a> Trade<'a> {
    fn new(
        executions: &'a [JournalEvent],
        payments: &[SettledFunding],
    ) -> Result<Self, JournalError> {
        let overflow = || JournalError("trade amount out of range".to_string());
        let entry = executions
            .first()
            .filter(|event| event.event_type == EventType::Open)
            .ok_or_else(|| JournalError("exit without a recorded opening".to_string()))?;
        let mut fees = Decimal::ZERO;
        let mut gross = Decimal::ZERO;
        let mut closed = Decimal::ZERO;
        let mut proceeds = Decimal::ZERO;
        for event in executions {
            if event.trade_id != entry.trade_id {
                return Err(JournalError("two trades overlap".to_string()));
            }
            fees = fees.checked_add(event.fee).ok_or_else(overflow)?;
            if event.event_type == EventType::Open {
                continue;
            }
            let result = gross_pnl(entry.direction, entry.price, event.price, event.quantity)?;
            gross = gross.checked_add(result).ok_or_else(overflow)?;
            closed = closed.checked_add(event.quantity).ok_or_else(overflow)?;
            proceeds = event
                .price
                .checked_mul(event.quantity)
                .and_then(|value| proceeds.checked_add(value))
                .ok_or_else(overflow)?;
        }
        let mut funding = Decimal::ZERO;
        for payment in payments.iter().filter(|p| p.trade_id == entry.trade_id) {
            funding = funding.checked_add(payment.amount).ok_or_else(overflow)?;
        }
        Ok(Self {
            entry,
            executions,
            exit_price: proceeds.checked_div(closed),
            fees,
            funding,
            pnl: gross
                .checked_sub(fees)
                .and_then(|value| value.checked_sub(funding))
                .ok_or_else(overflow)?,
        })
    }

    /// The execution that ended the trade, absent while it is open.
    pub fn exit(&self) -> Option<&'a JournalEvent> {
        self.executions
            .last()
            .filter(|event| event.event_type == EventType::Close)
    }
}

/// Group a journal, sorted by time, into trades from the oldest.
pub fn trades<'a>(
    events: &'a [JournalEvent],
    funding: &[SettledFunding],
) -> Result<Vec<Trade<'a>>, JournalError> {
    events
        .split_inclusive(|event| event.event_type == EventType::Close)
        .map(|executions| Trade::new(executions, funding))
        .collect()
}
