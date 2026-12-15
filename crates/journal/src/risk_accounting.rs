//! Project risk equity from immutable executions and actual funding payments.

use std::collections::{BTreeMap, BTreeSet};

use domain::model::Timestamp;
use domain::trace::Mode;
use domain::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    gross_pnl, replay_with_cash_flow, EventType, JournalError, JournalEvent, PaperState,
    ReplayEpoch,
};

/// Durable, deduplicatable payment from the venue or deterministic paper feed.
/// A positive amount is paid by the position and a negative amount is received.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettledFunding {
    pub id: String,
    pub trade_id: String,
    pub settled_at: Timestamp,
    pub amount: Decimal,
}

/// Immutable records for one bot, account/network, market and execution mode.
/// The funding watermark attests that all due settlements up to that snapshot
/// were reconciled. The same records reproduce the view after restart.
pub struct RiskJournal<'a> {
    pub bot_name: &'a str,
    pub network: &'a str,
    pub market: &'a str,
    pub mode: Mode,
    pub events: &'a [JournalEvent],
    pub funding: &'a [SettledFunding],
    pub funding_complete_through: Timestamp,
    pub capital_epochs: &'a [ReplayEpoch],
    pub seed_capital: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RiskAccounting {
    /// Reference-compatible trade history and cooldown counters.
    pub journal: PaperState,
    /// Cash including payments at their settlement times.
    pub settled_balance: Decimal,
    pub unrealized_price_pnl: Decimal,
    pub equity: Decimal,
    /// Net realized cash P&L for the whole still-open trade, including prior
    /// partial closes, all paid fees, and settled funding.
    pub open_trade_cash_pnl: Option<Decimal>,
}

impl RiskJournal<'_> {
    /// State immediately before a UTC boundary. Records timestamped exactly
    /// at the cutoff belong to the new day.
    pub fn before(
        &self,
        cutoff: Timestamp,
        mark_price: Option<Decimal>,
    ) -> Result<RiskAccounting, JournalError> {
        let previous = cutoff
            .0
            .checked_sub(1)
            .ok_or_else(|| JournalError("risk cutoff has no preceding timestamp".to_string()))?;
        self.mark_to_market(Timestamp(previous), mark_price)
    }

    pub fn mark_to_market(
        &self,
        as_of: Timestamp,
        mark_price: Option<Decimal>,
    ) -> Result<RiskAccounting, JournalError> {
        self.project(as_of, mark_price, false)
    }

    /// Interpret allocation changes as cash transfers for risk equity. The
    /// reference anchors still validate the balances recorded on execution events.
    pub fn mark_to_market_with_capital_transfers(
        &self,
        as_of: Timestamp,
        mark_price: Option<Decimal>,
    ) -> Result<RiskAccounting, JournalError> {
        self.project(as_of, mark_price, true)
    }

    fn project(
        &self,
        as_of: Timestamp,
        mark_price: Option<Decimal>,
        capital_transfers: bool,
    ) -> Result<RiskAccounting, JournalError> {
        let invalid = |message: &str| JournalError(message.to_string());
        let overflow = || invalid("risk accounting amount out of range");
        if self.funding_complete_through < as_of {
            return Err(invalid("funding history is incomplete at the risk cutoff"));
        }
        if self
            .events
            .windows(2)
            .any(|pair| matches!(pair, [left, right] if left.timestamp > right.timestamp))
        {
            return Err(invalid("execution records are out of sequence"));
        }
        let count = self
            .events
            .partition_point(|event| event.timestamp <= as_of);
        let events = self.events.get(..count).ok_or_else(overflow)?;
        let mut trade_times = BTreeMap::new();
        let mut event_ids = BTreeSet::new();
        for event in events {
            if event.bot_name != self.bot_name
                || event.network != self.network
                || event.market != self.market
                || event.mode != self.mode
                || !event_ids.insert(&event.event_id)
            {
                return Err(invalid(
                    "execution record is duplicated or belongs to another risk scope",
                ));
            }
            match event.event_type {
                EventType::Open => {
                    if trade_times
                        .insert(event.trade_id.as_str(), (event.timestamp, None))
                        .is_some()
                    {
                        return Err(invalid("duplicate trade in risk history"));
                    }
                }
                EventType::Close => {
                    let (_, closed_at) = trade_times
                        .get_mut(event.trade_id.as_str())
                        .ok_or_else(|| invalid("close without recorded opening"))?;
                    *closed_at = Some(event.timestamp);
                }
                EventType::Reduce => {}
            }
        }
        let mut execution_cash_flow = Decimal::ZERO;
        let journal = replay_with_cash_flow(
            events,
            self.seed_capital,
            self.capital_epochs,
            as_of,
            capital_transfers.then_some(&mut execution_cash_flow),
        )?;
        let (balance, funding_start) = if capital_transfers {
            // The active allocation is the seed plus effective net transfers.
            // Add all execution cash flows without resetting them at each epoch.
            (
                journal
                    .capital_usd
                    .checked_add(execution_cash_flow)
                    .ok_or_else(overflow)?,
                Timestamp(0),
            )
        } else {
            let epoch_start = self
                .capital_epochs
                .iter()
                .filter(|epoch| epoch.effective_from <= as_of)
                .map(|epoch| epoch.effective_from)
                .max()
                .unwrap_or(Timestamp(0));
            (journal.balance, epoch_start)
        };
        let open = journal.position.as_ref();
        let mut paid_funding = Decimal::ZERO;
        let mut paid_for_open = Decimal::ZERO;
        let mut payments = BTreeMap::new();
        let mut paid_by_trade = BTreeMap::<&str, Decimal>::new();
        for payment in self
            .funding
            .iter()
            .filter(|payment| payment.settled_at <= as_of)
        {
            let Some((opened, closed)) = trade_times.get(payment.trade_id.as_str()) else {
                return Err(invalid("funding payment has no matching trade"));
            };
            if payment.id.is_empty()
                || payment.settled_at < *opened
                || closed.is_some_and(|closed| payment.settled_at > closed)
            {
                return Err(invalid("funding payment does not match the trade lifetime"));
            }
            if let Some(previous) = payments.insert(&payment.id, payment) {
                if previous != payment {
                    return Err(invalid("conflicting funding payment with the same ID"));
                }
                continue;
            }
            if payment.settled_at >= funding_start {
                paid_funding = paid_funding
                    .checked_add(payment.amount)
                    .ok_or_else(overflow)?;
            }
            if open.is_some_and(|position| position.trade_id == payment.trade_id) {
                paid_for_open = paid_for_open
                    .checked_add(payment.amount)
                    .ok_or_else(overflow)?;
            }
            let total = paid_by_trade.entry(&payment.trade_id).or_default();
            *total = total.checked_add(payment.amount).ok_or_else(overflow)?;
        }
        let mut booked_funding_total = Decimal::ZERO;
        let mut open_trade_cash_pnl = open.map(|position| -position.entry_fee);
        let mut booked_by_trade = BTreeMap::<&str, Decimal>::new();
        for event in events
            .iter()
            .filter(|event| event.event_type != EventType::Open)
        {
            let booked_funding = event.funding.unwrap_or_default();
            // Older live snapshots used zero as a placeholder. Actual exit
            // bookings carry nonzero amounts that must match the payments.
            if let Some(funding) = event.funding.filter(|funding| !funding.is_zero()) {
                let total = booked_by_trade.entry(&event.trade_id).or_default();
                *total = total.checked_add(funding).ok_or_else(overflow)?;
            }
            if event.timestamp >= funding_start {
                booked_funding_total = booked_funding_total
                    .checked_add(booked_funding)
                    .ok_or_else(overflow)?;
            }
            if let Some((position, cash)) = open.zip(open_trade_cash_pnl.as_mut()) {
                if event.trade_id == position.trade_id {
                    *cash = cash
                        .checked_add(event.realized_pnl.unwrap_or_default())
                        .and_then(|cash| cash.checked_add(booked_funding))
                        .ok_or_else(overflow)?;
                }
            }
        }
        for (trade, booked) in booked_by_trade {
            if trade_times
                .get(trade)
                .is_some_and(|(_, closed)| closed.is_some())
                && !crate::equal(
                    booked,
                    paid_by_trade.get(trade).copied().unwrap_or_default(),
                )
            {
                return Err(invalid(
                    "settled funding does not reconcile with the closed trade",
                ));
            }
        }
        if let Some(cash) = open_trade_cash_pnl.as_mut() {
            *cash = cash.checked_sub(paid_for_open).ok_or_else(overflow)?;
        }
        // The reference journal books funding at exits. Undo those amounts in
        // this projection and apply the actual payments once, at settlement.
        let settled_balance = balance
            .checked_add(booked_funding_total)
            .and_then(|balance| balance.checked_sub(paid_funding))
            .ok_or_else(overflow)?;
        let unrealized_price_pnl = if let Some(position) = open {
            let mark = mark_price
                .filter(|mark| *mark > Decimal::ZERO)
                .ok_or_else(|| invalid("open exposure requires a verified mark"))?;
            gross_pnl(
                position.direction,
                position.entry_price,
                mark,
                position.quantity,
            )?
        } else {
            Decimal::ZERO
        };
        let equity = settled_balance
            .checked_add(unrealized_price_pnl)
            .ok_or_else(overflow)?;
        Ok(RiskAccounting {
            journal,
            settled_balance,
            unrealized_price_pnl,
            equity,
            open_trade_cash_pnl,
        })
    }
}
