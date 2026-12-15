//! Cadence comparison metrics for candle-close-only versus event-driven risk
//! review over the same deterministic signals and observations.

use std::collections::BTreeMap;

use domain::Decimal;
use journal::{EventType, ExitReason};
use serde::{Deserialize, Serialize};

use crate::risk_runtime::RiskRuntime;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CadenceMetrics {
    pub schedule: String,
    pub entries: u32,
    pub reductions: u32,
    pub closes: u32,
    pub risk_exits: u32,
    pub fees: Decimal,
    pub realized_slippage: Decimal,
    pub settled_funding: Decimal,
    pub realized_pnl: Decimal,
    pub worst_trade_pnl: Decimal,
    pub risk_budget_overshoot: Decimal,
}

/// Measure exits, reductions, realized slippage/fees/funding and budget
/// overshoot from the durable journal and approved trade budgets.
pub fn measure_cadence(schedule: &str, runtime: &RiskRuntime) -> Result<CadenceMetrics, String> {
    let state = runtime.persisted_state();
    let mut entries = 0u32;
    let mut reductions = 0u32;
    let mut closes = 0u32;
    let mut risk_exits = 0u32;
    let mut fees = Decimal::ZERO;
    let mut realized_slippage = Decimal::ZERO;
    let mut realized_pnl = Decimal::ZERO;
    let mut per_trade = BTreeMap::<String, Decimal>::new();
    for event in &state.events {
        fees = fees
            .checked_add(event.fee)
            .ok_or_else(|| "cadence fee overflow".to_string())?;
        realized_slippage = event
            .slippage
            .checked_mul(event.quantity)
            .and_then(|cost| realized_slippage.checked_add(cost))
            .ok_or_else(|| "cadence slippage overflow".to_string())?;
        match event.event_type {
            EventType::Open => entries = entries.saturating_add(1),
            EventType::Reduce => {
                reductions = reductions.saturating_add(1);
                if event.reason == ExitReason::Risk {
                    risk_exits = risk_exits.saturating_add(1);
                }
            }
            EventType::Close => {
                closes = closes.saturating_add(1);
                if event.reason == ExitReason::Risk {
                    risk_exits = risk_exits.saturating_add(1);
                }
            }
        }
        if event.event_type != EventType::Open {
            if let Some(pnl) = event.realized_pnl {
                realized_pnl = realized_pnl
                    .checked_add(pnl)
                    .ok_or_else(|| "cadence realized P&L overflow".to_string())?;
                let entry = per_trade
                    .entry(event.trade_id.clone())
                    .or_insert(Decimal::ZERO);
                *entry = entry
                    .checked_add(pnl)
                    .ok_or_else(|| "cadence trade P&L overflow".to_string())?;
            }
        }
    }
    let mut settled_funding = Decimal::ZERO;
    for payment in &state.funding {
        settled_funding = settled_funding
            .checked_add(payment.amount)
            .ok_or_else(|| "cadence funding overflow".to_string())?;
        let entry = per_trade
            .entry(payment.trade_id.clone())
            .or_insert(Decimal::ZERO);
        *entry = entry
            .checked_sub(payment.amount)
            .ok_or_else(|| "cadence trade P&L overflow".to_string())?;
    }
    let mut worst_trade_pnl = Decimal::ZERO;
    let mut risk_budget_overshoot = Decimal::ZERO;
    for (trade, pnl) in &per_trade {
        if *pnl < worst_trade_pnl {
            worst_trade_pnl = *pnl;
        }
        if let Some(budget) = state.approved_budgets.get(trade) {
            let loss = Decimal::ZERO.checked_sub(*pnl).unwrap_or(Decimal::ZERO);
            let overshoot = loss
                .checked_sub(*budget)
                .unwrap_or(Decimal::ZERO)
                .max(Decimal::ZERO);
            if overshoot > risk_budget_overshoot {
                risk_budget_overshoot = overshoot;
            }
        }
    }
    Ok(CadenceMetrics {
        schedule: schedule.to_string(),
        entries,
        reductions,
        closes,
        risk_exits,
        fees,
        realized_slippage,
        settled_funding,
        realized_pnl,
        worst_trade_pnl,
        risk_budget_overshoot,
    })
}
