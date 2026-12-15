//! Common risk contract for isolated bot allocations trading perpetuals.

use chrono::{DateTime, Utc};
use domain::model::{RiskContract, PERPETUAL_BOT_RISK};
use domain::{Decimal, RiskExit};
use serde::{Deserialize, Serialize};

use crate::{
    evaluate_entry, Direction, EntryBudget, RiskConfig, RiskDecision, RiskError, RiskQuote,
    RiskSignal, RiskState,
};

/// Opening snapshot of one bot's UTC risk day. Persist this before admitting
/// orders. Equity includes the mark of any position carried over midnight.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskDay {
    calendar_day_utc: String,
    opening_equity: Decimal,
    operating_capital: Decimal,
    allocation_ceiling: Decimal,
    surplus_at_open: Decimal,
    #[serde(default)]
    daily_loss_latched: bool,
}

impl RiskDay {
    /// Use a reconciled midnight snapshot, or opening allocation at first start.
    /// The surplus remains reserved until released by a capital allocation event.
    pub fn open(
        at_ms: i64,
        settled_balance: Decimal,
        unrealized_price_pnl: Decimal,
        allocation_ceiling: Decimal,
    ) -> Result<Self, RiskError> {
        if allocation_ceiling <= Decimal::ZERO {
            return Err(invalid("invalid allocation ceiling"));
        }
        Ok(Self {
            calendar_day_utc: day_utc(at_ms)?,
            opening_equity: add(settled_balance, unrealized_price_pnl)?,
            operating_capital: settled_balance.min(allocation_ceiling).max(Decimal::ZERO),
            allocation_ceiling,
            surplus_at_open: sub(settled_balance, allocation_ceiling)?.max(Decimal::ZERO),
            daily_loss_latched: false,
        })
    }

    pub fn operating_capital(&self) -> Decimal {
        self.operating_capital
    }

    pub fn opening_equity(&self) -> Decimal {
        self.opening_equity
    }

    pub fn surplus_at_open(&self) -> Decimal {
        self.surplus_at_open
    }

    pub fn allocation_ceiling(&self) -> Decimal {
        self.allocation_ceiling
    }

    pub fn covers_day(&self, at_ms: i64) -> bool {
        day_utc(at_ms).is_ok_and(|day| day == self.calendar_day_utc)
    }

    pub fn calendar_day_utc(&self) -> &str {
        &self.calendar_day_utc
    }

    pub fn daily_loss_latched(&self) -> bool {
        self.daily_loss_latched
    }

    /// Latch the entry pause until the next UTC day snapshot is opened.
    /// Position management continues using the existing risk day.
    pub fn latch_daily_loss(&mut self) {
        self.daily_loss_latched = true;
    }

    /// Update and persistable-return the daily loss latch from a reconciled
    /// equity observation. Returns true while the entry pause is latched.
    pub fn update_loss_latch(
        &mut self,
        now_ms: i64,
        equity: Decimal,
        net_transfers: Decimal,
        max_daily_loss_fraction: f64,
    ) -> Result<bool, RiskError> {
        if !max_daily_loss_fraction.is_finite()
            || max_daily_loss_fraction <= 0.0
            || max_daily_loss_fraction > 1.0
        {
            return Err(invalid("invalid daily loss fraction"));
        }
        let limit = mul(self.operating_capital, decimal(max_daily_loss_fraction)?)?;
        if self.pnl(now_ms, equity, net_transfers)? <= -limit {
            self.daily_loss_latched = true;
        }
        Ok(self.daily_loss_latched)
    }

    /// Equity includes settled funding. Net transfers are signed inflows since opening.
    pub fn pnl(
        &self,
        now_ms: i64,
        equity: Decimal,
        net_transfers: Decimal,
    ) -> Result<Decimal, RiskError> {
        if self.calendar_day_utc != day_utc(now_ms)? {
            return Err(invalid("missing opening snapshot for the current UTC day"));
        }
        sub(sub(equity, self.opening_equity)?, net_transfers)
    }
}

/// One versioned policy for any bot trading perpetuals under an allocation.
/// The strategy supplies signals and protective levels. The executor supplies
/// reconciled account state, prices, and instrument constraints.
pub struct PerpetualRisk {
    config: RiskConfig,
    max_data_age_ms: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryReview {
    pub now_ms: i64,
    pub signal: RiskSignal,
    pub quote: RiskQuote,
    pub state: RiskState,
    pub day: RiskDay,
    pub equity: Decimal,
    pub net_transfers: Decimal,
    /// Surplus still earmarked for release and included in state.balance.
    pub unreleased_surplus: Decimal,
    pub venue_available_margin: Decimal,
    /// Funding reserve per unit, derived from the next relevant settlement.
    pub next_funding_debit_per_unit: Decimal,
    /// Operator or shared guard has paused only new exposure.
    #[serde(default)]
    pub entries_paused: bool,
    /// A durable submitted intent awaiting venue or journal confirmation.
    pub action_pending: bool,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct EntryAssessment {
    pub decision: RiskDecision,
    /// Persist the authorized budget with the trade before submitting its entry.
    pub approved_trade_budget: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskTrigger {
    Book,
    CandleClosed,
    Fill,
    ProtectionChanged,
    BeforeFunding,
    FundingCheck,
    FundingSettled,
    Watchdog,
}

/// An event loop waits for market/execution events or for this fallback timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskSchedule {
    pub watchdog_interval_ms: i64,
    pub funding_lead_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RiskWakeup {
    pub at_ms: i64,
    pub trigger: RiskTrigger,
}

impl RiskSchedule {
    /// Once the funding preview was evaluated, pass the settlement timestamp
    /// as reviewed to suppress repeated timer wakeups for that interval.
    pub fn next_wakeup(
        &self,
        now_ms: i64,
        last_review_ms: i64,
        next_settlement_ms: Option<i64>,
        reviewed_settlement_ms: Option<i64>,
    ) -> Result<RiskWakeup, RiskError> {
        if self.watchdog_interval_ms <= 0
            || self.funding_lead_ms < 0
            || last_review_ms < 0
            || last_review_ms > now_ms
        {
            return Err(invalid("invalid risk schedule"));
        }
        let watchdog = last_review_ms
            .checked_add(self.watchdog_interval_ms)
            .ok_or_else(|| invalid("risk watchdog is out of timestamp range"))?
            .max(now_ms);
        if let Some(settlement) = next_settlement_ms {
            if settlement < 0 {
                return Err(invalid("invalid funding settlement timestamp"));
            }
            if settlement > now_ms && Some(settlement) != reviewed_settlement_ms {
                let preview = settlement.saturating_sub(self.funding_lead_ms).max(now_ms);
                if preview <= watchdog {
                    return Ok(RiskWakeup {
                        at_ms: preview,
                        trigger: RiskTrigger::BeforeFunding,
                    });
                }
            }
            // Settlement completion is tracked independently of ordinary risk
            // reviews: a book/candle review at or after the settlement
            // timestamp must not suppress the due funding check while the
            // settlement is still unresolved.
            if settlement <= watchdog {
                return Ok(RiskWakeup {
                    at_ms: settlement.max(now_ms),
                    trigger: RiskTrigger::FundingCheck,
                });
            }
        }
        Ok(RiskWakeup {
            at_ms: watchdog,
            trigger: RiskTrigger::Watchdog,
        })
    }
}

/// Remaining exposure from a confirmed fill and journal. Net cash P&L includes
/// prior partial closes, paid fees and settled funding for the entire trade.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenRiskPosition {
    pub trade_id: String,
    pub market: String,
    pub direction: Direction,
    pub quantity: Decimal,
    pub entry_price: Decimal,
    pub net_cash_pnl: Decimal,
    pub approved_trade_budget: Decimal,
    pub size_decimals: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExitReview {
    /// Stable and unique for this trade across retries of the same event.
    pub event_id: String,
    pub trigger: RiskTrigger,
    pub now_ms: i64,
    pub quote_as_of_ms: i64,
    pub protection_as_of_ms: i64,
    pub position: OpenRiskPosition,
    /// Executable closing price estimate for this size, including closing-side
    /// liquidity and adverse execution slippage, before exit fees.
    pub executable_close_price: Decimal,
    /// Exchange-confirmed reduce-only protective stop trigger.
    pub stop_trigger: Decimal,
    pub stop_covered_quantity: Decimal,
    /// Conservative debit per unit through the next relevant settlement.
    pub next_funding_debit_per_unit: Decimal,
    pub action_pending: bool,
}

/// Order quantities are requests for reduce-only execution. Reconcile each
/// acknowledgement and fill, then review the resulting residual.
///
/// The decision is taken on the full displayed book (see
/// [`executable_close_price`](crate::executable_close_price)), while the
/// reduce-only IOC is still limited to the configured slippage band. On a thin
/// book `Close` is therefore best effort: it can fill only the in-band
/// liquidity, the residual stays protected by the venue stop and is reviewed
/// again on the next book update until the position is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "decision")]
pub enum PositionRiskDecision {
    Hold,
    Reconcile { reason: &'static str },
    Reduce { request: RiskExit },
    Close { request: RiskExit },
}

impl PerpetualRisk {
    pub const CONTRACT: RiskContract = PERPETUAL_BOT_RISK;

    pub fn new(config: RiskConfig, max_data_age_ms: i64) -> Result<Self, RiskError> {
        if config.market.is_empty()
            || max_data_age_ms <= 0
            || !positive_fraction(config.risk_per_trade)
            || !positive_fraction(config.max_daily_loss)
            || config.risk_per_trade > config.max_daily_loss
            || !positive_fraction(config.max_margin_utilization)
            || !config.max_drawdown_pct.is_finite()
            || !(0.0..=1.0).contains(&config.max_drawdown_pct)
            || !config.max_atr_pct.is_finite()
            || config.max_atr_pct < 0.0
            || !config.max_spread_bps.is_finite()
            || config.max_spread_bps < 0.0
            || !config.fee_bps.is_finite()
            || !(0.0..10_000.0).contains(&config.fee_bps)
            || !config.slippage_bps.is_finite()
            || !(0.0..10_000.0).contains(&config.slippage_bps)
            || !config.thin_book_bps.is_finite()
            || config.thin_book_bps <= 0.0
            || config.thin_book_bps >= 10_000.0
            || !crate::valid_clock_skew_ms(config.max_clock_skew_ms)
            || !config.max_account_notional_usd.is_finite()
            || config.max_account_notional_usd < 0.0
            || !config.leverage.is_finite()
            || config.leverage.fract() != 0.0
            || !(1.0..=50.0).contains(&config.leverage)
            || !config.min_order_value_usd.is_finite()
            || config.min_order_value_usd <= 0.0
            || !config.paper_capital_usd.is_finite()
            || config.paper_capital_usd <= 0.0
        {
            return Err(invalid("invalid perpetual risk configuration"));
        }
        let thin_book = bps(config.thin_book_bps)?;
        if thin_book <= Decimal::ZERO || thin_book >= Decimal::ONE {
            return Err(invalid("invalid perpetual risk configuration"));
        }
        Ok(Self {
            config,
            max_data_age_ms,
        })
    }

    pub fn review_entry(&self, review: &EntryReview) -> Result<EntryAssessment, RiskError> {
        if review.entries_paused {
            return Ok(blocked("entries_paused"));
        }
        if review.action_pending {
            return Ok(blocked("action_pending"));
        }
        if review.day.daily_loss_latched {
            return Ok(blocked("daily_loss_limit"));
        }
        if !self.is_fresh(review.now_ms, review.quote.timestamp) {
            return Ok(blocked("stale_quote"));
        }
        if review.quote.market.as_deref() != Some(self.config.market.as_str())
            || review.quote.sz_decimals.is_none()
            || review
                .state
                .peak_balance
                .is_some_and(|balance| !balance.is_finite())
        {
            return Err(invalid(
                "unverified entry market, size precision or equity history",
            ));
        }
        if review.unreleased_surplus < Decimal::ZERO
            || review.unreleased_surplus > review.day.surplus_at_open
            || review.venue_available_margin < Decimal::ZERO
            || review.next_funding_debit_per_unit < Decimal::ZERO
            || review.day.operating_capital < Decimal::ZERO
            || review.day.allocation_ceiling <= Decimal::ZERO
            || review.day.operating_capital > review.day.allocation_ceiling
            || review.day.surplus_at_open < Decimal::ZERO
        {
            return Err(invalid("invalid entry risk snapshot"));
        }
        let daily_pnl = review
            .day
            .pnl(review.now_ms, review.equity, review.net_transfers)?;
        let daily_limit = mul(
            review.day.operating_capital,
            decimal(self.config.max_daily_loss)?,
        )?;
        let daily_remaining = add(daily_limit, daily_pnl)?;
        if daily_limit <= Decimal::ZERO || daily_remaining <= Decimal::ZERO {
            return Ok(blocked("daily_loss_limit"));
        }
        let balance = sub(decimal(review.state.balance)?, review.unreleased_surplus)?;
        // Margin is capped by the *active* allocation, which can change during
        // the day, while the opening capital and daily loss ceiling stay
        // fixed in the immutable RiskDay snapshot.
        let active_allocation = match review.state.capital_usd {
            Some(value) if value.is_finite() && value > 0.0 => decimal(value)?,
            Some(_) => return Err(invalid("invalid entry risk snapshot")),
            None => review.day.allocation_ceiling,
        };
        let margin = balance
            .min(review.venue_available_margin)
            .min(active_allocation);
        if margin <= Decimal::ZERO {
            return Ok(blocked("margin_unavailable"));
        }
        let budget = mul(balance, decimal(self.config.risk_per_trade)?)?
            .min(daily_limit)
            .min(daily_remaining);
        let decision = evaluate_entry(
            &review.signal,
            &review.quote,
            &review.state,
            &self.config,
            Some(EntryBudget {
                risk_usd: budget.as_f64(),
                available_capital: margin.as_f64(),
                carry_per_unit: review.next_funding_debit_per_unit.as_f64(),
            }),
        )?;
        Ok(EntryAssessment {
            approved_trade_budget: matches!(decision, RiskDecision::Allowed { .. })
                .then_some(budget),
            decision,
        })
    }

    /// Evaluate on a market, funding or execution event. The caller serializes
    /// orders per trade, persists intent before dispatch and reconciles failures.
    pub fn review_open(&self, review: &ExitReview) -> Result<PositionRiskDecision, RiskError> {
        use PositionRiskDecision as Decision;
        if review.action_pending {
            return Ok(Decision::Reconcile {
                reason: "action_pending",
            });
        }
        if !self.is_fresh(review.now_ms, review.quote_as_of_ms)
            || !self.is_fresh(review.now_ms, review.protection_as_of_ms)
        {
            return Ok(Decision::Reconcile {
                reason: "stale_risk_evidence",
            });
        }
        let position = &review.position;
        let quantity = position.quantity;
        if review.event_id.is_empty()
            || position.trade_id.is_empty()
            || position.market != self.config.market
            || position.size_decimals > 8
            || quantity <= Decimal::ZERO
            || position.entry_price <= Decimal::ZERO
            || position.approved_trade_budget <= Decimal::ZERO
            || review.executable_close_price <= Decimal::ZERO
            || review.next_funding_debit_per_unit < Decimal::ZERO
        {
            return Err(invalid("invalid open risk snapshot"));
        }
        if review.stop_trigger <= Decimal::ZERO || review.stop_covered_quantity < quantity {
            return Ok(Decision::Reconcile {
                reason: "stop_coverage_unverified",
            });
        }
        let request = |quantity| RiskExit {
            decision_id: review.event_id.clone(),
            trade_id: position.trade_id.clone(),
            market: position.market.clone(),
            position_direction: match position.direction {
                Direction::Long => domain::model::Direction::Long,
                Direction::Short => domain::model::Direction::Short,
            },
            decided_at_ms: review.now_ms,
            quantity,
        };
        let close = || Decision::Close {
            request: request(quantity),
        };
        let fee_rate = bps(self.config.fee_bps)?;
        let slippage = bps(self.config.slippage_bps)?;
        let long = position.direction == Direction::Long;
        let at = |price| -> Result<Decimal, RiskError> {
            let gross = if long {
                sub(price, position.entry_price)?
            } else {
                sub(position.entry_price, price)?
            };
            sub(gross, mul(price, fee_rate)?)
        };
        let now_per_unit = at(review.executable_close_price)?;
        let now_pnl = add(position.net_cash_pnl, mul(quantity, now_per_unit)?)?;
        let loss_floor = -position.approved_trade_budget;
        if now_pnl <= loss_floor {
            return Ok(close());
        }
        let stop_execution = if long {
            mul(review.stop_trigger, sub(Decimal::ONE, slippage)?)?
                .min(review.executable_close_price)
        } else {
            mul(review.stop_trigger, add(Decimal::ONE, slippage)?)?
                .max(review.executable_close_price)
        };
        let stop_per_unit = sub(at(stop_execution)?, review.next_funding_debit_per_unit)?;
        let stop_pnl = add(position.net_cash_pnl, mul(quantity, stop_per_unit)?)?;
        if stop_pnl >= loss_floor {
            return Ok(Decision::Hold);
        }

        // Moving one unit from the stop scenario to an immediate closing fill
        // improves the total trade P&L by this difference.
        let improvement = sub(now_per_unit, stop_per_unit)?;
        if improvement <= Decimal::ZERO {
            return Ok(close());
        }
        let needed = div(sub(loss_floor, stop_pnl)?, improvement)?;
        let minimum_value = decimal(self.config.min_order_value_usd)?;
        let reduce_quantity = needed
            .max(div(minimum_value, review.executable_close_price)?)
            .round_dp_with_strategy(
                u32::from(position.size_decimals),
                domain::DecimalRounding::ToPositiveInfinity,
            );
        let residual = sub(quantity, reduce_quantity)?;
        if residual <= Decimal::ZERO || mul(residual, stop_execution)? < minimum_value {
            return Ok(close());
        }
        Ok(Decision::Reduce {
            request: request(reduce_quantity),
        })
    }

    /// Apply the policy's observation age limit and configured clock-skew
    /// tolerance to reconciled market evidence. A venue timestamp may lead
    /// the local clock by at most `max_clock_skew_ms`.
    pub fn is_fresh(&self, now: i64, as_of: i64) -> bool {
        as_of >= 0
            && as_of.saturating_sub(now) <= self.config.max_clock_skew_ms
            && now.saturating_sub(as_of) <= self.max_data_age_ms
    }
}

fn invalid(message: &str) -> RiskError {
    RiskError(message.to_string())
}

fn blocked(reason: &'static str) -> EntryAssessment {
    EntryAssessment {
        decision: RiskDecision::Blocked { reason },
        approved_trade_budget: None,
    }
}

fn positive_fraction(value: f64) -> bool {
    value > 0.0 && value <= 1.0
}

fn day_utc(at_ms: i64) -> Result<String, RiskError> {
    DateTime::<Utc>::from_timestamp_millis(at_ms)
        .filter(|_| at_ms >= 0)
        .map(|timestamp| timestamp.date_naive().to_string())
        .ok_or_else(|| invalid("invalid UTC risk timestamp"))
}

fn decimal(value: f64) -> Result<Decimal, RiskError> {
    Decimal::try_from(value).map_err(|_| invalid("invalid risk amount"))
}

fn bps(basis_points: f64) -> Result<Decimal, RiskError> {
    div(decimal(basis_points)?, Decimal::from(10_000))
}

fn add(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_add(right)
        .ok_or_else(|| invalid("risk arithmetic out of range"))
}

fn sub(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_sub(right)
        .ok_or_else(|| invalid("risk arithmetic out of range"))
}

fn mul(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_mul(right)
        .ok_or_else(|| invalid("risk arithmetic out of range"))
}

fn div(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_div(right)
        .ok_or_else(|| invalid("risk arithmetic out of range"))
}
