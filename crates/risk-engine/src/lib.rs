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

//! Pre-trade checks and the account-wide portfolio guard.
//!
//! The pre-trade [`evaluate`] uses the reference price protection, with the entry moved by
//! `SLIPPAGE_BPS` and a quantity constrained by the allocated capital's risk
//! budget, cash, margin, portfolio limits and book depth. The entry signal
//! supplies the protective stop and optional target.
//!
//! Sizing arithmetic uses the oracle's `f64` representation. UTC-day grouping
//! uses `chrono` (`ARCHITECTURE.md` §2, rule 11).

mod inputs;
mod perpetual;
mod portfolio;

use core::fmt;

use chrono::NaiveDate;
use domain::model::{ProtectionLeg, ProtectionRequest};
use domain::quantity::{quantity_quantum, quantize_quantity};
use domain::Decimal;
use serde::{Deserialize, Serialize};

pub use domain::model::RiskContract;
pub use exchange_port::{valid_clock_skew_ms, DEFAULT_MAX_CLOCK_SKEW_MS, MAX_CLOCK_SKEW_LIMIT_MS};
pub use inputs::{conservative_funding_debit_per_unit, executable_close_price};
pub use perpetual::{
    EntryAssessment, EntryReview, ExitReview, OpenRiskPosition, PerpetualRisk,
    PositionRiskDecision, RiskDay, RiskSchedule, RiskTrigger, RiskWakeup,
};
pub use portfolio::{
    evaluate_account_risk_at, AccountRiskLimits, PortfolioDecision, PortfolioSnapshot,
    ReservationTotals,
};

/// Default adverse margin (in basis points) applied beyond the deepest
/// displayed closing book level when visible liquidity does not cover the
/// full position size.
pub const DEFAULT_THIN_BOOK_BPS: f64 = 100.0;

/// Default adverse slippage (in basis points) assumed when a protective stop
/// is executed. It is separate from the entry slippage band so a gap through
/// the stop cannot be underestimated with entry-only slippage.
pub const DEFAULT_STOP_GAP_BPS: f64 = 50.0;

/// Upper bound for the observed-data age limit. Bounds freshness rejection to
/// a bounded window so a huge value cannot silently disable the checks.
pub const MAX_DATA_AGE_MS: i64 = 3_600_000;

fn default_thin_book_bps() -> f64 {
    DEFAULT_THIN_BOOK_BPS
}

fn default_stop_gap_bps() -> f64 {
    DEFAULT_STOP_GAP_BPS
}

fn default_max_clock_skew_ms() -> i64 {
    DEFAULT_MAX_CLOCK_SKEW_MS
}

/// Trade direction, with the uppercase wire name the reference uses in IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Long,
    Short,
}

impl Direction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Long => "LONG",
            Self::Short => "SHORT",
        }
    }
}

/// The strategy signal the pre-trade check consumes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RiskSignal {
    pub id: String,
    pub market: String,
    pub direction: Direction,
    pub candle_open_time: i64,
    pub candle_close_time: i64,
    /// Duration of the strategy's entry candles, in milliseconds.
    pub entry_interval_ms: i64,
    /// Required only when the configured ATR guard is enabled.
    pub atr: Option<f64>,
    pub stop_loss: StopLoss,
    pub take_profit: Option<TakeProfit>,
}

impl RiskSignal {
    pub fn fill_relative_protection(
        &self,
    ) -> Result<domain::model::FillRelativeProtection, RiskError> {
        let to_decimal = |value| {
            Decimal::try_from(value).map_err(|_| RiskError("Invalid relative protection".into()))
        };
        let stop_offset = match (self.direction, self.stop_loss) {
            (_, StopLoss::Price(_)) => None,
            (Direction::Long, StopLoss::Distance(distance)) => Some(to_decimal(-distance)?),
            (Direction::Short, StopLoss::Distance(distance)) => Some(to_decimal(distance)?),
        };
        let target_r_multiple = match self.take_profit {
            Some(TakeProfit::RiskMultiple(multiple)) => Some(to_decimal(multiple)?),
            _ => None,
        };
        Ok(domain::model::FillRelativeProtection {
            stop_offset,
            target_r_multiple,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopLoss {
    Price(f64),
    Distance(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TakeProfit {
    Price(f64),
    RiskMultiple(f64),
}

/// A live quote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RiskQuote {
    pub market: Option<String>,
    pub sz_decimals: Option<u8>,
    pub timestamp: i64,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

/// The open position snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenPosition {
    pub trade_id: String,
    pub market: String,
    pub direction: Direction,
    pub quantity: f64,
    pub entry_price: f64,
    pub entry_fee: f64,
    pub stop: f64,
    pub target: Option<f64>,
    pub opened_at: i64,
}

/// A closed trade.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ClosedTrade {
    pub timestamp: i64,
    pub pnl: f64,
}

/// The paper account state consumed by the pre-trade check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RiskState {
    pub balance: f64,
    pub position: Option<OpenPosition>,
    pub opened_at: Vec<i64>,
    pub closed_trades: Vec<ClosedTrade>,
    pub processed_signals: Vec<String>,
    pub last_closed_at: Option<i64>,
    pub peak_balance: Option<f64>,
    pub capital_usd: Option<f64>,
}

/// An approved entry plan.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct EntryPlan {
    pub price: f64,
    pub quantity: f64,
    pub fee: f64,
    pub spread: f64,
    pub slippage: f64,
    pub stop: f64,
    pub target: Option<f64>,
}

impl EntryPlan {
    /// Convert the approved protective prices to the broker-neutral request.
    pub fn protection_request(&self) -> Result<ProtectionRequest, RiskError> {
        let leg = |price: f64| -> Result<ProtectionLeg, RiskError> {
            let price = Decimal::try_from(price)
                .ok()
                .filter(|price| *price > Decimal::ZERO)
                .ok_or_else(|| RiskError("Invalid protective trigger price".to_string()))?;
            Ok(ProtectionLeg {
                price,
                client_order_id: None,
            })
        };
        Ok(ProtectionRequest {
            stop: leg(self.stop)?,
            target: self.target.map(leg).transpose()?,
        })
    }
}

/// The outcome of a pre-trade check.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "decision")]
pub enum RiskDecision {
    Allowed { plan: EntryPlan },
    Blocked { reason: &'static str },
}

/// Risk configuration, mirroring the reference environment variables.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskConfig {
    pub market: String,
    pub max_daily_trades: usize,
    /// Fraction of capital (e.g. `0.01`).
    pub max_daily_loss: f64,
    /// Fraction; `0` disables.
    pub max_drawdown_pct: f64,
    /// Basis points; `0` disables.
    pub max_spread_bps: f64,
    /// Fraction; `0` disables.
    pub max_atr_pct: f64,
    pub cooldown_candles: u32,
    pub fee_bps: f64,
    pub slippage_bps: f64,
    /// Adverse slippage in basis points assumed for protective stop execution
    /// in sizing and local stop-risk reviews. Separate from entry slippage.
    #[serde(default = "default_stop_gap_bps")]
    pub stop_gap_bps: f64,
    /// Adverse margin in basis points applied beyond the deepest displayed
    /// closing level when visible book liquidity does not cover the position.
    #[serde(default = "default_thin_book_bps")]
    pub thin_book_bps: f64,
    /// Maximum tolerated lead (milliseconds) of a venue-sourced timestamp
    /// ahead of the local clock. Negative values are rejected.
    #[serde(default = "default_max_clock_skew_ms")]
    pub max_clock_skew_ms: i64,
    /// Fraction of the current capital allocation.
    pub risk_per_trade: f64,
    pub leverage: f64,
    pub min_order_value_usd: f64,
    pub max_margin_utilization: f64,
    /// USD; `0` disables the portfolio cap.
    pub max_account_notional_usd: f64,
    pub paper_capital_usd: f64,
}

/// A pre-trade failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RiskError(pub String);

impl fmt::Display for RiskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RiskError {}

impl From<domain::quantity::QuantityError> for RiskError {
    fn from(value: domain::quantity::QuantityError) -> Self {
        Self(value.0)
    }
}

/// The UTC calendar day of a millisecond timestamp, for daily limits.
fn utc_day(ms: i64) -> NaiveDate {
    match chrono::DateTime::from_timestamp_millis(ms) {
        Some(datetime) => datetime.date_naive(),
        None => NaiveDate::MIN,
    }
}

fn positive_fraction(value: f64) -> bool {
    value > 0.0 && value <= 1.0
}

fn bps(basis_points: f64) -> Result<Decimal, RiskError> {
    Decimal::try_from(basis_points)
        .map_err(|_| RiskError("invalid risk amount".to_string()))?
        .checked_div(Decimal::from(10_000))
        .ok_or_else(|| RiskError("risk arithmetic out of range".to_string()))
}

/// Validate the policy parameters shared by the legacy evaluator and the
/// perpetual risk contract.
pub(crate) fn validate_risk_config(config: &RiskConfig) -> Result<(), RiskError> {
    if config.market.is_empty()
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
        || !config.stop_gap_bps.is_finite()
        || !(0.0..10_000.0).contains(&config.stop_gap_bps)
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
        return Err(RiskError(
            "invalid perpetual risk configuration".to_string(),
        ));
    }
    let thin_book = bps(config.thin_book_bps)?;
    let stop_gap = bps(config.stop_gap_bps)?;
    if thin_book <= Decimal::ZERO
        || thin_book >= Decimal::ONE
        || stop_gap < Decimal::ZERO
        || stop_gap >= Decimal::ONE
    {
        return Err(RiskError(
            "invalid perpetual risk configuration".to_string(),
        ));
    }
    Ok(())
}

/// Pre-trade evaluation: decide and size an entry, or block it with a reason.
pub fn evaluate(
    signal: &RiskSignal,
    quote: &RiskQuote,
    state: &RiskState,
    config: &RiskConfig,
) -> Result<RiskDecision, RiskError> {
    validate_risk_config(config)?;
    evaluate_entry(signal, quote, state, config, None)
}

#[derive(Clone, Copy)]
struct EntryBudget {
    risk_usd: f64,
    carry_per_unit: f64,
    available_capital: f64,
}

fn evaluate_entry(
    signal: &RiskSignal,
    quote: &RiskQuote,
    state: &RiskState,
    config: &RiskConfig,
    budget: Option<EntryBudget>,
) -> Result<RiskDecision, RiskError> {
    let invalid_signal = || RiskError("Invalid signal market, ID or entry candle".to_string());
    let interval = signal.entry_interval_ms;

    if interval <= 0
        || signal.candle_open_time < 0
        || signal.candle_open_time.checked_add(interval) != Some(signal.candle_close_time)
        || signal.market != config.market
        || quote
            .market
            .as_deref()
            .is_some_and(|market| market != signal.market)
        || signal.id
            != format!(
                "{}:{}:{}",
                signal.market,
                signal.candle_open_time,
                signal.direction.as_str()
            )
    {
        return Err(invalid_signal());
    }

    let sz_decimals = match quote.sz_decimals {
        Some(decimals) => decimals,
        None => {
            return Err(RiskError(format!(
                "Missing or invalid size precision for {}",
                signal.market
            )))
        }
    };
    if sz_decimals > 8 {
        return Err(RiskError(format!(
            "Missing or invalid size precision for {}",
            signal.market
        )));
    }

    if state.position.is_some() {
        return Ok(RiskDecision::Blocked {
            reason: "position_open",
        });
    }
    if state.processed_signals.iter().any(|id| id == &signal.id) {
        return Ok(RiskDecision::Blocked {
            reason: "duplicate_signal",
        });
    }
    if quote.timestamp < signal.candle_close_time
        || quote.timestamp - signal.candle_close_time >= interval
    {
        return Ok(RiskDecision::Blocked {
            reason: "stale_signal_or_quote",
        });
    }

    let day = utc_day(quote.timestamp);
    let opened_today = state
        .opened_at
        .iter()
        .filter(|opened| utc_day(**opened) == day)
        .count();
    if opened_today >= config.max_daily_trades {
        return Ok(RiskDecision::Blocked {
            reason: "daily_trade_limit",
        });
    }

    let capital = state.capital_usd.unwrap_or(config.paper_capital_usd);
    if !capital.is_finite()
        || capital <= 0.0
        || config.risk_per_trade.is_nan()
        || config.risk_per_trade <= 0.0
        || config.risk_per_trade > 1.0
    {
        return Err(RiskError(
            "Invalid capital allocation or risk fraction".to_string(),
        ));
    }
    if budget.is_none() {
        let daily_pnl: f64 = state
            .closed_trades
            .iter()
            .filter(|trade| utc_day(trade.timestamp) == day)
            .map(|trade| trade.pnl)
            .sum();
        if daily_pnl <= -capital * config.max_daily_loss {
            return Ok(RiskDecision::Blocked {
                reason: "daily_loss_limit",
            });
        }
    }

    let peak = state.peak_balance.unwrap_or(state.balance);
    if config.max_drawdown_pct > 0.0
        && peak > 0.0
        && (peak - state.balance) / peak >= config.max_drawdown_pct
    {
        return Ok(RiskDecision::Blocked {
            reason: "drawdown_limit",
        });
    }

    let mid = (quote.bid + quote.ask) / 2.0;
    if config.max_spread_bps > 0.0
        && mid.is_finite()
        && mid > 0.0
        && (quote.ask - quote.bid) / mid * 10_000.0 > config.max_spread_bps
    {
        return Ok(RiskDecision::Blocked {
            reason: "spread_limit",
        });
    }
    if config.max_atr_pct > 0.0 {
        let atr = signal
            .atr
            .filter(|atr| atr.is_finite() && *atr > 0.0)
            .ok_or_else(|| RiskError("ATR is required for the volatility limit".to_string()))?;
        if mid.is_finite() && mid > 0.0 && atr / mid > config.max_atr_pct {
            return Ok(RiskDecision::Blocked {
                reason: "volatility_limit",
            });
        }
    }

    if let Some(last_closed) = state.last_closed_at {
        if last_closed < 0 {
            return Err(RiskError("Invalid last close timestamp".to_string()));
        }
        if signal.candle_close_time <= last_closed
            || (signal.candle_close_time - last_closed) / interval
                < i64::from(config.cooldown_candles)
        {
            return Ok(RiskDecision::Blocked { reason: "cooldown" });
        }
    }

    // Sizing.
    let fee_rate = config.fee_bps / 10_000.0;
    let slippage_rate = config.slippage_bps / 10_000.0;
    let stop_gap_rate = config.stop_gap_bps / 10_000.0;
    let long = signal.direction == Direction::Long;
    let observed_entry = if long { quote.ask } else { quote.bid };
    let price = observed_entry
        * if long {
            1.0 + slippage_rate
        } else {
            1.0 - slippage_rate
        };
    let (stop, distance) = match signal.stop_loss {
        StopLoss::Price(stop) => (stop, if long { price - stop } else { stop - price }),
        StopLoss::Distance(distance) => (price + if long { -distance } else { distance }, distance),
    };
    let target = signal.take_profit.map(|target| match target {
        TakeProfit::Price(price) => price,
        TakeProfit::RiskMultiple(multiple) => {
            price + (if long { distance } else { -distance }) * multiple
        }
    });

    if !distance.is_finite()
        || distance <= 0.0
        || !stop.is_finite()
        || stop <= 0.0
        || (if long { stop >= price } else { stop <= price })
        || target.is_some_and(|target| {
            !target.is_finite()
                || target <= 0.0
                || if long {
                    target <= price
                } else {
                    target >= price
                }
        })
        || !fee_rate.is_finite()
        || fee_rate < 0.0
        || !(0.0..1.0).contains(&slippage_rate)
        || !(0.0..1.0).contains(&stop_gap_rate)
        || !price.is_finite()
        || price <= 0.0
        || !state.balance.is_finite()
        || state.balance <= 0.0
        || !quote.bid.is_finite()
        || !quote.ask.is_finite()
        || quote.bid <= 0.0
        || quote.ask <= quote.bid
        || !quote.bid_size.is_finite()
        || quote.bid_size < 0.0
        || !quote.ask_size.is_finite()
        || quote.ask_size < 0.0
    {
        return Err(RiskError(
            "Invalid prices, capital or ATR for paper sizing".to_string(),
        ));
    }

    let stop_exit_price = stop
        * if long {
            1.0 - stop_gap_rate
        } else {
            1.0 + stop_gap_rate
        };
    let risk_per_unit = (price - stop_exit_price).abs()
        + fee_rate * (price + stop_exit_price)
        + budget.map_or(0.0, |budget| budget.carry_per_unit);
    let risk_budget = budget.map_or(capital * config.risk_per_trade, |budget| budget.risk_usd);
    if !risk_per_unit.is_finite() || risk_per_unit <= 0.0 {
        return Err(RiskError(
            "Invalid loss estimate at the protective stop".to_string(),
        ));
    }
    let leverage = config.leverage;
    if !leverage.is_finite() || leverage.fract() != 0.0 || leverage < 1.0 || leverage > 50.0 {
        return Err(RiskError("Invalid perpetual leverage".to_string()));
    }
    let min_order_value = config.min_order_value_usd;
    if !min_order_value.is_finite() || min_order_value <= 0.0 {
        return Err(RiskError("Invalid minimum order value".to_string()));
    }

    let available_capital = budget.map_or(state.balance.min(capital), |budget| {
        budget.available_capital
    });
    // A short sells at the bid or lower down to `price`, so the bid is the
    // price that takes the most margin.
    let margin_price = price.max(observed_entry);
    let max_by_cash = available_capital * leverage / (margin_price * (1.0 + fee_rate));
    let margin_utilization = config.max_margin_utilization;
    let max_by_margin =
        available_capital * margin_utilization / (margin_price * (1.0 / leverage + fee_rate));
    let max_by_portfolio = if config.max_account_notional_usd > 0.0 {
        config.max_account_notional_usd / margin_price
    } else {
        f64::INFINITY
    };
    let max_by_risk = risk_budget / risk_per_unit;
    let depth = if long { quote.ask_size } else { quote.bid_size };
    let upper_bound = max_by_cash
        .min(max_by_margin)
        .min(max_by_portfolio)
        .min(max_by_risk)
        .min(depth);
    let mut quantity = quantize_quantity(upper_bound, sz_decimals)?;
    if budget.is_some() && quantity > upper_bound {
        quantity = (quantity - quantity_quantum(sz_decimals)).max(0.0);
    }

    if !quantity.is_finite() || quantity <= 0.0 {
        return Ok(RiskDecision::Blocked {
            reason: if depth <= 0.0 {
                "insufficient_liquidity"
            } else {
                "order_below_minimum"
            },
        });
    }
    if !(quantity * price).is_finite() || quantity * price < min_order_value {
        return Ok(RiskDecision::Blocked {
            reason: "order_below_minimum",
        });
    }

    Ok(RiskDecision::Allowed {
        plan: EntryPlan {
            price,
            quantity,
            fee: price * quantity * fee_rate,
            spread: quote.ask - quote.bid,
            slippage: (price - observed_entry).abs(),
            stop,
            target,
        },
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn config() -> RiskConfig {
        RiskConfig {
            market: "BTC".to_string(),
            max_daily_trades: 4,
            max_daily_loss: 0.01,
            max_drawdown_pct: 0.0,
            max_spread_bps: 0.0,
            max_atr_pct: 0.0,
            cooldown_candles: 2,
            fee_bps: 4.5,
            slippage_bps: 2.0,
            stop_gap_bps: 2.0,
            thin_book_bps: DEFAULT_THIN_BOOK_BPS,
            max_clock_skew_ms: DEFAULT_MAX_CLOCK_SKEW_MS,
            risk_per_trade: 0.0025,
            leverage: 1.0,
            min_order_value_usd: 10.0,
            max_margin_utilization: 1.0,
            max_account_notional_usd: 0.0,
            paper_capital_usd: 10_000.0,
        }
    }

    fn signal() -> RiskSignal {
        RiskSignal {
            id: "BTC:1799999700000:LONG".to_string(),
            market: "BTC".to_string(),
            direction: Direction::Long,
            candle_open_time: 1_799_999_700_000,
            candle_close_time: 1_800_000_000_000,
            entry_interval_ms: 300_000,
            atr: Some(2.0),
            stop_loss: StopLoss::Distance(2.0 * 1.2),
            take_profit: Some(TakeProfit::RiskMultiple(1.5)),
        }
    }

    fn quote() -> RiskQuote {
        RiskQuote {
            market: Some("BTC".to_string()),
            sz_decimals: Some(5),
            timestamp: 1_800_000_000_000,
            bid: 100.0,
            ask: 101.0,
            bid_size: 50.0,
            ask_size: 50.0,
        }
    }

    fn state() -> RiskState {
        RiskState {
            balance: 10_000.0,
            position: None,
            opened_at: vec![],
            closed_trades: vec![],
            processed_signals: vec![],
            last_closed_at: None,
            peak_balance: None,
            capital_usd: None,
        }
    }

    #[test]
    fn sizes_a_long_entry() {
        let decision = evaluate(&signal(), &quote(), &state(), &config()).unwrap();
        match decision {
            RiskDecision::Allowed { plan } => {
                let target = plan.target.unwrap();
                assert!((plan.price - 101.0202).abs() < 1e-9, "price {}", plan.price);
                assert!((plan.stop - 98.6202).abs() < 1e-9, "stop {}", plan.stop);
                assert!((target - 104.6202).abs() < 1e-9, "target {}", target);
                assert!(plan.stop < plan.price && plan.price < target);
                assert!(plan.quantity > 0.0);
                assert!(plan.quantity <= 50.0);
                assert!(
                    (plan.quantity - 9.9619).abs() < 1e-3,
                    "quantity {}",
                    plan.quantity
                );
            }
            RiskDecision::Blocked { reason } => panic!("expected allowed, blocked: {reason}"),
        }
    }

    #[test]
    fn blocks_when_position_open() {
        let mut state = state();
        state.position = Some(OpenPosition {
            trade_id: "t1".to_string(),
            market: "BTC".to_string(),
            direction: Direction::Long,
            quantity: 1.0,
            entry_price: 100.0,
            entry_fee: 0.05,
            stop: 95.0,
            target: Some(110.0),
            opened_at: 1_800_000_000_000,
        });
        assert_eq!(
            evaluate(&signal(), &quote(), &state, &config()).unwrap(),
            RiskDecision::Blocked {
                reason: "position_open"
            }
        );
    }

    #[test]
    fn blocks_duplicate_signal() {
        let mut state = state();
        state.processed_signals.push(signal().id);
        assert_eq!(
            evaluate(&signal(), &quote(), &state, &config()).unwrap(),
            RiskDecision::Blocked {
                reason: "duplicate_signal"
            }
        );
    }

    #[test]
    fn blocks_stale_signal() {
        let mut stale = quote();
        stale.timestamp = 1_800_000_300_000; // 300s after the candle close
        assert_eq!(
            evaluate(&signal(), &stale, &state(), &config()).unwrap(),
            RiskDecision::Blocked {
                reason: "stale_signal_or_quote"
            }
        );
    }

    #[test]
    fn blocks_on_daily_trade_limit() {
        let mut state = state();
        state.opened_at = vec![
            1_800_000_000_000,
            1_800_000_300_000,
            1_800_000_600_000,
            1_800_000_900_000,
        ];
        assert_eq!(
            evaluate(&signal(), &quote(), &state, &config()).unwrap(),
            RiskDecision::Blocked {
                reason: "daily_trade_limit"
            }
        );
    }

    fn approved(
        signal: &RiskSignal,
        quote: &RiskQuote,
        state: &RiskState,
        config: &RiskConfig,
    ) -> EntryPlan {
        let RiskDecision::Allowed { plan } = evaluate(signal, quote, state, config).unwrap() else {
            panic!("expected an approved entry");
        };
        plan
    }

    #[test]
    fn risk_budget_uses_allocated_capital_instead_of_balance_or_leverage() {
        let mut state = state();
        state.capital_usd = Some(1_000.0);
        state.balance = 800.0;
        let mut config = config();
        config.risk_per_trade = 0.01;
        config.slippage_bps = 0.0;
        config.stop_gap_bps = 0.0;
        let mut signal = signal();
        signal.stop_loss = StopLoss::Price(98.0);
        signal.take_profit = None;
        signal.atr = None;

        let without_leverage = approved(&signal, &quote(), &state, &config);
        config.leverage = 3.0;
        let with_leverage = approved(&signal, &quote(), &state, &config);
        state.balance = 1_200.0;
        let after_gain = approved(&signal, &quote(), &state, &config);
        assert_eq!(without_leverage.quantity, with_leverage.quantity);
        assert_eq!(with_leverage.quantity, after_gain.quantity);
        let fee_rate = config.fee_bps / 10_000.0;
        let loss_per_unit = with_leverage.price - with_leverage.stop
            + (with_leverage.price + with_leverage.stop) * fee_rate;
        let estimated_loss = with_leverage.quantity * loss_per_unit;
        let budget = 1_000.0 * config.risk_per_trade;
        assert!(estimated_loss <= budget);
        assert!(estimated_loss + loss_per_unit * 0.00001 > budget);
        let protection = with_leverage.protection_request().unwrap();
        assert_eq!(protection.stop.price, Decimal::from(98));
        assert!(protection.target.is_none());
    }

    #[test]
    fn leverage_can_increase_quantity_when_margin_is_the_binding_limit() {
        let mut state = state();
        state.capital_usd = Some(1_000.0);
        state.balance = 800.0;
        let mut config = config();
        config.risk_per_trade = 0.01;
        config.fee_bps = 0.0;
        config.slippage_bps = 0.0;
        config.stop_gap_bps = 0.0;
        let mut signal = signal();
        signal.stop_loss = StopLoss::Distance(0.5);

        let cash_limit = approved(&signal, &quote(), &state, &config);
        config.leverage = 3.0;
        let risk_limit = approved(&signal, &quote(), &state, &config);
        assert!(risk_limit.quantity > cash_limit.quantity);
        assert!(risk_limit.quantity * risk_limit.price / config.leverage <= state.balance);
        assert!(risk_limit.quantity * (risk_limit.price - risk_limit.stop) <= 10.0);
    }

    #[test]
    fn a_short_filled_at_the_bid_fits_the_available_margin() {
        let mut signal = signal();
        signal.id = "BTC:1799999700000:SHORT".to_string();
        signal.direction = Direction::Short;
        signal.stop_loss = StopLoss::Distance(0.01);
        let mut quote = quote();
        quote.bid_size = 1_000.0;
        let mut config = config();
        config.stop_gap_bps = 0.0;
        config.fee_bps = 0.0;
        config.leverage = 2.0;

        let plan = approved(&signal, &quote, &state(), &config);
        let margin = plan.quantity * quote.bid / config.leverage;
        assert!(margin <= state().balance);
        assert!(margin > state().balance * 0.999);
    }

    #[test]
    fn cooldown_waits_for_full_entry_candles_after_the_close() {
        let close = signal().candle_close_time;
        let mut state = state();
        state.last_closed_at = Some(close + 60_000);
        let mut config = config();
        config.cooldown_candles = 2;
        let mut signal = signal();
        let mut quote = quote();
        for interval in [300_000, 900_000] {
            signal.entry_interval_ms = interval;
            signal.candle_open_time = close + interval;
            signal.candle_close_time = close + interval * 2;
            signal.id = format!("BTC:{}:LONG", signal.candle_open_time);
            quote.timestamp = signal.candle_close_time;
            assert_eq!(
                evaluate(&signal, &quote, &state, &config).unwrap(),
                RiskDecision::Blocked { reason: "cooldown" }
            );
            signal.candle_open_time += interval;
            signal.candle_close_time += interval;
            signal.id = format!("BTC:{}:LONG", signal.candle_open_time);
            quote.timestamp = signal.candle_close_time;
            approved(&signal, &quote, &state, &config);
        }
    }

    #[test]
    fn rejects_invalid_capital_budget_and_protective_levels() {
        let mut state = state();
        state.capital_usd = Some(f64::NAN);
        assert!(evaluate(&signal(), &quote(), &state, &config()).is_err());
        let mut config = config();
        config.risk_per_trade = f64::NAN;
        assert!(evaluate(&signal(), &quote(), &self::state(), &config).is_err());

        let mut signal = signal();
        signal.stop_loss = StopLoss::Price(110.0);
        assert!(evaluate(&signal, &quote(), &self::state(), &self::config()).is_err());
        signal.stop_loss = StopLoss::Price(95.0);
        signal.take_profit = Some(TakeProfit::Price(99.0));
        assert!(evaluate(&signal, &quote(), &self::state(), &self::config()).is_err());
    }
}
