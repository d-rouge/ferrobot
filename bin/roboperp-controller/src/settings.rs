//! Bot settings sent by the panel, and the start event derived from them.
use domain::Decimal;
use lighter::Perpetual;
use risk_engine::{PerpetualRisk, RiskConfig};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use strategies::{EmaAtrParameters, EmaAtrPullback};

const MAX_DATA_AGE_MS: i64 = 5_000;
const HISTORY_BARS: usize = 500;
const SLIPPAGE_BPS: f64 = 2.0;
/// Fixed in `roboperp-bot --mode exchange`.
const EXCHANGE_MAX_DATA_AGE_MS: i64 = 30_000;
/// Hyperliquid's taker fee without discounts, and its smallest order.
const BASE_TAKER_FEE_BPS: f64 = 4.5;
const MIN_ORDER_USD: f64 = 10.0;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Settings {
    pub name: String,
    pub mode: BotMode,
    /// For a testnet bot only: the account it trades and the key it signs with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange: Option<ExchangeAccess>,
    pub market: String,
    pub capital_usd: Decimal,
    pub strategy: Strategy,
    pub risk: Risk,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BotMode {
    Paper,
    /// Hyperliquid testnet: real orders, test money.
    Testnet,
    /// Known only to be refused clearly.
    Mainnet,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExchangeAccess {
    pub account_id: String,
    pub key_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StrategyKind {
    EmaAtrPullback,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Strategy {
    pub kind: StrategyKind,
    pub entry_timeframe: String,
    pub trend_timeframe: String,
    pub fast_period: u32,
    pub slow_period: u32,
    pub signal_period: u32,
    pub atr_period: u32,
    pub stop_atr_multiple: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_profit_r: Option<f64>,
}

/// The limits the user chooses. Fractions, so `0.01` is 1%.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Risk {
    pub risk_per_trade: f64,
    pub max_daily_loss: f64,
    pub max_drawdown: f64,
    pub max_daily_trades: u32,
    pub leverage: u32,
}

fn interval_ms(timeframe: &str) -> Result<i64, String> {
    lighter::interval_ms(&domain::model::Timeframe(timeframe.into()))
        .ok()
        .and_then(|ms| i64::try_from(ms).ok())
        .ok_or_else(|| format!("unsupported timeframe {timeframe:?}"))
}

fn positive(value: f64) -> bool {
    value.is_finite() && value > 0.0
}

/// Candle intervals in milliseconds, once the choices make sense together.
struct Intervals {
    entry: i64,
    trend: i64,
}

fn check(settings: &Settings, market: &str) -> Result<Intervals, String> {
    let Settings {
        strategy,
        risk,
        capital_usd,
        ..
    } = settings;
    if *capital_usd <= Decimal::ZERO {
        return Err("capitalUsd must be greater than zero".into());
    }
    let entry = interval_ms(&strategy.entry_timeframe)?;
    let trend = interval_ms(&strategy.trend_timeframe)?;
    let history = EmaAtrPullback::with_timeframes(
        EmaAtrParameters {
            fast_period: strategy.fast_period,
            slow_period: strategy.slow_period,
            signal_period: strategy.signal_period,
            atr_period: strategy.atr_period,
        },
        market,
        trend,
        entry,
    )
    .map_err(|error| error.to_string())?
    .minimum_history();
    if history.0.max(history.1) > HISTORY_BARS {
        return Err(format!("strategy needs more than {HISTORY_BARS} candles"));
    }
    if !positive(strategy.stop_atr_multiple) || strategy.take_profit_r.is_some_and(|r| !positive(r))
    {
        return Err("stopAtrMultiple and takeProfitR must be greater than zero".into());
    }
    if risk.max_daily_trades == 0 || !positive(risk.max_drawdown) {
        return Err("maxDailyTrades and maxDrawdown must be greater than zero".into());
    }
    Ok(Intervals { entry, trend })
}

/// The user's limits plus the margins fixed by the controller.
fn limits(
    settings: &Settings,
    market: &str,
    fee_bps: f64,
    min_order_value_usd: f64,
    max_data_age_ms: i64,
) -> Result<RiskConfig, String> {
    let risk = &settings.risk;
    let limits = RiskConfig {
        market: market.to_owned(),
        max_daily_trades: usize::try_from(risk.max_daily_trades).map_err(|e| e.to_string())?,
        max_daily_loss: risk.max_daily_loss,
        max_drawdown_pct: risk.max_drawdown,
        max_spread_bps: 10.0,
        max_atr_pct: 0.05,
        cooldown_candles: 2,
        fee_bps,
        slippage_bps: SLIPPAGE_BPS,
        stop_gap_bps: 10.0,
        thin_book_bps: 50.0,
        max_clock_skew_ms: 1_000,
        risk_per_trade: risk.risk_per_trade,
        leverage: f64::from(risk.leverage),
        min_order_value_usd,
        // The user limits the risk. The whole capital may serve as margin.
        max_margin_utilization: 1.0,
        // Zero means no limit across the bots of one account.
        max_account_notional_usd: 0.0,
        paper_capital_usd: settings.capital_usd.as_f64(),
    };
    PerpetualRisk::new(limits.clone(), max_data_age_ms).map_err(|_| {
        "risk limits are out of range: fractions must be above 0 and at most 1, \
         riskPerTrade at most maxDailyLoss, leverage at least 1"
            .to_string()
    })?;
    Ok(limits)
}

/// Build the `start` event of `roboperp-bot --mode paper --provider lighter`.
/// The venue supplies fee, precision and minimum order.
pub fn start_event(bot_id: &str, settings: &Settings, venue: &Perpetual) -> Result<Value, String> {
    let strategy = &settings.strategy;
    let market = &venue.pair.symbol.market;
    let intervals = check(settings, market)?;
    let fee_bps = venue.fees.taker.as_f64() * 10_000.0;
    let min_order = venue.info.min_order_value_usd.as_f64();
    let limits = limits(settings, market, fee_bps, min_order, MAX_DATA_AGE_MS)?;
    let mut execution = json!({
        "stop_atr_multiple": strategy.stop_atr_multiple,
        "entry_history_bars": HISTORY_BARS,
        "trend_history_bars": HISTORY_BARS,
    });
    if let (Some(target), Some(fields)) = (strategy.take_profit_r, execution.as_object_mut()) {
        fields.insert("target_r_multiple".into(), json!(target));
    }
    Ok(json!({
        "event": "start",
        "bot_name": bot_id,
        "account": bot_id,
        "network": venue.pair.symbol.network,
        "market": market,
        "seed_capital": settings.capital_usd,
        "max_data_age_ms": MAX_DATA_AGE_MS,
        "entry_interval_ms": intervals.entry,
        "paper": {
            "size_decimals": venue.info.size_decimals,
            "leverage": limits.leverage,
            "fee_bps": fee_bps,
            "slippage_bps": SLIPPAGE_BPS,
            "exit_slippage_bps": SLIPPAGE_BPS,
            "partial_exit_ratio": 1.0,
            "tick_size": venue.info.tick_size.as_f64(),
            "min_order_value_usd": min_order,
        },
        "risk": limits,
        "schedule": {"watchdog_interval_ms": 30_000, "funding_lead_ms": 60_000},
        "strategy": {
            "trend_interval_ms": intervals.trend,
            "fast_period": strategy.fast_period,
            "slow_period": strategy.slow_period,
            "signal_period": strategy.signal_period,
            "atr_period": strategy.atr_period,
            "execution": execution,
        },
    }))
}

/// Build the configuration of `roboperp-bot --mode exchange` on testnet.
/// `taker_fee` is the account's own, as a fraction.
pub fn exchange_config(
    bot_id: &str,
    settings: &Settings,
    taker_fee: Decimal,
) -> Result<Value, String> {
    let strategy = &settings.strategy;
    check(settings, &settings.market)?;
    for timeframe in [&strategy.entry_timeframe, &strategy.trend_timeframe] {
        if timeframe.ends_with('w') {
            return Err("an exchange bot uses candles of at most one day".into());
        }
    }
    // The bot refuses to size a trade with a lower fee than the account pays.
    // A discount may end while it runs, so it never counts on one.
    let fee_bps = (taker_fee.as_f64() * 10_000.0).max(BASE_TAKER_FEE_BPS);
    let limits = limits(
        settings,
        &settings.market,
        fee_bps,
        MIN_ORDER_USD,
        EXCHANGE_MAX_DATA_AGE_MS,
    )?;
    Ok(json!({
        "bot_name": bot_id,
        "network": "testnet",
        "market": settings.market,
        "execution": {"mode": "exchange"},
        "capital": settings.capital_usd,
        "risk": limits,
        // Zero means no limit. The limits of each bot are those of its user.
        "portfolio_limits": {
            "max_notional_usd": 0.0,
            "max_margin_utilization": 1.0,
            "max_open_positions": 0,
            "max_daily_loss_pct": 0.0,
        },
        "strategy": {
            "entry_timeframe": strategy.entry_timeframe,
            "trend_timeframe": strategy.trend_timeframe,
            "fast_period": strategy.fast_period,
            "slow_period": strategy.slow_period,
            "signal_period": strategy.signal_period,
            "atr_period": strategy.atr_period,
            "stop_atr_multiple": strategy.stop_atr_multiple,
            "take_profit_r": strategy.take_profit_r,
        },
    }))
}
