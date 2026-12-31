//! Bot settings sent by the panel, and the start event derived from them.
use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, Utc};
use domain::Decimal;
use lighter::Perpetual;
use risk_engine::{PerpetualRisk, RiskConfig};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use strategies::{regime_router, EmaAtrParameters, EmaAtrPullback};

const MAX_DATA_AGE_MS: i64 = 5_000;
const HISTORY_BARS: usize = 500;
/// Fixed in `roboperp-bot --mode exchange`.
const EXCHANGE_MAX_DATA_AGE_MS: i64 = 30_000;
/// Hyperliquid's taker fee without discounts, and its smallest order.
const BASE_TAKER_FEE_BPS: f64 = 4.5;
const MIN_ORDER_USD: f64 = 10.0;
/// Origin of the candles, as the bot names it.
pub(crate) const SOURCE: &str = "lighter";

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

/// The strategy block that the bot and the backtest both accept, with the
/// entry timeframe in milliseconds.
fn strategy_block(strategy: &Strategy, market: &str) -> Result<(i64, Value), String> {
    let entry_ms = interval_ms(&strategy.entry_timeframe)?;
    let trend_ms = interval_ms(&strategy.trend_timeframe)?;
    let history = EmaAtrPullback::with_timeframes(
        EmaAtrParameters {
            fast_period: strategy.fast_period,
            slow_period: strategy.slow_period,
            signal_period: strategy.signal_period,
            atr_period: strategy.atr_period,
        },
        market,
        trend_ms,
        entry_ms,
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
    let mut execution = json!({
        "stop_atr_multiple": strategy.stop_atr_multiple,
        "entry_history_bars": HISTORY_BARS,
        "trend_history_bars": HISTORY_BARS,
    });
    if let (Some(target), Some(fields)) = (strategy.take_profit_r, execution.as_object_mut()) {
        fields.insert("target_r_multiple".into(), json!(target));
    }
    let block = json!({
        "trend_interval_ms": trend_ms,
        "fast_period": strategy.fast_period,
        "slow_period": strategy.slow_period,
        "signal_period": strategy.signal_period,
        "atr_period": strategy.atr_period,
        "execution": execution,
    });
    Ok((entry_ms, block))
}

/// What the venue supplies to the limits.
struct Terms<'a> {
    market: &'a str,
    fee_bps: f64,
    min_order_value_usd: f64,
    max_data_age_ms: i64,
}

impl<'a> From<&'a Perpetual> for Terms<'a> {
    fn from(venue: &'a Perpetual) -> Self {
        Self {
            market: &venue.pair.symbol.market,
            fee_bps: venue.fees.taker.as_f64() * 10_000.0,
            min_order_value_usd: venue.info.min_order_value_usd.as_f64(),
            max_data_age_ms: MAX_DATA_AGE_MS,
        }
    }
}

/// Limits of the user plus the margins fixed by the controller.
fn limits<'a>(
    capital_usd: Decimal,
    risk: &Risk,
    venue: impl Into<Terms<'a>>,
) -> Result<RiskConfig, String> {
    let venue = venue.into();
    if capital_usd <= Decimal::ZERO {
        return Err("capitalUsd must be greater than zero".into());
    }
    if risk.max_daily_trades == 0 || !positive(risk.max_drawdown) {
        return Err("maxDailyTrades and maxDrawdown must be greater than zero".into());
    }
    let limits = RiskConfig {
        market: venue.market.to_owned(),
        max_daily_trades: usize::try_from(risk.max_daily_trades).map_err(|e| e.to_string())?,
        max_daily_loss: risk.max_daily_loss,
        max_drawdown_pct: risk.max_drawdown,
        max_spread_bps: 10.0,
        max_atr_pct: 0.05,
        cooldown_candles: 2,
        fee_bps: venue.fee_bps,
        slippage_bps: 2.0,
        stop_gap_bps: 10.0,
        thin_book_bps: 50.0,
        max_clock_skew_ms: 1_000,
        risk_per_trade: risk.risk_per_trade,
        leverage: f64::from(risk.leverage),
        min_order_value_usd: venue.min_order_value_usd,
        // The user limits the risk. The whole capital may serve as margin.
        max_margin_utilization: 1.0,
        // Zero means no limit across the bots of one account.
        max_account_notional_usd: 0.0,
        paper_capital_usd: capital_usd.as_f64(),
    };
    PerpetualRisk::new(limits.clone(), venue.max_data_age_ms).map_err(|_| {
        "risk limits are out of range: fractions must be above 0 and at most 1, \
         riskPerTrade at most maxDailyLoss, leverage at least 1"
            .to_string()
    })?;
    Ok(limits)
}

/// Build the `start` event of `roboperp-bot --mode paper --provider lighter`.
pub fn start_event(bot_id: &str, settings: &Settings, venue: &Perpetual) -> Result<Value, String> {
    let limits = limits(settings.capital_usd, &settings.risk, venue)?;
    let (entry_ms, strategy) = strategy_block(&settings.strategy, &venue.pair.symbol.market)?;
    Ok(json!({
        "event": "start",
        "bot_name": bot_id,
        "account": bot_id,
        "network": venue.pair.symbol.network,
        "market": venue.pair.symbol.market,
        "seed_capital": settings.capital_usd,
        "max_data_age_ms": MAX_DATA_AGE_MS,
        "entry_interval_ms": entry_ms,
        "paper": {
            "size_decimals": venue.info.size_decimals,
            "leverage": limits.leverage,
            "fee_bps": limits.fee_bps,
            "slippage_bps": limits.slippage_bps,
            "exit_slippage_bps": limits.slippage_bps,
            "partial_exit_ratio": 1.0,
            "tick_size": venue.info.tick_size.as_f64(),
            "min_order_value_usd": limits.min_order_value_usd,
        },
        "risk": limits,
        "schedule": schedule(),
        "strategy": strategy,
    }))
}

fn schedule() -> Value {
    json!({"watchdog_interval_ms": 30_000, "funding_lead_ms": 60_000})
}

/// A strategy that a backtest can run. Only the first one can become a bot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TestedStrategy {
    EmaAtr(Strategy),
    Router(Router),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RouterKind {
    RegimeRouter,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Router {
    pub kind: RouterKind,
    /// Multiplies the stop distance that the active regime prescribes.
    pub stop_scale: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BacktestSettings {
    pub name: String,
    pub market: String,
    pub capital_usd: Decimal,
    pub strategy: TestedStrategy,
    pub risk: Risk,
    /// First and last UTC day on which the strategy may trade.
    pub from: NaiveDate,
    pub to: NaiveDate,
}

/// Longest tested period. Warmup comes on top of it.
const MAX_DAYS: i64 = 366;
/// Books are simulated from 5m candles, so an older book is a missing one.
const MAX_BOOK_AGE_MS: i64 = 600_000;
/// Assumed full spread. Fee and slippage are added to it.
pub(crate) const SPREAD_BPS: u32 = 2;

fn midnight(day: NaiveDate) -> i64 {
    day.and_time(NaiveTime::MIN).and_utc().timestamp_millis()
}

/// Build the `--mode backtest` job, without the dataset identity. The rules of
/// the venue are those of today: it publishes no history of them.
pub fn backtest_job(
    settings: &BacktestSettings,
    venue: &Perpetual,
    now: DateTime<Utc>,
) -> Result<Value, String> {
    let BacktestSettings { from, to, .. } = settings;
    // The venue may still correct the last candles right after midnight.
    let last = (now - TimeDelta::minutes(5)).date_naive().pred_opt();
    if from > to || last.is_none_or(|last| *to > last) {
        return Err("the period must end by yesterday, in UTC, and not before it starts".into());
    }
    if (*to - *from).num_days() >= MAX_DAYS {
        return Err(format!("the period is longer than {MAX_DAYS} days"));
    }
    let risk = limits(settings.capital_usd, &settings.risk, venue)?;
    let (id, entry_ms, warmup_ms, strategy) = match &settings.strategy {
        TestedStrategy::EmaAtr(strategy) => {
            let (entry_ms, block) = strategy_block(strategy, &venue.pair.symbol.market)?;
            let longest = interval_ms(&strategy.trend_timeframe)?.max(entry_ms);
            let warmup = longest * HISTORY_BARS as i64;
            (strategies::STRATEGY_ID, entry_ms, warmup, block)
        }
        TestedStrategy::Router(router) => {
            if !positive(router.stop_scale) {
                return Err("stopScale must be greater than zero".into());
            }
            let warmup = regime_router::INTERVAL * regime_router::BARS as i64;
            let block = json!({"stop_scale": router.stop_scale});
            (regime_router::ID, regime_router::INTERVAL, warmup, block)
        }
    };
    let open = midnight(*from);
    let end = midnight(to.succ_opt().ok_or("the period ends too late")?);
    // Whole days, because history is stored by UTC day.
    let start = DateTime::from_timestamp_millis(open - warmup_ms)
        .map(|time| midnight(time.date_naive()))
        .filter(|start| *start > 0)
        .ok_or("the period starts too early")?;
    // The simulated book always holds the whole order.
    let depth = "1000000000";
    Ok(json!({
        "profile": "lighter",
        "strategy_id": id,
        "requires": ["exec.protected_ioc", "exec.static_protection"],
        "network": venue.pair.symbol.network,
        "source": SOURCE,
        "range": {"start": start, "end": end},
        "activation_open_ms": open,
        "entry_interval_ms": entry_ms,
        "strategy": strategy,
        "quotes": {"spread_bps": SPREAD_BPS.to_string(), "bid_size": depth, "ask_size": depth},
        "exit_slippage_bps": risk.slippage_bps,
        "risk": risk,
        "schedule": schedule(),
        "max_data_age_ms": MAX_BOOK_AGE_MS,
        "size_decimals": venue.info.size_decimals,
        "tick_size": venue.info.tick_size.as_f64(),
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
    strategy_block(strategy, &settings.market)?;
    for timeframe in [&strategy.entry_timeframe, &strategy.trend_timeframe] {
        if timeframe.ends_with('w') {
            return Err("an exchange bot uses candles of at most one day".into());
        }
    }
    // The bot refuses to size a trade with a lower fee than the account pays.
    // A discount may end while it runs, so it never counts on one.
    let fee_bps = (taker_fee.as_f64() * 10_000.0).max(BASE_TAKER_FEE_BPS);
    let terms = Terms {
        market: &settings.market,
        fee_bps,
        min_order_value_usd: MIN_ORDER_USD,
        max_data_age_ms: EXCHANGE_MAX_DATA_AGE_MS,
    };
    let limits = limits(settings.capital_usd, &settings.risk, terms)?;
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
