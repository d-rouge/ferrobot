//! Bot settings sent by the panel, and the start event derived from them.
use domain::Decimal;
use lighter::Perpetual;
use risk_engine::{PerpetualRisk, RiskConfig};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use strategies::{EmaAtrParameters, EmaAtrPullback};

const MAX_DATA_AGE_MS: i64 = 5_000;
const HISTORY_BARS: usize = 500;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Settings {
    pub name: String,
    pub mode: BotMode,
    pub market: String,
    pub capital_usd: Decimal,
    pub strategy: Strategy,
    pub risk: Risk,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BotMode {
    Paper,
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

/// Build the `start` event of `roboperp-bot --mode paper --provider lighter`.
/// The venue supplies fee, precision and minimum order. The
/// margins below are fixed by the controller.
pub fn start_event(bot_id: &str, settings: &Settings, venue: &Perpetual) -> Result<Value, String> {
    let Settings {
        strategy,
        risk,
        capital_usd,
        ..
    } = settings;
    if *capital_usd <= Decimal::ZERO {
        return Err("capitalUsd must be greater than zero".into());
    }
    let entry_ms = interval_ms(&strategy.entry_timeframe)?;
    let trend_ms = interval_ms(&strategy.trend_timeframe)?;
    let history = EmaAtrPullback::with_timeframes(
        EmaAtrParameters {
            fast_period: strategy.fast_period,
            slow_period: strategy.slow_period,
            signal_period: strategy.signal_period,
            atr_period: strategy.atr_period,
        },
        &venue.pair.symbol.market,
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
    if risk.max_daily_trades == 0 || !positive(risk.max_drawdown) {
        return Err("maxDailyTrades and maxDrawdown must be greater than zero".into());
    }
    let leverage = f64::from(risk.leverage);
    let fee_bps = venue.fees.taker.as_f64() * 10_000.0;
    let slippage_bps = 2.0;
    let min_order = venue.info.min_order_value_usd.as_f64();
    let capital = capital_usd.as_f64();
    let limits = RiskConfig {
        market: venue.pair.symbol.market.clone(),
        max_daily_trades: usize::try_from(risk.max_daily_trades).map_err(|e| e.to_string())?,
        max_daily_loss: risk.max_daily_loss,
        max_drawdown_pct: risk.max_drawdown,
        max_spread_bps: 10.0,
        max_atr_pct: 0.05,
        cooldown_candles: 2,
        fee_bps,
        slippage_bps,
        stop_gap_bps: 10.0,
        thin_book_bps: 50.0,
        max_clock_skew_ms: 1_000,
        risk_per_trade: risk.risk_per_trade,
        leverage,
        min_order_value_usd: min_order,
        // The user limits the risk. The whole capital may serve as margin.
        max_margin_utilization: 1.0,
        // The account-wide cap applies to real accounts only.
        max_account_notional_usd: 0.0,
        paper_capital_usd: capital,
    };
    PerpetualRisk::new(limits.clone(), MAX_DATA_AGE_MS).map_err(|_| {
        "risk limits are out of range: fractions must be above 0 and at most 1, \
         riskPerTrade at most maxDailyLoss, leverage at least 1"
            .to_string()
    })?;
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
        "market": venue.pair.symbol.market,
        "seed_capital": capital_usd,
        "max_data_age_ms": MAX_DATA_AGE_MS,
        "entry_interval_ms": entry_ms,
        "risk": limits,
        "paper": {
            "size_decimals": venue.info.size_decimals,
            "leverage": leverage,
            "fee_bps": fee_bps,
            "slippage_bps": slippage_bps,
            "exit_slippage_bps": slippage_bps,
            "partial_exit_ratio": 1.0,
            "tick_size": venue.info.tick_size.as_f64(),
            "min_order_value_usd": min_order,
        },
        "schedule": {"watchdog_interval_ms": 30_000, "funding_lead_ms": 60_000},
        "strategy": {
            "trend_interval_ms": trend_ms,
            "fast_period": strategy.fast_period,
            "slow_period": strategy.slow_period,
            "signal_period": strategy.signal_period,
            "atr_period": strategy.atr_period,
            "execution": execution,
        },
    }))
}
