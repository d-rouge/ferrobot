//! Read-only daily audit bundles for explicit and scheduled windows.

mod bundle;
mod history;

pub use bundle::{
    build_bundle, render_summary, AuditAllocation, AuditCandle, AuditConfig, AuditEvent,
    AuditFunding, AuditInput, AuditIntent, SourceRecord,
};

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use chrono::{DateTime, NaiveDate};
use domain::Decimal;
use journal::{ExitPriceSource, JournalEvent};
use safety::RuntimeState;
use serde_json::{json, Value};
use telemetry::{AuditDocuments, PgStore};

use crate::risk_runtime::PersistedRiskState;

const USAGE: &str = "usage: roboperp-bot audit daily --bot <bot> | roboperp-bot audit day --bot <bot> --day <YYYY-MM-DD> [--network <mainnet|testnet>] [--mode <paper|exchange>] [--out <dir>] [--protection-window-ms <ms>] [--max-reconnects <count>] [--max-http-fallbacks <count>] [--from <ms|date> --to <ms|date>]";

fn fail(message: impl Into<String>) -> String {
    message.into()
}

fn flag(args: &[String], name: &str) -> Option<String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == name {
            return iter.next().cloned();
        }
    }
    None
}

fn utc_day_start(date: NaiveDate) -> Result<i64, String> {
    date.and_hms_opt(0, 0, 0)
        .map(|datetime| datetime.and_utc().timestamp_millis())
        .ok_or_else(|| fail("invalid UTC date"))
}

fn parse_day(value: &str) -> Result<(i64, i64), String> {
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| fail(format!("invalid --day date `{value}`; expected YYYY-MM-DD")))?;
    let from = utc_day_start(date)?;
    let next = date
        .succ_opt()
        .ok_or_else(|| fail("--day date is out of range"))?;
    let to = utc_day_start(next)?;
    Ok((from, to))
}

fn parse_boundary(value: &str) -> Result<i64, String> {
    if let Ok(number) = value.parse::<i64>() {
        return Ok(number);
    }
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d").map_err(|_| {
        fail(format!(
            "invalid boundary `{value}`; expected milliseconds or YYYY-MM-DD"
        ))
    })?;
    utc_day_start(date)
}

fn date_label(timestamp_ms: i64) -> Result<String, String> {
    DateTime::from_timestamp_millis(timestamp_ms)
        .map(|datetime| datetime.date_naive().format("%Y-%m-%d").to_string())
        .ok_or_else(|| fail("invalid UTC date for output path"))
}

fn safe_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        && value != "."
        && value != ".."
}

fn value_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn value_i64(value: &Value, key: &str) -> Result<Option<i64>, String> {
    let Some(raw) = value.get(key) else {
        return Ok(None);
    };
    if raw.is_null() {
        return Ok(None);
    }
    if let Some(number) = raw.as_i64() {
        return Ok(Some(number));
    }
    if let Some(number) = raw.as_u64() {
        return i64::try_from(number)
            .map(Some)
            .map_err(|_| fail("integer overflow"));
    }
    if let Some(number) = raw.as_f64() {
        if number.is_finite() && number.fract() == 0.0 {
            return Ok(Some(number as i64));
        }
    }
    if let Some(text) = raw.as_str() {
        return text
            .parse::<i64>()
            .map(Some)
            .map_err(|_| fail("invalid integer field"));
    }
    Err(fail(format!("invalid integer field `{key}`")))
}

fn value_u32(value: &Value, key: &str) -> Result<Option<u32>, String> {
    value_i64(value, key)?
        .map(|number| {
            u32::try_from(number).map_err(|_| fail(format!("invalid unsigned integer `{key}`")))
        })
        .transpose()
}

fn value_bool(value: &Value, key: &str) -> Option<bool> {
    value.get(key).and_then(Value::as_bool)
}

fn dec_from_value(value: &Value) -> Result<Decimal, String> {
    match value {
        Value::String(text) => Decimal::from_str(text)
            .or_else(|_| Decimal::from_scientific(text))
            .map_err(|_| fail(format!("invalid decimal `{text}`"))),
        Value::Number(number) => {
            let text = number.to_string();
            Decimal::from_str(&text)
                .or_else(|_| Decimal::from_scientific(&text))
                .map_err(|_| fail(format!("invalid decimal `{text}`")))
        }
        _ => Err(fail("expected a decimal number or string")),
    }
}

fn value_dec(value: &Value, key: &str) -> Result<Decimal, String> {
    let raw = value
        .get(key)
        .ok_or_else(|| fail(format!("missing decimal field `{key}`")))?;
    dec_from_value(raw)
}

fn optional_dec(value: &Value, key: &str) -> Result<Option<Decimal>, String> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(raw) => dec_from_value(raw).map(Some),
    }
}

fn path<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for key in keys {
        current = current.get(*key)?;
    }
    Some(current)
}

fn path_dec(value: &Value, paths: &[&[&str]]) -> Result<Option<Decimal>, String> {
    for keys in paths {
        if let Some(raw) = path(value, keys) {
            if raw.is_null() {
                continue;
            }
            return dec_from_value(raw).map(Some);
        }
    }
    Ok(None)
}

fn path_str<'a>(value: &'a Value, paths: &[&[&str]]) -> Option<&'a str> {
    for keys in paths {
        if let Some(raw) = path(value, keys).and_then(Value::as_str) {
            return Some(raw);
        }
    }
    None
}

fn normalize_mode(value: &str) -> Result<String, String> {
    let mode = value.trim().to_ascii_lowercase();
    if mode == "paper" || mode == "exchange" {
        Ok(mode)
    } else {
        Err(fail(format!("unsupported execution mode `{value}`")))
    }
}

fn normalize_network(value: &str) -> Result<String, String> {
    let network = value.trim().to_ascii_lowercase();
    if network == "mainnet" || network == "testnet" {
        Ok(network)
    } else {
        Err(fail(format!("unsupported network `{value}`")))
    }
}

fn parse_scope_id<'a>(
    scope_id: &'a str,
    bot: &str,
) -> Option<(&'a str, &'a str, &'a str, &'a str)> {
    let rest = scope_id.strip_prefix(&format!("{bot}:"))?;
    let mut parts = rest.split(':');
    let network = parts.next()?;
    let market = parts.next()?;
    let mode = parts.next()?;
    let account = parts.next()?;
    if network.is_empty() || market.is_empty() || mode.is_empty() || account.is_empty() {
        return None;
    }
    Some((network, market, mode, account))
}

fn candle_from_snapshot(snapshot: &domain::trace::CandleSnapshot) -> Result<AuditCandle, String> {
    Ok(AuditCandle {
        market: snapshot.market.0.clone(),
        timeframe: snapshot.timeframe.0.clone(),
        open_time: i64::try_from(snapshot.open_time.0)
            .map_err(|_| fail("candle open time overflow"))?,
        close_time: i64::try_from(snapshot.close_time.0)
            .map_err(|_| fail("candle close time overflow"))?,
        open: snapshot.open,
        high: snapshot.high,
        low: snapshot.low,
        close: snapshot.close,
        volume: snapshot.volume,
        observed_at: i64::try_from(snapshot.observed_at.0)
            .map_err(|_| fail("candle observation time overflow"))?,
    })
}

fn audit_event_from_rust(event: &JournalEvent) -> Result<AuditEvent, String> {
    let kind = match event.event_type {
        journal::EventType::Open => "OPEN",
        journal::EventType::Close => "CLOSE",
        journal::EventType::Reduce => "REDUCE",
    };
    let direction = match event.direction {
        domain::trace::Direction::Long => "LONG",
        domain::trace::Direction::Short => "SHORT",
    };
    let exit_price_source = event.exit_price_source.map(|source| match source {
        ExitPriceSource::VenueFill => "venue_fill".to_string(),
        ExitPriceSource::TradeOhlc => "trade_ohlc".to_string(),
        ExitPriceSource::Unknown => "unknown".to_string(),
    });
    let trigger_candle = event
        .trigger_candle
        .as_ref()
        .map(candle_from_snapshot)
        .transpose()?;
    let mode = match event.mode {
        domain::trace::Mode::Paper => "paper",
        domain::trace::Mode::Exchange => "exchange",
    };
    Ok(AuditEvent {
        bot_name: event.bot_name.clone(),
        network: event.network.clone(),
        mode: mode.to_string(),
        event_id: event.event_id.clone(),
        trade_id: event.trade_id.clone(),
        kind: kind.to_string(),
        market: event.market.clone(),
        direction: direction.to_string(),
        timestamp: i64::try_from(event.timestamp.0)
            .map_err(|_| fail("event timestamp overflow"))?,
        quote_timestamp: i64::try_from(event.quote_timestamp.0)
            .map_err(|_| fail("quote timestamp overflow"))?,
        signal_candle_time: i64::try_from(event.signal_candle_time.0)
            .map_err(|_| fail("signal candle time overflow"))?,
        bid: event.bid,
        ask: event.ask,
        price: event.price,
        quantity: event.quantity,
        spread: event.spread,
        slippage: event.slippage,
        fee: event.fee,
        balance: event.balance,
        stop: event.stop,
        target: event.target,
        reason: event.reason.as_str().to_string(),
        realized_pnl: event.realized_pnl,
        funding: event.funding,
        exit_price_source,
        trigger_candle,
        exit_evidence: event.exit_evidence.clone(),
        funding_unavailable: event
            .exit_evidence
            .as_ref()
            .is_some_and(|evidence| evidence.funding_complete_through < event.timestamp),
        candle_unavailable: event.exit_price_source == Some(ExitPriceSource::TradeOhlc)
            && event
                .exit_evidence
                .as_ref()
                .is_some_and(|evidence| !evidence.candle_available),
    })
}

fn candle_from_node(
    value: &Value,
    market: &str,
    default_timeframe: &str,
) -> Result<AuditCandle, String> {
    let open_time =
        value_i64(value, "openTime")?.ok_or_else(|| fail("exit candle is missing openTime"))?;
    let close_time =
        value_i64(value, "closeTime")?.ok_or_else(|| fail("exit candle is missing closeTime"))?;
    let volume = optional_dec(value, "volume")?.unwrap_or(Decimal::ZERO);
    Ok(AuditCandle {
        market: market.to_string(),
        timeframe: value_str(value, "timeframe")
            .unwrap_or(default_timeframe)
            .to_string(),
        open_time,
        close_time,
        open: value_dec(value, "open")?,
        high: value_dec(value, "high")?,
        low: value_dec(value, "low")?,
        close: value_dec(value, "close")?,
        volume,
        observed_at: close_time,
    })
}

fn audit_event_from_node(
    value: &Value,
    default_network: &str,
    default_mode: &str,
) -> Result<AuditEvent, String> {
    let kind = value_str(value, "type")
        .ok_or_else(|| fail("legacy journal event is missing type"))?
        .to_ascii_uppercase();
    let direction = value_str(value, "direction")
        .ok_or_else(|| fail("legacy journal event is missing direction"))?
        .to_ascii_uppercase();
    let exit_price_source = value
        .get("exitPriceSource")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            value
                .get("exit_price_source")
                .and_then(Value::as_str)
                .map(str::to_string)
        });
    let market = value_str(value, "market")
        .ok_or_else(|| fail("legacy journal event is missing market"))?
        .to_string();
    let trigger_candle = value
        .get("exitCandle")
        .filter(|candle| !candle.is_null())
        .or_else(|| value.get("exit_candle").filter(|candle| !candle.is_null()))
        .or_else(|| {
            value
                .get("trigger_candle")
                .filter(|candle| !candle.is_null())
        })
        .map(|candle| candle_from_node(candle, &market, "5m"))
        .transpose()?;
    let timestamp = value_i64(value, "timestamp")?
        .ok_or_else(|| fail("legacy journal event is missing timestamp"))?;
    let quote_timestamp = value_i64(value, "quoteTimestamp")?
        .or_else(|| value_i64(value, "quote_timestamp").ok().flatten())
        .unwrap_or(timestamp);
    let signal_candle_time = value_i64(value, "signalCandleTime")?
        .or_else(|| value_i64(value, "signal_candle_time").ok().flatten())
        .unwrap_or(timestamp);
    let stop = value_dec(value, "stop").unwrap_or(Decimal::ZERO);
    let target = optional_dec(value, "target")?.filter(|value| *value > Decimal::ZERO);
    let spread = optional_dec(value, "spread")?.unwrap_or(Decimal::ZERO);
    let slippage = optional_dec(value, "slippage")?.unwrap_or(Decimal::ZERO);
    let balance = value_dec(value, "balance").unwrap_or(Decimal::ZERO);
    Ok(AuditEvent {
        bot_name: value_str(value, "botName")
            .or_else(|| value_str(value, "bot_name"))
            .unwrap_or("")
            .to_string(),
        network: value_str(value, "network")
            .unwrap_or(default_network)
            .to_string(),
        mode: value_str(value, "mode").unwrap_or(default_mode).to_string(),
        event_id: value_str(value, "eventId")
            .or_else(|| value_str(value, "event_id"))
            .ok_or_else(|| fail("legacy journal event is missing eventId"))?
            .to_string(),
        trade_id: value_str(value, "tradeId")
            .or_else(|| value_str(value, "trade_id"))
            .ok_or_else(|| fail("legacy journal event is missing tradeId"))?
            .to_string(),
        kind,
        market,
        direction,
        timestamp,
        quote_timestamp,
        signal_candle_time,
        bid: value_dec(value, "bid").unwrap_or(Decimal::ZERO),
        ask: value_dec(value, "ask").unwrap_or(Decimal::ZERO),
        price: value_dec(value, "price")?,
        quantity: value_dec(value, "quantity")?,
        spread,
        slippage,
        fee: value_dec(value, "fee")?,
        balance,
        stop,
        target,
        reason: value_str(value, "reason").unwrap_or("").to_string(),
        realized_pnl: optional_dec(value, "realizedPnl")?
            .or_else(|| optional_dec(value, "realized_pnl").ok().flatten()),
        funding: optional_dec(value, "funding")?,
        exit_price_source,
        trigger_candle,
        exit_evidence: None,
        funding_unavailable: value_bool(value, "fundingUnavailable")
            .or_else(|| value_bool(value, "funding_unavailable"))
            .unwrap_or(false),
        candle_unavailable: value_bool(value, "candleUnavailable")
            .or_else(|| value_bool(value, "candle_unavailable"))
            .unwrap_or(false),
    })
}

fn state_name(state: &safety::IntentState) -> String {
    let text = serde_json::to_value(state)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{state:?}"));
    text.to_ascii_uppercase()
}

fn intents_from_safety(state: &RuntimeState, network: &str, mode: &str) -> Vec<AuditIntent> {
    state
        .intents
        .values()
        .map(|intent| AuditIntent {
            intent_id: intent.intent_id.clone(),
            signal_id: intent.signal_id.clone(),
            trade_id: intent.trade_id.clone(),
            network: if intent.network.is_empty() {
                network.to_string()
            } else {
                intent.network.clone()
            },
            mode: mode.to_string(),
            direction: match intent.direction {
                domain::trace::Direction::Long => "LONG".to_string(),
                domain::trace::Direction::Short => "SHORT".to_string(),
            },
            quantity: intent.quantity,
            price: intent.price,
            stop: intent.stop,
            target: intent.target,
            approved_trade_budget: Some(intent.approved_trade_budget),
            state: state_name(&intent.state),
            filled_quantity: intent.filled_quantity,
            filled_price: intent.filled_price,
            filled_fee: intent.filled_fee,
            created_at_ms: intent.created_at_ms,
            updated_at_ms: intent.updated_at_ms,
        })
        .collect()
}

fn intents_from_node(
    value: &Value,
    default_network: &str,
    default_mode: &str,
) -> Result<AuditIntent, String> {
    let intent_id = value_str(value, "_id")
        .or_else(|| value_str(value, "intentId"))
        .or_else(|| value_str(value, "intent_id"))
        .ok_or_else(|| fail("legacy intent is missing _id"))?
        .to_string();
    let signal_id = value_str(value, "signalId")
        .or_else(|| value_str(value, "signal_id"))
        .unwrap_or(&intent_id)
        .to_string();
    let trade_id = value_str(value, "tradeId")
        .or_else(|| value_str(value, "trade_id"))
        .unwrap_or("")
        .to_string();
    let direction = value_str(value, "direction")
        .unwrap_or("")
        .to_ascii_uppercase();
    let created_at_ms = value_i64(value, "createdAtMs")?
        .or_else(|| value_i64(value, "created_at_ms").ok().flatten())
        .or_else(|| value_i64(value, "openedAt").ok().flatten())
        .unwrap_or(0);
    let updated_at_ms = value_i64(value, "updatedAtMs")?
        .or_else(|| value_i64(value, "updated_at_ms").ok().flatten())
        .or_else(|| value_i64(value, "updatedAt").ok().flatten())
        .unwrap_or(created_at_ms);
    Ok(AuditIntent {
        intent_id,
        signal_id,
        trade_id,
        network: value_str(value, "network")
            .unwrap_or(default_network)
            .to_string(),
        mode: value_str(value, "mode").unwrap_or(default_mode).to_string(),
        direction,
        quantity: value_dec(value, "quantity")?,
        price: value_dec(value, "price")?,
        stop: value_dec(value, "stop")?,
        target: optional_dec(value, "target")?,
        approved_trade_budget: optional_dec(value, "approvedTradeBudget")?
            .or_else(|| optional_dec(value, "approved_trade_budget").ok().flatten()),
        state: value_str(value, "state")
            .unwrap_or("UNKNOWN")
            .to_ascii_uppercase(),
        filled_quantity: optional_dec(value, "filledQuantity")?
            .or_else(|| optional_dec(value, "filled_quantity").ok().flatten()),
        filled_price: optional_dec(value, "filledPrice")?
            .or_else(|| optional_dec(value, "filled_price").ok().flatten()),
        filled_fee: optional_dec(value, "filledFee")?
            .or_else(|| optional_dec(value, "filled_fee").ok().flatten()),
        created_at_ms,
        updated_at_ms,
    })
}

fn audit_candle_from_cache(value: &Value) -> Result<AuditCandle, String> {
    let open_time = value_i64(value, "openTime")?
        .or_else(|| value_i64(value, "open_time").ok().flatten())
        .ok_or_else(|| fail("cached candle is missing openTime"))?;
    let close_time = value_i64(value, "closeTime")?
        .or_else(|| value_i64(value, "close_time").ok().flatten())
        .ok_or_else(|| fail("cached candle is missing closeTime"))?;
    let instrument = value_str(value, "instrumentId")
        .or_else(|| value_str(value, "instrument_id"))
        .unwrap_or("");
    let market = instrument
        .rsplit(':')
        .next()
        .filter(|value| !value.is_empty())
        .unwrap_or(instrument)
        .to_string();
    let timeframe = value_str(value, "timeframe").unwrap_or("5m").to_string();
    let observed_at = value_i64(value, "sourceObservedAt")?
        .or_else(|| value_i64(value, "source_observed_at").ok().flatten())
        .unwrap_or(close_time);
    let volume = optional_dec(value, "volume")?.unwrap_or(Decimal::ZERO);
    Ok(AuditCandle {
        market,
        timeframe,
        open_time,
        close_time,
        open: value_dec(value, "open")?,
        high: value_dec(value, "high")?,
        low: value_dec(value, "low")?,
        close: value_dec(value, "close")?,
        volume,
        observed_at,
    })
}

fn allocation_from_node(value: &Value) -> Result<AuditAllocation, String> {
    let effective_from = value_i64(value, "effectiveFrom")?
        .or_else(|| value_i64(value, "effective_from").ok().flatten())
        .ok_or_else(|| fail("capital allocation is missing effectiveFrom"))?;
    let starting = value_dec(value, "startingBalanceUsd")
        .or_else(|_| value_dec(value, "starting_balance_usd"))?;
    Ok(AuditAllocation {
        effective_from,
        starting_balance_usd: starting,
    })
}

fn parse_bot_config(
    bot_doc: Option<&Value>,
) -> (
    AuditConfig,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
) {
    let config = AuditConfig {
        fee_bps: bot_doc.and_then(|bot| {
            path_dec(
                bot,
                &[
                    &["settings", "risk", "fee_bps"],
                    &["settings", "risk", "feeBps"],
                    &["settings", "execution", "feeBps"],
                    &["settings", "execution", "fee_bps"],
                    &["settings", "paper", "feeBps"],
                    &["settings", "paper", "fee_bps"],
                ],
            )
            .ok()
            .flatten()
        }),
        slippage_bps: bot_doc.and_then(|bot| {
            path_dec(
                bot,
                &[
                    &["settings", "risk", "slippage_bps"],
                    &["settings", "risk", "slippageBps"],
                    &["settings", "execution", "slippageBps"],
                    &["settings", "execution", "slippage_bps"],
                    &["settings", "paper", "slippageBps"],
                    &["settings", "paper", "slippage_bps"],
                ],
            )
            .ok()
            .flatten()
        }),
        exit_slippage_bps: bot_doc.and_then(|bot| {
            path_dec(
                bot,
                &[
                    &["settings", "risk", "exit_slippage_bps"],
                    &["settings", "paper", "exitSlippageBps"],
                    &["settings", "paper", "exit_slippage_bps"],
                ],
            )
            .ok()
            .flatten()
        }),
        max_daily_loss: bot_doc.and_then(|bot| {
            path_dec(
                bot,
                &[
                    &["settings", "risk", "max_daily_loss"],
                    &["settings", "risk", "maxDailyLoss"],
                ],
            )
            .ok()
            .flatten()
        }),
        max_daily_trades: bot_doc.and_then(|bot| {
            value_u32(
                &json!({
                    "value": path(bot, &["settings", "risk", "max_daily_trades"])
                        .or_else(|| path(bot, &["settings", "risk", "maxDailyTrades"]))
                }),
                "value",
            )
            .ok()
            .flatten()
        }),
        paper_capital_usd: bot_doc.and_then(|bot| {
            path_dec(
                bot,
                &[
                    &["settings", "paper_capital_usd"],
                    &["settings", "paperCapitalUsd"],
                    &["settings", "capital"],
                ],
            )
            .ok()
            .flatten()
        }),
        policy_version: None,
        binary_version: env!("CARGO_PKG_VERSION").to_string(),
        description: bot_doc.and_then(|bot| bot.get("description").cloned()),
        description_execution: bot_doc.and_then(|bot| {
            path(bot, &["description", "execution"])
                .and_then(Value::as_str)
                .map(str::to_string)
        }),
    };
    let network = bot_doc
        .and_then(|bot| value_str(bot, "network"))
        .map(str::to_string);
    let configured_mode = bot_doc.and_then(|bot| {
        path_str(
            bot,
            &[
                &["settings", "execution", "mode"],
                &["capabilities", "executionMode"],
            ],
        )
        .map(str::to_string)
    });
    let market = bot_doc.and_then(|bot| {
        path(bot, &["settings", "market"])
            .and_then(Value::as_str)
            .map(str::to_string)
    });
    let description_execution = config.description_execution.clone();
    (
        config,
        network,
        configured_mode,
        market,
        description_execution,
    )
}

fn bot_doc_network_mode(documents: &AuditDocuments) -> (Option<String>, Option<String>) {
    let network = documents
        .bot
        .as_ref()
        .and_then(|bot| value_str(bot, "network"))
        .map(str::to_string);
    let mode = documents.bot.as_ref().and_then(|bot| {
        path_str(
            bot,
            &[
                &["settings", "execution", "mode"],
                &["capabilities", "executionMode"],
            ],
        )
        .map(str::to_string)
    });
    (network, mode)
}

fn infer_scope(
    documents: &AuditDocuments,
    bot: &str,
    requested_network: Option<&str>,
    requested_mode: Option<&str>,
) -> Result<(String, String, Option<String>), String> {
    let (bot_network, bot_mode) = bot_doc_network_mode(documents);
    let mut networks = BTreeSet::new();
    let mut modes = BTreeSet::new();
    let mut markets = BTreeSet::new();
    for record in documents.audit_log.iter().chain(&documents.audit_late) {
        let scope = &record.envelope.scope;
        if scope.bot == bot {
            networks.insert(scope.network.clone());
            modes.insert(format!("{:?}", scope.mode).to_lowercase());
            markets.insert(scope.market.clone());
        }
    }
    for row in &documents.audit_gaps {
        if let Some(scope) = row.get("scope") {
            if let Some(network) = scope.get("network").and_then(Value::as_str) {
                networks.insert(network.to_string());
            }
            if let Some(mode) = scope.get("mode").and_then(Value::as_str) {
                modes.insert(mode.to_lowercase());
            }
        }
    }
    for value in documents
        .risk_states
        .iter()
        .chain(documents.safety_states.iter())
        .chain(documents.execution_leases.iter())
    {
        if let Some(id) = value.get("_id").and_then(Value::as_str) {
            if let Some((network, market, mode, _)) = parse_scope_id(id, bot) {
                networks.insert(network.to_string());
                modes.insert(mode.to_string());
                markets.insert(market.to_string());
            }
        }
    }
    for value in documents
        .execution_events
        .iter()
        .chain(documents.execution_intents.iter())
    {
        if let Some(network) = value
            .get("network")
            .and_then(Value::as_str)
            .or_else(|| value.get("network").and_then(Value::as_str))
        {
            networks.insert(network.to_string());
        }
        if let Some(mode) = value.get("mode").and_then(Value::as_str) {
            modes.insert(mode.to_string());
        }
        if let Some(market) = value.get("market").and_then(Value::as_str) {
            markets.insert(market.to_string());
        }
    }
    if let Some(bot_network) = &bot_network {
        networks.insert(bot_network.clone());
    }
    if let Some(bot_mode) = &bot_mode {
        modes.insert(bot_mode.to_string());
    }
    let pick = |name: &str,
                requested: Option<&str>,
                values: &BTreeSet<String>|
     -> Result<String, String> {
        if let Some(requested) = requested {
            return Ok(requested.trim().to_ascii_lowercase());
        }
        if values.len() == 1 {
            if let Some(value) = values.iter().next() {
                return Ok(value.clone());
            }
        }
        if values.is_empty() {
            return Err(fail(format!("could not determine {name}; pass --{name}")));
        }
        Err(fail(format!(
            "multiple {name} values found ({}); pass --{name}",
            values.iter().cloned().collect::<Vec<_>>().join(", ")
        )))
    };
    let network = normalize_network(&pick("network", requested_network, &networks)?)?;
    let mode = normalize_mode(&pick("mode", requested_mode, &modes)?)?;
    let market = if markets.len() == 1 {
        markets.into_iter().next()
    } else {
        None
    };
    Ok((network, mode, market))
}

struct ScopeData {
    risk: Option<PersistedRiskState>,
    safety: Option<RuntimeState>,
    scope_mode: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub fn build_input(
    documents: &AuditDocuments,
    bot: &str,
    requested_network: Option<&str>,
    requested_mode: Option<&str>,
    day_label: &str,
    from_ms: i64,
    to_ms: i64,
    generated_at_ms: i64,
) -> Result<AuditInput, String> {
    let (network, mode, mut market) =
        infer_scope(documents, bot, requested_network, requested_mode)?;
    let (mut config, _network_from_bot, configured_mode, bot_market, _) =
        parse_bot_config(documents.bot.as_ref());
    if market.is_none() {
        market = bot_market;
    }
    let mut scopes: BTreeMap<String, ScopeData> = BTreeMap::new();
    let scope_matches = |scope_id: &str| -> Option<String> {
        let (scope_network, _market, scope_mode, _) = parse_scope_id(scope_id, bot)?;
        action_matches(scope_network, &network, scope_mode, &mode).then(|| scope_mode.to_string())
    };
    for value in &documents.risk_states {
        let Some(scope_id) = value.get("_id").and_then(Value::as_str) else {
            continue;
        };
        let Some(scope_mode) = scope_matches(scope_id) else {
            continue;
        };
        let Some(state) = value.get("state") else {
            continue;
        };
        let risk: PersistedRiskState = serde_json::from_value(state.clone()).map_err(|error| {
            fail(format!(
                "decode persisted risk state for {scope_id}: {error}"
            ))
        })?;
        scopes.insert(
            scope_id.to_string(),
            ScopeData {
                risk: Some(risk),
                safety: None,
                scope_mode: Some(scope_mode),
            },
        );
    }
    for value in &documents.safety_states {
        let Some(scope_id) = value.get("_id").and_then(Value::as_str) else {
            continue;
        };
        let Some(scope_mode) = scope_matches(scope_id) else {
            continue;
        };
        let Some(state) = value.get("state") else {
            continue;
        };
        let safety: RuntimeState = serde_json::from_value(state.clone()).map_err(|error| {
            fail(format!(
                "decode persisted safety state for {scope_id}: {error}"
            ))
        })?;
        let entry = scopes
            .entry(scope_id.to_string())
            .or_insert_with(|| ScopeData {
                risk: None,
                safety: None,
                scope_mode: Some(scope_mode.clone()),
            });
        entry.safety = Some(safety);
    }
    for value in &documents.execution_leases {
        let Some(scope_id) = value.get("_id").and_then(Value::as_str) else {
            continue;
        };
        let Some(scope_mode) = scope_matches(scope_id) else {
            continue;
        };
        let Some(checkpoint) = value.get("checkpoint") else {
            continue;
        };
        let safety_value = checkpoint.get("safety");
        let risk_value = checkpoint.get("risk");
        let safety: Option<RuntimeState> = safety_value
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| fail(format!("decode checkpoint safety for {scope_id}: {error}")))?;
        let risk: Option<PersistedRiskState> = risk_value
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| fail(format!("decode checkpoint risk for {scope_id}: {error}")))?;
        let entry = scopes
            .entry(scope_id.to_string())
            .or_insert_with(|| ScopeData {
                risk: None,
                safety: None,
                scope_mode: Some(scope_mode.clone()),
            });
        if risk.is_some() {
            entry.risk = risk;
        }
        if safety.is_some() {
            entry.safety = safety;
        }
    }
    let risk_state_present = scopes.values().any(|scope| scope.risk.is_some());
    let safety_state_present = scopes.values().any(|scope| scope.safety.is_some());
    let mut events_by_id: BTreeMap<String, AuditEvent> = BTreeMap::new();
    let mut intents_by_id: BTreeMap<String, AuditIntent> = BTreeMap::new();
    let mut approved_budgets = BTreeMap::new();
    let mut funding = Vec::new();
    let mut allocations: Vec<AuditAllocation> = Vec::new();
    let mut seed_capital = None;
    let mut policy_version = None;
    let mut readiness_snapshot = None;
    let mut mode_sources = Vec::new();
    for (scope_id, scope) in &scopes {
        if let Some(risk) = &scope.risk {
            for event in &risk.events {
                let normalized = audit_event_from_rust(event)?;
                if normalized.network.eq_ignore_ascii_case(&network)
                    && normalized.mode.eq_ignore_ascii_case(&mode)
                {
                    events_by_id.insert(normalized.event_id.clone(), normalized);
                }
            }
            for (trade_id, budget) in &risk.approved_budgets {
                approved_budgets.insert(trade_id.clone(), *budget);
            }
            for payment in &risk.funding {
                funding.push(AuditFunding {
                    trade_id: payment.trade_id.clone(),
                    settled_at: i64::try_from(payment.settled_at.0)
                        .map_err(|_| fail("funding timestamp overflow"))?,
                    amount: payment.amount,
                });
            }
            for epoch in &risk.capital_epochs {
                allocations.push(AuditAllocation {
                    effective_from: i64::try_from(epoch.effective_from.0)
                        .map_err(|_| fail("allocation timestamp overflow"))?,
                    starting_balance_usd: epoch.starting_balance_usd,
                });
            }
            if seed_capital.is_none() {
                seed_capital = Some(risk.seed_capital);
            }
            if policy_version.is_none() && !risk.policy_version.is_empty() {
                policy_version = Some(risk.policy_version.clone());
            }
            if let Some(scope_binding) = &risk.scope {
                if !scope_binding.network.eq_ignore_ascii_case(&network)
                    || !scope_binding.market.is_empty()
                        && market
                            .as_deref()
                            .is_some_and(|market| market != scope_binding.market)
                {
                    return Err(fail(format!(
                        "risk state scope {scope_id} does not match audit scope"
                    )));
                }
                mode_sources.push((
                    format!("risk_state:{scope_id}"),
                    match scope_binding.mode {
                        domain::trace::Mode::Paper => "paper".to_string(),
                        domain::trace::Mode::Exchange => "exchange".to_string(),
                    },
                ));
            }
            if let Some(scope_mode) = &scope.scope_mode {
                mode_sources.push((format!("risk_scope:{scope_id}"), scope_mode.clone()));
            }
        }
        if let Some(safety) = &scope.safety {
            for intent in intents_from_safety(safety, &network, &mode) {
                intents_by_id.insert(intent.intent_id.clone(), intent);
            }
            let snapshot = json!({
                "last_heartbeat_ms": safety.last_heartbeat_ms,
                "lease": safety.lease,
                "reconciliation": safety.reconciliation,
                "entries_paused": safety.entries_paused,
                "pause_reason": safety.pause_reason,
            });
            if readiness_snapshot.is_none() {
                readiness_snapshot = Some(snapshot);
            }
        }
    }
    // Legacy SampleBot journal and intents. Deduplicate by event/intent id so
    // a mixed migration database does not double-count an execution.
    for value in &documents.execution_events {
        let event = audit_event_from_node(value, &network, &mode)?;
        if !event.bot_name.is_empty() && event.bot_name != bot {
            continue;
        }
        if !event.network.eq_ignore_ascii_case(&network) || !event.mode.eq_ignore_ascii_case(&mode)
        {
            continue;
        }
        events_by_id.entry(event.event_id.clone()).or_insert(event);
    }
    for value in &documents.execution_intents {
        let intent = intents_from_node(value, &network, &mode)?;
        if !intent.network.eq_ignore_ascii_case(&network)
            || !intent.mode.eq_ignore_ascii_case(&mode)
        {
            continue;
        }
        intents_by_id
            .entry(intent.intent_id.clone())
            .or_insert(intent);
    }
    for value in &documents.capital_allocations {
        let value_bot = value_str(value, "botName")
            .or_else(|| value_str(value, "bot_name"))
            .unwrap_or(bot);
        if value_bot != bot {
            continue;
        }
        let value_network = value_str(value, "network").unwrap_or(&network);
        let value_mode = value_str(value, "mode").unwrap_or(&mode);
        if !value_network.eq_ignore_ascii_case(&network) || !value_mode.eq_ignore_ascii_case(&mode)
        {
            continue;
        }
        allocations.push(allocation_from_node(value)?);
    }
    allocations.sort_by_key(|allocation| allocation.effective_from);
    let mut deduped_allocations = Vec::new();
    let mut seen_allocations = BTreeSet::new();
    for allocation in allocations {
        if seen_allocations.insert((
            allocation.effective_from,
            allocation.starting_balance_usd.to_string(),
        )) {
            deduped_allocations.push(allocation);
        }
    }
    let candles: Vec<AuditCandle> = documents
        .market_candles
        .iter()
        // The shared cache can contain both networks for the same market.
        // Check the qualified instrument before normalization drops its prefix.
        .filter(|value| {
            let id = value_str(value, "instrumentId").or_else(|| value_str(value, "instrument_id"));
            match id.and_then(|id| id.split(':').nth(1)) {
                Some(net)
                    if net.eq_ignore_ascii_case("testnet")
                        || net.eq_ignore_ascii_case("mainnet") =>
                {
                    net.eq_ignore_ascii_case(&network)
                }
                _ => true,
            }
        })
        .map(audit_candle_from_cache)
        .collect::<Result<Vec<_>, _>>()?;
    let mut events: Vec<AuditEvent> = events_by_id.into_values().collect();
    events.sort_by_key(|event| (event.timestamp, event.event_id.clone()));
    let intents: Vec<AuditIntent> = intents_by_id.into_values().collect();
    config.policy_version = policy_version.clone();
    if let Some(configured_mode) = &configured_mode {
        mode_sources.push(("bot_settings".to_string(), configured_mode.clone()));
    }
    let mut sources = BTreeMap::new();
    sources.insert(
        "journal".to_string(),
        SourceRecord {
            read: !events.is_empty() || risk_state_present,
            count: events.len(),
            detail: Some(if risk_state_present {
                "risk_states/execution_leases".to_string()
            } else {
                "execution_events".to_string()
            }),
        },
    );
    sources.insert(
        "intents".to_string(),
        SourceRecord {
            read: !intents.is_empty() || safety_state_present,
            count: intents.len(),
            detail: Some(if safety_state_present {
                "safety_states/execution_leases".to_string()
            } else {
                "execution_intents".to_string()
            }),
        },
    );
    sources.insert(
        "risk_state".to_string(),
        SourceRecord {
            read: risk_state_present,
            count: documents.risk_states.len() + documents.execution_leases.len(),
            detail: None,
        },
    );
    sources.insert(
        "safety_state".to_string(),
        SourceRecord {
            read: safety_state_present,
            count: documents.safety_states.len() + documents.execution_leases.len(),
            detail: None,
        },
    );
    sources.insert(
        "capital_allocations".to_string(),
        SourceRecord {
            read: !deduped_allocations.is_empty(),
            count: deduped_allocations.len(),
            detail: None,
        },
    );
    sources.insert(
        "market_candles".to_string(),
        SourceRecord {
            read: !candles.is_empty(),
            count: candles.len(),
            detail: Some("rolling cache only".to_string()),
        },
    );
    sources.insert(
        "bot".to_string(),
        SourceRecord {
            read: documents.bot.is_some(),
            count: usize::from(documents.bot.is_some()),
            detail: None,
        },
    );
    let market = market.or_else(|| events.first().map(|event| event.market.clone()));
    let audit_gaps = documents
        .audit_gaps
        .iter()
        .filter(|row| {
            action_matches(
                row.pointer("/scope/network")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
                &network,
                row.pointer("/scope/mode")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
                &mode,
            )
        })
        .filter_map(|row| row.get("gap").cloned())
        .collect();
    let select = |records: &[::audit::AuditRecord]| {
        records
            .iter()
            .filter(|r| {
                let scope = &r.envelope.scope;
                scope.bot == bot
                    && action_matches(
                        &scope.network,
                        &network,
                        &format!("{:?}", scope.mode),
                        &mode,
                    )
                    && market.as_ref().is_none_or(|m| m == &scope.market)
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    let audit_log = select(&documents.audit_log);
    let audit_late = select(&documents.audit_late);
    for (name, records) in [("audit_log", &audit_log), ("audit_late", &audit_late)] {
        sources.insert(
            name.into(),
            SourceRecord {
                read: true,
                count: records
                    .iter()
                    .filter(|r| (from_ms..to_ms).contains(&r.envelope.recorded_at_ms))
                    .count(),
                detail: None,
            },
        );
    }
    // The journal must be attributable to exactly one execution account.
    let mut journals = scopes
        .iter()
        .filter_map(|(id, data)| Some((id, data.risk.as_ref()?)));
    let mut venue_history = Vec::new();
    let mut funding_complete_through = None;
    if let Some((id, risk)) = journals.next() {
        if journals.next().is_none()
            && risk.scope.as_ref().is_some_and(|binding| {
                binding.mode == domain::trace::Mode::Exchange
                    && binding.bot_name == bot
                    && *id
                        == format!(
                            "{bot}:{}:{}:exchange:{}",
                            binding.network, binding.market, binding.account
                        )
            })
        {
            let key = crate::recorder::venue_scope(bot, id);
            venue_history = documents
                .venue_history
                .iter()
                .filter(|h| h.scope == key && h.received_ms <= generated_at_ms)
                .cloned()
                .collect();
            funding_complete_through = i64::try_from(risk.funding_complete_through.0).ok();
        }
    }
    sources.insert(
        "venue_history".into(),
        SourceRecord {
            read: !venue_history.is_empty(),
            count: venue_history.len(),
            detail: None,
        },
    );
    Ok(AuditInput {
        venue_history,
        funding_complete_through,
        audit_log,
        audit_late,
        protection_window_ms: None,
        max_reconnects: None,
        max_http_fallbacks: None,
        bot: bot.to_string(),
        network,
        mode,
        market,
        day_label: day_label.to_string(),
        window_from: from_ms,
        window_to: to_ms,
        generated_at_ms,
        config,
        events,
        intents,
        allocations: deduped_allocations,
        approved_budgets,
        funding,
        candles,
        seed_capital,
        mode_sources,
        sources,
        audit_gaps,
        risk_state_present,
        safety_state_present,
        readiness_snapshot,
    })
}

fn action_matches(scope_network: &str, network: &str, scope_mode: &str, mode: &str) -> bool {
    let network_ok = if network.is_empty() {
        true
    } else {
        scope_network.eq_ignore_ascii_case(network)
    };
    let mode_ok = if mode.is_empty() {
        true
    } else {
        scope_mode.eq_ignore_ascii_case(mode)
    };
    network_ok && mode_ok
}

async fn run_async(args: &[String]) -> Result<(), String> {
    let bot = flag(args, "--bot").ok_or_else(|| fail(USAGE))?;
    if !safe_label(&bot) {
        return Err(fail("invalid bot name for an audit path"));
    }
    let day = flag(args, "--day");
    let from_flag = flag(args, "--from");
    let to_flag = flag(args, "--to");
    let (from_ms, to_ms, day_label) =
        match (day.as_deref(), from_flag.as_deref(), to_flag.as_deref()) {
            (Some(day), None, None) => {
                let (from, to) = parse_day(day)?;
                (from, to, day.to_string())
            }
            (_, Some(from), Some(to)) => {
                let from_ms = parse_boundary(from)?;
                let to_ms = parse_boundary(to)?;
                if to_ms <= from_ms {
                    return Err(fail("--to must be after --from"));
                }
                if let Some(label) = day.as_deref() {
                    parse_day(label)?;
                }
                let label = day
                    .clone()
                    .or_else(|| date_label(from_ms).ok())
                    .ok_or_else(|| fail("could not derive audit day label"))?;
                (from_ms, to_ms, label)
            }
            _ => return Err(fail(USAGE)),
        };
    let limit = |name: &str| -> Result<Option<u64>, String> {
        if !args.iter().any(|arg| arg == name) {
            return Ok(None);
        }
        flag(args, name)
            .and_then(|v| v.parse().ok())
            .map(Some)
            .ok_or_else(|| fail(format!("invalid {name}")))
    };
    let max_reconnects = limit("--max-reconnects")?;
    let max_http_fallbacks = limit("--max-http-fallbacks")?;
    let protection_window_ms = if let Some(ms) = limit("--protection-window-ms")? {
        Some(
            i64::try_from(ms)
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| fail("invalid protection window"))?,
        )
    } else {
        None
    };
    let uri =
        env::var("ROBOPER_DATABASE_URL").map_err(|_| fail("ROBOPER_DATABASE_URL is required"))?;
    let store = PgStore::connect(&uri)
        .await
        .map_err(|error| fail(error.to_string()))?;
    let documents = store
        .load_audit_documents(&bot, from_ms, to_ms)
        .await
        .map_err(|error| fail(error.to_string()))?;
    let generated_at_ms = chrono::Utc::now().timestamp_millis();
    let network = flag(args, "--network");
    let mode = flag(args, "--mode");
    let mut input = build_input(
        &documents,
        &bot,
        network.as_deref(),
        mode.as_deref(),
        &day_label,
        from_ms,
        to_ms,
        generated_at_ms,
    )?;
    input.max_reconnects = max_reconnects;
    input.max_http_fallbacks = max_http_fallbacks;
    input.protection_window_ms = protection_window_ms;
    let mut bundle = build_bundle(&input)?;
    let out_dir = flag(args, "--out").map(PathBuf::from).unwrap_or_else(|| {
        PathBuf::from("reports")
            .join("audit")
            .join(&bot)
            .join(&day_label)
    });
    let root = out_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let comparison = history::compare(&bundle, root);
    if let Some(history) = bundle.get_mut("history") {
        *history = comparison;
    }
    let summary = render_summary(&bundle)?;
    write_output(&out_dir, &bundle, &summary)?;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema": "daily-audit/v1",
            "bot": bot,
            "day": day_label,
            "verdict": bundle.get("verdict").and_then(|value| value.get("status")),
            "bundle": out_dir.join("bundle.json").display().to_string(),
            "summary": out_dir.join("summary.md").display().to_string(),
        }))
        .map_err(|error| fail(error.to_string()))?
    );
    Ok(())
}

fn write_output(dir: &Path, bundle: &Value, summary: &str) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|error| fail(format!("create audit output: {error}")))?;
    let bundle_bytes = serde_json::to_vec_pretty(bundle)
        .map_err(|error| fail(format!("encode audit bundle: {error}")))?;
    let bundle_path = dir.join("bundle.json");
    let temp_bundle = dir.join("bundle.json.tmp");
    fs::write(&temp_bundle, bundle_bytes)
        .map_err(|error| fail(format!("write bundle: {error}")))?;
    fs::rename(&temp_bundle, &bundle_path)
        .map_err(|error| fail(format!("replace bundle: {error}")))?;
    let summary_path = dir.join("summary.md");
    let temp_summary = dir.join("summary.md.tmp");
    fs::write(&temp_summary, summary).map_err(|error| fail(format!("write summary: {error}")))?;
    fs::rename(&temp_summary, &summary_path)
        .map_err(|error| fail(format!("replace summary: {error}")))?;
    Ok(())
}

// Scheduled runs always use the canonical history directory and one closed UTC day.
fn daily_args(args: &[String], today: NaiveDate) -> Result<Vec<String>, String> {
    let mut seen = BTreeSet::new();
    let mut flags = args.iter().skip(3);
    while let Some(key) = flags.next() {
        if !matches!(
            key.as_str(),
            "--bot"
                | "--network"
                | "--mode"
                | "--protection-window-ms"
                | "--max-reconnects"
                | "--max-http-fallbacks"
        ) || !seen.insert(key.as_str())
        {
            return Err(fail("unsupported or duplicate audit daily option"));
        }
        let value = flags
            .next()
            .filter(|v| !v.starts_with("--"))
            .ok_or_else(|| fail(format!("missing value for {key}")))?;
        match key.as_str() {
            "--bot" if !safe_label(value) => return Err(fail("invalid audit bot name")),
            "--network" => {
                normalize_network(value).map_err(|_| fail("invalid network"))?;
            }
            "--mode" => {
                normalize_mode(value).map_err(|_| fail("invalid mode"))?;
            }
            _ => {}
        }
    }
    if !seen.contains("--bot") {
        return Err(fail("audit daily requires --bot"));
    }
    let yesterday = today
        .pred_opt()
        .ok_or_else(|| fail("no previous UTC day"))?;
    let mut resolved = args.to_vec();
    resolved.extend(["--day".into(), yesterday.to_string()]);
    Ok(resolved)
}

pub fn run(args: &[String]) -> Result<(), String> {
    match (
        args.get(1).map(String::as_str),
        args.get(2).map(String::as_str),
    ) {
        (Some("audit"), Some("day")) => run_day(args),
        (Some("audit"), Some("daily")) => {
            let resolved = daily_args(args, chrono::Utc::now().date_naive())?;
            // Cron forwards stderr. Never forward database errors or record contents.
            run_day(&resolved).map_err(|_| format!(
                "daily audit failed for {} on {} UTC; check configuration, storage and data locally",
                flag(&resolved, "--bot").unwrap_or_default(),
                flag(&resolved, "--day").unwrap_or_default()
            ))
        }
        _ => Err(fail(USAGE)),
    }
}

fn run_day(args: &[String]) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| fail(error.to_string()))?;
    runtime.block_on(run_async(args))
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

    #[test]
    fn daily_resolves_the_last_closed_utc_day_and_preserves_limits() {
        let args = "bot audit daily --bot example --max-reconnects 0 --mode paper"
            .split_whitespace()
            .map(String::from)
            .collect::<Vec<_>>();
        for (today, expected) in [("2028-03-01", "2028-02-29"), ("2027-01-01", "2026-12-31")] {
            let date = today.parse().unwrap();
            let resolved = daily_args(&args, date).unwrap();
            let day = flag(&resolved, "--day").unwrap();
            assert_eq!(day, expected);
            assert_eq!(parse_day(&day).unwrap().1, utc_day_start(date).unwrap());
            assert_eq!(flag(&resolved, "--max-reconnects").as_deref(), Some("0"));
            assert_eq!(flag(&resolved, "--mode").as_deref(), Some("paper"));
        }
    }

    #[test]
    fn daily_rejects_overrides_and_ambiguous_options() {
        for options in [
            "",
            "--bot ../x",
            "--bot x --day 2026-01-01",
            "--bot x --from 1 --to 2",
            "--bot x --out shared",
            "--bot x --bot y",
            "--bot x --mode",
            "--bot --day",
            "--bot x --max-reconnect 2",
        ] {
            let args = format!("bot audit daily {options}")
                .split_whitespace()
                .map(String::from)
                .collect::<Vec<_>>();
            assert!(
                daily_args(&args, NaiveDate::MIN.succ_opt().unwrap()).is_err(),
                "{options}"
            );
        }
    }

    #[test]
    fn parses_legacy_event_with_numeric_candle_fields() {
        let value = json!({
            "botName": "paper-bot",
            "network": "testnet",
            "mode": "paper",
            "eventId": "trade-1:close",
            "tradeId": "trade-1",
            "type": "CLOSE",
            "market": "BTC",
            "direction": "LONG",
            "timestamp": 1000,
            "quoteTimestamp": 990,
            "signalCandleTime": 600,
            "bid": 99.5,
            "ask": 100.5,
            "price": 100.0,
            "quantity": 1.0,
            "spread": 1.0,
            "slippage": 0.0,
            "fee": 0.01,
            "balance": 999.99,
            "stop": 90.0,
            "target": 110.0,
            "reason": "TARGET",
            "realizedPnl": 10.0,
            "exitPriceSource": "trade_ohlc",
            "exitCandle": {
                "openTime": 700,
                "closeTime": 1000,
                "open": 100.0,
                "high": 111.0,
                "low": 99.0,
                "close": 110.0,
                "volume": 3.0,
                "trades": 2
            }
        });
        let event = audit_event_from_node(&value, "testnet", "paper").unwrap();
        assert_eq!(event.kind, "CLOSE");
        assert_eq!(event.price, Decimal::from(100));
        assert_eq!(event.exit_price_source.as_deref(), Some("trade_ohlc"));
        assert!(event.trigger_candle.is_some());
        assert_eq!(event.trigger_candle.unwrap().high, Decimal::from(111));
    }

    #[test]
    fn legacy_missing_source_stays_missing() {
        let value = json!({
            "botName": "paper-bot",
            "network": "testnet",
            "mode": "paper",
            "eventId": "trade-1:close",
            "tradeId": "trade-1",
            "type": "CLOSE",
            "market": "BTC",
            "direction": "LONG",
            "timestamp": 1000,
            "price": 100.0,
            "quantity": 1.0,
            "fee": 0.01,
            "reason": "TARGET",
            "realizedPnl": 10.0
        });
        let event = audit_event_from_node(&value, "testnet", "paper").unwrap();
        assert!(event.exit_price_source.is_none());
    }
}
