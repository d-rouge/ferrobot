//! Deterministic daily accounting and operational audit.
mod missed;
mod reconciliation;
mod replay;
mod tracking;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use domain::Decimal;
use journal::gross_pnl;
use serde_json::{json, Value};

const OVERFLOW: &str = "audit arithmetic overflow";

fn error(message: impl Into<String>) -> String {
    message.into()
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, String> {
    a.checked_add(b).ok_or_else(|| error(OVERFLOW))
}
fn sub(a: Decimal, b: Decimal) -> Result<Decimal, String> {
    a.checked_sub(b).ok_or_else(|| error(OVERFLOW))
}
fn mul(a: Decimal, b: Decimal) -> Result<Decimal, String> {
    a.checked_mul(b).ok_or_else(|| error(OVERFLOW))
}
fn div(a: Decimal, b: Decimal) -> Result<Option<Decimal>, String> {
    if b.is_zero() {
        Ok(None)
    } else {
        a.checked_div(b).map(Some).ok_or_else(|| error(OVERFLOW))
    }
}
fn dec_text(value: Decimal) -> Value {
    Value::String(value.to_string())
}
fn opt_dec(value: Option<Decimal>) -> Value {
    value.map(dec_text).unwrap_or(Value::Null)
}

/// One normalized candle used for price-path checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditCandle {
    pub market: String,
    pub timeframe: String,
    pub open_time: i64,
    pub close_time: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub observed_at: i64,
}

/// One normalized journal event (Rust risk state or legacy `execution_events`).
#[derive(Clone, Debug)]
pub struct AuditEvent {
    pub bot_name: String,
    pub network: String,
    pub mode: String,
    pub event_id: String,
    pub trade_id: String,
    /// `OPEN`, `CLOSE` or `REDUCE`.
    pub kind: String,
    pub market: String,
    /// `LONG` or `SHORT`.
    pub direction: String,
    pub timestamp: i64,
    pub quote_timestamp: i64,
    pub signal_candle_time: i64,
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
    pub reason: String,
    pub realized_pnl: Option<Decimal>,
    pub funding: Option<Decimal>,
    /// `venue_fill`, `trade_ohlc`, `unknown` or `None` when absent.
    pub exit_price_source: Option<String>,
    pub exit_evidence: Option<journal::ExitEvidence>,
    pub trigger_candle: Option<AuditCandle>,
    pub funding_unavailable: bool,
    pub candle_unavailable: bool,
}

/// One normalized entry intent (Rust safety state or legacy intents).
#[derive(Clone, Debug)]
pub struct AuditIntent {
    pub intent_id: String,
    pub signal_id: String,
    pub trade_id: String,
    pub network: String,
    pub mode: String,
    pub direction: String,
    pub quantity: Decimal,
    pub price: Decimal,
    pub stop: Decimal,
    pub target: Option<Decimal>,
    pub approved_trade_budget: Option<Decimal>,
    pub state: String,
    pub filled_quantity: Option<Decimal>,
    pub filled_price: Option<Decimal>,
    pub filled_fee: Option<Decimal>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditAllocation {
    pub effective_from: i64,
    pub starting_balance_usd: Decimal,
}

#[derive(Clone, Debug)]
pub struct AuditFunding {
    pub trade_id: String,
    pub settled_at: i64,
    pub amount: Decimal,
}

#[derive(Clone, Debug, Default)]
pub struct SourceRecord {
    pub read: bool,
    pub count: usize,
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct AuditConfig {
    pub fee_bps: Option<Decimal>,
    pub slippage_bps: Option<Decimal>,
    pub exit_slippage_bps: Option<Decimal>,
    /// Fraction of operating capital, e.g. `0.01`.
    pub max_daily_loss: Option<Decimal>,
    pub max_daily_trades: Option<u32>,
    pub paper_capital_usd: Option<Decimal>,
    pub policy_version: Option<String>,
    pub binary_version: String,
    pub description: Option<Value>,
    pub description_execution: Option<String>,
}

#[derive(Clone, Debug)]
pub struct AuditInput {
    pub venue_history: Vec<domain::model::VenueHistory>,
    pub funding_complete_through: Option<i64>,
    pub audit_log: Vec<::audit::AuditRecord>,
    pub audit_late: Vec<::audit::AuditRecord>,
    pub protection_window_ms: Option<i64>,
    pub max_reconnects: Option<u64>,
    pub max_http_fallbacks: Option<u64>,
    pub bot: String,
    pub network: String,
    pub mode: String,
    pub market: Option<String>,
    pub day_label: String,
    pub window_from: i64,
    pub window_to: i64,
    pub generated_at_ms: i64,
    pub config: AuditConfig,
    pub events: Vec<AuditEvent>,
    pub intents: Vec<AuditIntent>,
    pub allocations: Vec<AuditAllocation>,
    pub approved_budgets: BTreeMap<String, Decimal>,
    pub funding: Vec<AuditFunding>,
    pub candles: Vec<AuditCandle>,
    pub seed_capital: Option<Decimal>,
    /// Additional mode declarations (settings, readiness, scope metadata).
    pub mode_sources: Vec<(String, String)>,
    pub sources: BTreeMap<String, SourceRecord>,
    pub audit_gaps: Vec<Value>,
    pub risk_state_present: bool,
    pub safety_state_present: bool,
    pub readiness_snapshot: Option<Value>,
}

fn normalized_mode(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

fn normalized_network(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

fn reason_name(reason: &str) -> String {
    reason.trim().to_ascii_uppercase()
}

fn is_open_position<'a>(events: &[&'a AuditEvent], at_ms: i64) -> Option<&'a AuditEvent> {
    let entry = events
        .iter()
        .filter(|event| event.kind.eq_ignore_ascii_case("OPEN") && event.timestamp < at_ms)
        .min_by_key(|event| (event.timestamp, event.event_id.as_str()))?;
    let closed = events.iter().any(|event| {
        event.kind.eq_ignore_ascii_case("CLOSE")
            && event.timestamp < at_ms
            && event.trade_id == entry.trade_id
    });
    (!closed).then_some(*entry)
}

fn remaining_quantity(
    events: &[&AuditEvent],
    entry: &AuditEvent,
    at_ms: i64,
) -> Result<Decimal, String> {
    let mut quantity = entry.quantity;
    let mut exits: Vec<&AuditEvent> = events
        .iter()
        .copied()
        .filter(|event| {
            event.timestamp < at_ms
                && !event.kind.eq_ignore_ascii_case("OPEN")
                && event.trade_id == entry.trade_id
        })
        .collect();
    exits.sort_by_key(|event| (event.timestamp, event.event_id.as_str()));
    for exit in exits {
        quantity = sub(quantity, exit.quantity)?.max(Decimal::ZERO);
    }
    Ok(quantity)
}

fn quote_matches(candle: &AuditCandle, event: &AuditEvent) -> bool {
    candle.market == event.market
        || candle.market.ends_with(&format!(":{}", event.market))
        || event.market.starts_with(&candle.market)
}

fn candle_containing<'a>(
    candles: &'a [AuditCandle],
    event: &AuditEvent,
) -> Option<&'a AuditCandle> {
    let mut candidates: Vec<&AuditCandle> = candles
        .iter()
        .filter(|candle| {
            quote_matches(candle, event)
                && candle.open_time < event.timestamp
                && candle.close_time >= event.timestamp
                && candle.close_time <= event.timestamp
        })
        .collect();
    candidates.sort_by_key(|candle| (candle.close_time, candle.open_time));
    candidates.last().copied().or_else(|| {
        candles
            .iter()
            .filter(|candle| {
                quote_matches(candle, event)
                    && candle.open_time <= event.timestamp
                    && event.timestamp <= candle.close_time
            })
            .max_by_key(|candle| (candle.close_time, candle.open_time))
    })
}

fn mark_price(candles: &[AuditCandle], market: &str, at_ms: i64) -> Option<Decimal> {
    candles
        .iter()
        .filter(|candle| {
            (candle.market == market
                || candle.market.ends_with(&format!(":{market}"))
                || market.starts_with(&candle.market))
                && candle.close_time <= at_ms
        })
        .max_by_key(|candle| (candle.close_time, candle.open_time))
        .map(|candle| candle.close)
}

fn trade_direction(direction: &str) -> Option<domain::trace::Direction> {
    match direction.trim().to_ascii_uppercase().as_str() {
        "LONG" => Some(domain::trace::Direction::Long),
        "SHORT" => Some(domain::trace::Direction::Short),
        _ => None,
    }
}

fn entry_slippage_bps(entry: &AuditEvent) -> Result<Option<Decimal>, String> {
    let reference = if entry.direction.eq_ignore_ascii_case("SHORT") {
        entry.bid
    } else {
        entry.ask
    };
    if reference <= Decimal::ZERO {
        return Ok(None);
    }
    let adverse = if entry.direction.eq_ignore_ascii_case("SHORT") {
        sub(reference, entry.price)?
    } else {
        sub(entry.price, reference)?
    };
    let bps = mul(
        div(adverse, reference)?.unwrap_or(Decimal::ZERO),
        Decimal::from(10_000),
    )?;
    Ok(Some(bps))
}

fn fee_bps(event: &AuditEvent) -> Result<Option<Decimal>, String> {
    let notional = mul(event.price, event.quantity)?;
    if notional <= Decimal::ZERO {
        return Ok(None);
    }
    let bps = mul(
        div(event.fee, notional)?.unwrap_or(Decimal::ZERO),
        Decimal::from(10_000),
    )?;
    Ok(Some(bps))
}

fn fee_tolerance(event: &AuditEvent) -> Decimal {
    // The effective fee can differ by a few micro-basis-points because the
    // notional is rounded to the venue quantity grid.
    let _ = event;
    Decimal::new(1, 1)
}

fn exceeds(actual: Decimal, configured: Decimal, tolerance: Decimal) -> bool {
    actual > add(configured, tolerance).unwrap_or(configured)
}

struct ExitCheck {
    event_id: String,
    reason: String,
    source: String,
    path_consistent: Option<bool>,
    path_evidence: String,
    issues: Vec<String>,
    contradictions: Vec<String>,
}

fn check_exit(event: &AuditEvent, entry: &AuditEvent, candles: &[AuditCandle]) -> ExitCheck {
    let reason = reason_name(&event.reason);
    let source = match event.exit_price_source.as_deref() {
        Some(value) => value.to_string(),
        None => "missing".to_string(),
    };
    let mut issues = Vec::new();
    let mut contradictions = Vec::new();
    match event.exit_price_source.as_deref() {
        None => issues.push("missing_exit_price_source".to_string()),
        Some(value) if value.eq_ignore_ascii_case("unknown") => {
            issues.push("unknown_exit_price_source".to_string())
        }
        Some(value)
            if value.eq_ignore_ascii_case("trade_ohlc") && event.trigger_candle.is_none() =>
        {
            issues.push("missing_trigger_candle".to_string())
        }
        _ => {}
    }
    if event.candle_unavailable {
        issues.push("candle_unavailable".to_string());
    }
    if event.funding_unavailable {
        issues.push("funding_unavailable".to_string());
    }
    let stop = if event.stop > Decimal::ZERO {
        event.stop
    } else {
        entry.stop
    };
    let target = event.target.or(entry.target);
    let evidence = event
        .trigger_candle
        .as_ref()
        .or_else(|| candle_containing(candles, event));
    let mut path_consistent = None;
    let mut path_evidence = "not_applicable".to_string();
    if reason == "STOP" {
        let Some(candle) = evidence else {
            issues.push("missing_price_path_evidence".to_string());
            path_evidence = "missing_candle".to_string();
            return ExitCheck {
                event_id: event.event_id.clone(),
                reason,
                source,
                path_consistent,
                path_evidence,
                issues,
                contradictions,
            };
        };
        let long = entry.direction.eq_ignore_ascii_case("LONG");
        let touched = if long {
            candle.low <= stop
        } else {
            candle.high >= stop
        };
        path_consistent = Some(touched);
        path_evidence = format!(
            "candle {} low={} high={} stop={}",
            candle.open_time, candle.low, candle.high, stop
        );
        if !touched {
            contradictions.push(format!(
                "STOP exit {} is inconsistent with candle range",
                event.event_id
            ));
        }
    } else if reason == "TARGET" {
        let Some(target) = target else {
            issues.push("missing_target".to_string());
            path_evidence = "missing_target".to_string();
            return ExitCheck {
                event_id: event.event_id.clone(),
                reason,
                source,
                path_consistent,
                path_evidence,
                issues,
                contradictions,
            };
        };
        let Some(candle) = evidence else {
            issues.push("missing_price_path_evidence".to_string());
            path_evidence = "missing_candle".to_string();
            return ExitCheck {
                event_id: event.event_id.clone(),
                reason,
                source,
                path_consistent,
                path_evidence,
                issues,
                contradictions,
            };
        };
        let long = entry.direction.eq_ignore_ascii_case("LONG");
        let touched = if long {
            candle.high >= target
        } else {
            candle.low <= target
        };
        path_consistent = Some(touched);
        path_evidence = format!(
            "candle {} low={} high={} target={}",
            candle.open_time, candle.low, candle.high, target
        );
        if !touched {
            contradictions.push(format!(
                "TARGET exit {} is inconsistent with candle range",
                event.event_id
            ));
        }
    }
    ExitCheck {
        event_id: event.event_id.clone(),
        reason,
        source,
        path_consistent,
        path_evidence,
        issues,
        contradictions,
    }
}

struct TradeResult {
    value: Value,
    closed: bool,
    net_pnl: Option<Decimal>,
    r: Option<Decimal>,
    trade_id: String,
    exit_reason: Option<String>,
    budget: Option<Decimal>,
    loss: Option<Decimal>,
    funding: Decimal,
    fees: Decimal,
    exit_checks: Vec<ExitCheck>,
    entry_within_slippage: Option<bool>,
}

fn trade_dossier(
    input: &AuditInput,
    trade_id: &str,
    events: &[AuditEvent],
) -> Result<Option<TradeResult>, String> {
    let mut trade_events: Vec<&AuditEvent> = events
        .iter()
        .filter(|event| event.trade_id == trade_id)
        .collect();
    trade_events.sort_by_key(|event| (event.timestamp, event.event_id.as_str()));
    let Some(entry) = trade_events
        .iter()
        .copied()
        .find(|event| event.kind.eq_ignore_ascii_case("OPEN"))
    else {
        return Ok(None);
    };
    let direction = trade_direction(&entry.direction);
    let initial_risk = match direction {
        Some(_) => mul(sub(entry.price, entry.stop)?.abs(), entry.quantity)?,
        None => Decimal::ZERO,
    };
    let closed_event = trade_events
        .iter()
        .copied()
        .rev()
        .find(|event| event.kind.eq_ignore_ascii_case("CLOSE"));
    let closed = closed_event.is_some();
    let mut exits: Vec<&AuditEvent> = trade_events
        .iter()
        .copied()
        .filter(|event| !event.kind.eq_ignore_ascii_case("OPEN"))
        .collect();
    exits.sort_by_key(|event| (event.timestamp, event.event_id.as_str()));
    let mut gross_realized = Decimal::ZERO;
    let mut exit_fees = Decimal::ZERO;
    let mut funding = Decimal::ZERO;
    let mut realized_sum = Decimal::ZERO;
    let mut all_realized = true;
    for exit in &exits {
        if let (Some(direction), Some(_)) = (direction, exit.realized_pnl) {
            let gross =
                gross_pnl(direction, entry.price, exit.price, exit.quantity).map_err(|e| e.0)?;
            gross_realized = add(gross_realized, gross)?;
        }
        if let Some(realized) = exit.realized_pnl {
            realized_sum = add(realized_sum, realized)?;
        } else {
            all_realized = false;
        }
        exit_fees = add(exit_fees, exit.fee)?;
        let exit_funding = exit.funding.unwrap_or(Decimal::ZERO);
        funding = add(funding, exit_funding)?;
    }
    let fees = add(entry.fee, exit_fees)?;
    let net_pnl = if (closed && all_realized) || (!closed && realized_sum != Decimal::ZERO) {
        Some(realized_sum)
    } else {
        None
    };
    let r = match (net_pnl, initial_risk > Decimal::ZERO) {
        (Some(net), true) => {
            if closed {
                div(net, initial_risk)?
            } else {
                None
            }
        }
        _ => None,
    };
    let mut exit_checks = Vec::new();
    for exit in &exits {
        exit_checks.push(check_exit(exit, entry, &input.candles));
    }
    let exit_reason = exits
        .last()
        .map(|event| reason_name(&event.reason))
        .or_else(|| closed_event.map(|event| reason_name(&event.reason)));

    // Match the intent by trade id; the journal is authoritative for fills.
    let intent = input
        .intents
        .iter()
        .find(|intent| intent.trade_id == trade_id)
        .or_else(|| {
            input
                .intents
                .iter()
                .find(|intent| intent.signal_id == entry.trade_id)
        });
    let budget = input
        .approved_budgets
        .get(trade_id)
        .copied()
        .or_else(|| intent.and_then(|intent| intent.approved_trade_budget));
    let loss = match net_pnl {
        Some(net) if net < Decimal::ZERO => Some(sub(Decimal::ZERO, net)?),
        Some(_) => Some(Decimal::ZERO),
        None => None,
    };
    let slippage = entry_slippage_bps(entry)?;
    let entry_within_slippage = match (slippage, input.config.slippage_bps) {
        (Some(actual), Some(configured)) => {
            Some(!exceeds(actual, configured, fee_tolerance(entry)))
        }
        _ => None,
    };
    let planned = intent.map(|intent| {
        json!({
            "intent_id": intent.intent_id,
            "signal_id": intent.signal_id,
            "price": dec_text(intent.price),
            "quantity": dec_text(intent.quantity),
            "stop": dec_text(intent.stop),
            "target": opt_dec(intent.target),
            "approved_trade_budget": opt_dec(intent.approved_trade_budget),
            "state": intent.state,
            "filled_price": opt_dec(intent.filled_price),
            "filled_quantity": opt_dec(intent.filled_quantity),
            "filled_fee": opt_dec(intent.filled_fee),
        })
    });
    let exit_json: Vec<Value> = exits
        .iter()
        .map(|exit| {
            json!({
                "event_id": exit.event_id,
                "timestamp": exit.timestamp,
                "type": exit.kind,
                "price": dec_text(exit.price),
                "quantity": dec_text(exit.quantity),
                "fee": dec_text(exit.fee),
                "realized_pnl": opt_dec(exit.realized_pnl),
                "funding": opt_dec(exit.funding),
                "reason": reason_name(&exit.reason),
                "exit_price_source": exit.exit_price_source,
                "exit_evidence": exit.exit_evidence,
                "has_trigger_candle": exit.trigger_candle.is_some(),
                "funding_unavailable": exit.funding_unavailable,
                "candle_unavailable": exit.candle_unavailable,
            })
        })
        .collect();
    let exit_checks_json: Vec<Value> = exit_checks
        .iter()
        .map(|check| {
            json!({
                "event_id": check.event_id,
                "reason": check.reason,
                "exit_price_source": check.source,
                "path_consistent": check.path_consistent,
                "path_evidence": check.path_evidence,
                "issues": check.issues,
                "contradictions": check.contradictions,
            })
        })
        .collect();
    let mut trade = serde_json::Map::new();
    trade.insert("trade_id".into(), json!(trade_id));
    trade.insert("market".into(), json!(entry.market));
    trade.insert("direction".into(), json!(entry.direction));
    trade.insert("opened_at".into(), json!(entry.timestamp));
    trade.insert(
        "closed_at".into(),
        json!(closed_event.map(|event| event.timestamp)),
    );
    trade.insert(
        "entry".into(),
        json!({
            "event_id": entry.event_id,
            "price": dec_text(entry.price),
            "quantity": dec_text(entry.quantity),
            "stop": dec_text(entry.stop),
            "target": opt_dec(entry.target),
            "fee": dec_text(entry.fee),
            "quote_bid": dec_text(entry.bid),
            "quote_ask": dec_text(entry.ask),
            "quote_timestamp": entry.quote_timestamp,
            "slippage_price": dec_text(entry.slippage),
            "slippage_bps": opt_dec(slippage),
            "slippage_within_assumption": entry_within_slippage,
            "signal_candle_time": entry.signal_candle_time,
        }),
    );
    trade.insert("planned".into(), planned.unwrap_or(Value::Null));
    trade.insert("approved_trade_budget".into(), opt_dec(budget));
    trade.insert("exits".into(), Value::Array(exit_json));
    trade.insert("exit_checks".into(), Value::Array(exit_checks_json));
    trade.insert("exit_reason".into(), json!(exit_reason));
    trade.insert("closed".into(), json!(closed));
    trade.insert("funding".into(), dec_text(funding));
    trade.insert("fees".into(), dec_text(fees));
    trade.insert("gross_realized".into(), dec_text(gross_realized));
    trade.insert("net_pnl".into(), opt_dec(net_pnl));
    trade.insert("initial_risk".into(), dec_text(initial_risk));
    trade.insert("r".into(), opt_dec(r));
    trade.insert(
        "result".into(),
        json!({
            "status": if closed { "closed" } else { "open" },
            "exit_reason": exit_reason,
            "net_pnl": opt_dec(net_pnl),
            "r": opt_dec(r),
            "budget": opt_dec(budget),
            "loss": opt_dec(loss),
        }),
    );
    Ok(Some(TradeResult {
        value: Value::Object(trade),
        closed,
        net_pnl,
        r,
        trade_id: trade_id.to_string(),
        exit_reason,
        budget,
        loss,
        funding,
        fees,
        exit_checks,
        entry_within_slippage,
    }))
}

fn settlement_balance(
    events: &[AuditEvent],
    allocations: &[AuditAllocation],
    seed: Option<Decimal>,
    at_ms: i64,
) -> Option<Decimal> {
    let mut epochs = allocations.to_vec();
    epochs.sort_by_key(|epoch| epoch.effective_from);
    let initial = epochs
        .iter()
        .find(|epoch| epoch.effective_from == 0)
        .map(|epoch| epoch.starting_balance_usd)
        .or(seed)?;
    let mut state = initial;
    let mut next = epochs
        .iter()
        .position(|epoch| epoch.effective_from == 0)
        .map(|index| index + 1)
        .unwrap_or(0);
    let mut ordered: Vec<&AuditEvent> = events
        .iter()
        .filter(|event| event.timestamp < at_ms)
        .collect();
    ordered.sort_by_key(|event| (event.timestamp, event.event_id.as_str()));
    for event in ordered {
        while let Some(epoch) = epochs.get(next) {
            if epoch.effective_from > event.timestamp {
                break;
            }
            next += 1;
        }
        state = event.balance;
    }
    while let Some(epoch) = epochs.get(next) {
        if epoch.effective_from > at_ms {
            break;
        }
        state = epoch.starting_balance_usd;
        next += 1;
    }
    Some(state)
}

fn open_position_at(
    trades: &BTreeMap<String, Vec<AuditEvent>>,
    at_ms: i64,
) -> Result<Option<(AuditEvent, Decimal)>, String> {
    for events in trades.values() {
        let refs: Vec<&AuditEvent> = events.iter().collect();
        if let Some(entry) = is_open_position(&refs, at_ms) {
            let remaining = remaining_quantity(&refs, entry, at_ms)?;
            if remaining > Decimal::ZERO {
                return Ok(Some((entry.clone(), remaining)));
            }
        }
    }
    Ok(None)
}

fn unrealized(
    position: Option<(AuditEvent, Decimal)>,
    mark: Option<Decimal>,
) -> Result<Option<Decimal>, String> {
    let Some((entry, quantity)) = position else {
        return Ok(Some(Decimal::ZERO));
    };
    let Some(mark) = mark else {
        return Ok(None);
    };
    let Some(direction) = trade_direction(&entry.direction) else {
        return Ok(None);
    };
    gross_pnl(direction, entry.price, mark, quantity)
        .map(Some)
        .map_err(|e| e.0)
}

fn description_text(description: &Value) -> String {
    let mut text = String::new();
    for key in ["execution", "summary", "details"] {
        if let Some(value) = description.get(key).and_then(Value::as_str) {
            let _ = writeln!(text, "{}", value.to_ascii_lowercase());
        }
    }
    text
}

#[allow(clippy::too_many_arguments)]
fn check_json(
    id: &str,
    name: &str,
    applicable: bool,
    state: &str,
    evaluated: usize,
    required: usize,
    thresholds: Value,
    evidence: Vec<Value>,
    reason: Option<String>,
) -> Value {
    json!({
        "id": id,
        "name": name,
        "applicable": applicable,
        "state": state,
        "coverage": {
            "evaluated": evaluated,
            "required": required,
            "complete": state == "pass" || state == "warn" || state == "fail",
        },
        "thresholds": thresholds,
        "evidence": evidence,
        "reason": reason,
    })
}

fn not_evaluable_check(id: &str, name: &str, reason: &str) -> Value {
    check_json(
        id,
        name,
        true,
        "not_evaluable",
        0,
        0,
        json!({}),
        Vec::new(),
        Some(reason.to_string()),
    )
}

fn verdict(checks: &[Value]) -> Value {
    let mut failing = Vec::new();
    let mut not_evaluable = Vec::new();
    let mut warnings = Vec::new();
    for check in checks {
        if check.get("applicable").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        let id = check.get("id").and_then(Value::as_str).unwrap_or("?");
        match check.get("state").and_then(Value::as_str).unwrap_or("") {
            "fail" => failing.push(id),
            "warn" => warnings.push(id),
            "not_evaluable" => not_evaluable.push(id),
            _ => {}
        }
    }
    let (status, reasons) = if !failing.is_empty() {
        (
            "non_conforme",
            vec![format!("failed checks: {}", failing.join(", "))],
        )
    } else if !not_evaluable.is_empty() {
        (
            "non_determinabile",
            vec![format!(
                "not evaluable checks: {}",
                not_evaluable.join(", ")
            )],
        )
    } else if !warnings.is_empty() {
        ("conforme_con_rilievi", vec![])
    } else {
        ("conforme", vec![])
    };
    json!({
        "status": status,
        "reasons": reasons,
        "failing": failing,
        "not_evaluable": not_evaluable,
        "warnings": warnings,
    })
}

/// Build the deterministic `daily-audit/v1` bundle.
pub fn build_bundle(input: &AuditInput) -> Result<Value, String> {
    if input.bot.is_empty()
        || input.window_from < 0
        || input.window_to <= input.window_from
        || input.network.is_empty()
        || input.mode.is_empty()
    {
        return Err(error("invalid audit scope or window"));
    }
    let mut events = input.events.clone();
    events.sort_by_key(|event| (event.timestamp, event.event_id.clone()));
    let mut duplicate_ids = BTreeSet::new();
    let mut seen_ids = BTreeSet::new();
    for event in &events {
        if !seen_ids.insert(event.event_id.as_str()) {
            duplicate_ids.insert(event.event_id.as_str());
        }
    }
    let mut trades_map: BTreeMap<String, Vec<AuditEvent>> = BTreeMap::new();
    for event in &events {
        trades_map
            .entry(event.trade_id.clone())
            .or_default()
            .push(event.clone());
    }
    let window_events: Vec<&AuditEvent> = events
        .iter()
        .filter(|event| event.timestamp >= input.window_from && event.timestamp < input.window_to)
        .collect();
    let mut dossier_ids = BTreeSet::new();
    for event in &window_events {
        dossier_ids.insert(event.trade_id.as_str());
    }
    for (trade_id, trade_events) in &trades_map {
        let refs: Vec<&AuditEvent> = trade_events.iter().collect();
        if is_open_position(&refs, input.window_from).is_some()
            || is_open_position(&refs, input.window_to).is_some()
        {
            dossier_ids.insert(trade_id.as_str());
        }
    }
    let mut dossiers = Vec::new();
    let mut trade_results = Vec::new();
    for trade_id in dossier_ids {
        if let Some(result) = trade_dossier(input, trade_id, &events)? {
            dossiers.push(result.value.clone());
            trade_results.push(result);
        }
    }
    let _ = &trades_map;

    // Overview accounting.
    let mut realized_gross = Decimal::ZERO;
    let mut fees = Decimal::ZERO;
    let mut funding = Decimal::ZERO;
    let mut net_realized = Decimal::ZERO;
    let mut entries = 0_usize;
    let mut exit_events = Vec::new();
    for event in &window_events {
        fees = add(fees, event.fee)?;
        funding = add(funding, event.funding.unwrap_or(Decimal::ZERO))?;
        if event.kind.eq_ignore_ascii_case("OPEN") {
            entries += 1;
        } else {
            exit_events.push(*event);
            if let Some(realized) = event.realized_pnl {
                net_realized = add(net_realized, realized)?;
            }
            let entry = trades_map.get(&event.trade_id).and_then(|events| {
                events
                    .iter()
                    .find(|candidate| candidate.kind.eq_ignore_ascii_case("OPEN"))
            });
            if let (Some(entry), Some(direction)) = (entry, trade_direction(&event.direction)) {
                realized_gross = add(
                    realized_gross,
                    gross_pnl(direction, entry.price, event.price, event.quantity)
                        .map_err(|e| e.0)?,
                )?;
            }
        }
    }
    let opening_balance = settlement_balance(
        &events,
        &input.allocations,
        input.seed_capital.or(input.config.paper_capital_usd),
        input.window_from,
    );
    let closing_balance = settlement_balance(
        &events,
        &input.allocations,
        input.seed_capital.or(input.config.paper_capital_usd),
        input.window_to,
    );
    let market = input
        .market
        .clone()
        .or_else(|| events.first().map(|event| event.market.clone()));
    let opening_position = open_position_at(&trades_map, input.window_from)?;
    let closing_position = open_position_at(&trades_map, input.window_to)?;
    let opening_mark = market
        .as_deref()
        .and_then(|market| mark_price(&input.candles, market, input.window_from));
    let closing_mark = market
        .as_deref()
        .and_then(|market| mark_price(&input.candles, market, input.window_to));
    let opening_unrealized = unrealized(opening_position.clone(), opening_mark)?;
    let closing_unrealized = unrealized(closing_position.clone(), closing_mark)?;
    let opening_equity = matching_add(opening_balance, opening_unrealized)?;
    let closing_equity = matching_add(closing_balance, closing_unrealized)?;
    let closed_in_window: Vec<&TradeResult> = trade_results
        .iter()
        .filter(|trade| {
            trade.closed
                && trade
                    .value
                    .get("closed_at")
                    .and_then(Value::as_i64)
                    .is_some_and(|closed_at| {
                        closed_at >= input.window_from && closed_at < input.window_to
                    })
        })
        .collect();
    let wins = closed_in_window
        .iter()
        .filter(|trade| trade.net_pnl.is_some_and(|net| net > Decimal::ZERO))
        .count();
    let losses = closed_in_window
        .iter()
        .filter(|trade| trade.net_pnl.is_some_and(|net| net < Decimal::ZERO))
        .count();
    let r_values: Vec<Decimal> = closed_in_window
        .iter()
        .filter_map(|trade| trade.r)
        .collect();
    let mean_r = match r_values.len() {
        0 => None,
        count => div(
            r_values.iter().copied().try_fold(Decimal::ZERO, add)?,
            Decimal::from(count as u64),
        )?,
    };
    let daily_limit = match (opening_equity, input.config.max_daily_loss) {
        (Some(equity), Some(fraction)) => Some(mul(equity, fraction)?),
        _ => None,
    };
    let day_pnl = match (opening_equity, closing_equity) {
        (Some(opening), Some(closing)) => Some(sub(closing, opening)?),
        _ => None,
    };
    let daily_used = match (daily_limit, day_pnl) {
        (Some(limit), Some(pnl)) if limit > Decimal::ZERO => {
            let loss = if pnl < Decimal::ZERO {
                sub(Decimal::ZERO, pnl)?
            } else {
                Decimal::ZERO
            };
            Some(loss)
        }
        _ => None,
    };
    let daily_fraction = match (daily_used, daily_limit) {
        (Some(used), Some(limit)) => div(used, limit)?,
        _ => None,
    };

    // Check C08: exit provenance and price-path coherence.
    let mut c08_warnings = Vec::new();
    let mut c08_failures = Vec::new();
    let mut c08_evidence = Vec::new();
    let mut exits_required = 0_usize;
    let mut exits_evaluated = 0_usize;
    let mut missing_path_candles = 0_usize;
    for trade in &trade_results {
        for check in &trade.exit_checks {
            exits_required += 1;
            if check.source != "missing" && check.source != "unknown" {
                exits_evaluated += 1;
            }
            for issue in &check.issues {
                if issue == "missing_price_path_evidence" || issue == "missing_candle" {
                    missing_path_candles += 1;
                }
                c08_warnings.push(format!("{}: {}", check.event_id, issue));
            }
            for contradiction in &check.contradictions {
                c08_failures.push(contradiction.clone());
            }
            if !check.issues.is_empty() || !check.contradictions.is_empty() {
                c08_evidence.push(json!({
                    "event_id": check.event_id,
                    "reason": check.reason,
                    "exit_price_source": check.source,
                    "path_consistent": check.path_consistent,
                    "path_evidence": check.path_evidence,
                    "issues": check.issues,
                    "contradictions": check.contradictions,
                }));
            }
        }
    }
    let c08_state = if !c08_failures.is_empty() {
        "fail"
    } else if !c08_warnings.is_empty() {
        "warn"
    } else {
        "pass"
    };
    let c08 = check_json(
        "C08",
        "Exit coherence",
        true,
        c08_state,
        exits_evaluated,
        exits_required,
        json!({
            "requires_exit_price_source": true,
            "requires_trigger_candle_for": "trade_ohlc",
        }),
        c08_evidence,
        if c08_failures.is_empty() {
            None
        } else {
            Some(c08_failures.join("; "))
        },
    );

    // Check C10: slippage and fee assumptions.
    let mut c10_evidence = Vec::new();
    let mut c10_deviations = 0_usize;
    let mut c10_checked = 0_usize;
    let mut c10_required = 0_usize;
    let mut fee_checked = 0_usize;
    let mut fee_deviations = 0_usize;
    for event in &window_events {
        if event.kind.eq_ignore_ascii_case("OPEN") {
            c10_required += 1;
            match (entry_slippage_bps(event)?, input.config.slippage_bps) {
                (Some(actual), Some(configured)) => {
                    c10_checked += 1;
                    if exceeds(actual, configured, fee_tolerance(event)) {
                        c10_deviations += 1;
                        c10_evidence.push(json!({
                            "event_id": event.event_id,
                            "check": "entry_slippage",
                            "actual_bps": dec_text(actual),
                            "assumed_bps": dec_text(configured),
                        }));
                    }
                }
                (Some(_), None) => {}
                _ => c10_evidence.push(json!({
                    "event_id": event.event_id,
                    "check": "entry_slippage",
                    "issue": "missing_quote_or_price",
                })),
            }
        }
        if let (Some(actual), Some(configured)) = (fee_bps(event)?, input.config.fee_bps) {
            fee_checked += 1;
            if exceeds(actual, configured, fee_tolerance(event)) {
                fee_deviations += 1;
                c10_evidence.push(json!({
                    "event_id": event.event_id,
                    "check": "fee",
                    "actual_bps": dec_text(actual),
                    "assumed_bps": dec_text(configured),
                }));
            }
        }
    }
    let c10_assumptions_available =
        input.config.slippage_bps.is_some() || input.config.fee_bps.is_some();
    let c10_state = if !c10_assumptions_available {
        "not_evaluable"
    } else if c10_deviations > 0 || fee_deviations > 0 {
        "warn"
    } else if input.config.slippage_bps.is_some() && c10_checked < c10_required
        || input.config.fee_bps.is_some() && fee_checked < window_events.len()
    {
        "not_evaluable"
    } else {
        "pass"
    };
    let c10_reason = if !c10_assumptions_available {
        Some("cost assumptions unavailable in bot configuration".to_string())
    } else if c10_state == "not_evaluable" {
        Some("some events lack the fields needed to compare costs".to_string())
    } else {
        None
    };
    let c10 = check_json(
        "C10",
        "Cost assumptions",
        true,
        c10_state,
        c10_checked.max(fee_checked),
        c10_required.max(window_events.len()),
        json!({
            "fee_bps": opt_dec(input.config.fee_bps),
            "slippage_bps": opt_dec(input.config.slippage_bps),
        }),
        c10_evidence,
        c10_reason,
    );

    // Check C14: mode consistency across records, settings and description.
    let mut c14_conflicts = Vec::new();
    let mut c14_sources = Vec::new();
    let effective_mode = normalized_mode(&input.mode);
    let effective_network = normalized_network(&input.network);
    let mut record_sources: Vec<(String, String, String)> = Vec::new();
    for event in &events {
        record_sources.push((
            format!("journal:{}", event.event_id),
            event.mode.clone(),
            event.network.clone(),
        ));
    }
    for intent in &input.intents {
        record_sources.push((
            format!("intent:{}", intent.intent_id),
            intent.mode.clone(),
            intent.network.clone(),
        ));
    }
    for (source, mode) in &input.mode_sources {
        record_sources.push((source.clone(), mode.clone(), input.network.clone()));
    }
    if let Some(description) = &input.config.description {
        let text = description_text(description);
        let execution = input
            .config
            .description_execution
            .clone()
            .or_else(|| {
                description
                    .get("execution")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default()
            .to_ascii_lowercase();
        c14_sources.push(json!({
            "source": "description",
            "execution": execution,
            "market": description.get("market").cloned().unwrap_or(Value::Null),
            "network": description.get("network").cloned().unwrap_or(Value::Null),
        }));
        if effective_mode == "paper"
            && (text.contains("hyperliquid orders")
                || text.contains("submits protected ioc orders"))
        {
            c14_conflicts.push(json!({
                "source": "description",
                "expected_mode": effective_mode,
                "detail": "paper description claims exchange orders",
            }));
        }
        if effective_mode == "exchange" && text.contains("no orders are sent") {
            c14_conflicts.push(json!({
                "source": "description",
                "expected_mode": effective_mode,
                "detail": "exchange description claims no orders are sent",
            }));
        }
        if let Some(description_network) = description.get("network").and_then(Value::as_str) {
            let described_network = if description_network.to_ascii_lowercase().contains("testnet")
            {
                "testnet".to_string()
            } else if description_network.to_ascii_lowercase().contains("mainnet") {
                "mainnet".to_string()
            } else {
                description_network.to_ascii_lowercase()
            };
            if described_network != effective_network {
                c14_conflicts.push(json!({
                    "source": "description",
                    "expected_network": effective_network,
                    "actual_network": described_network,
                }));
            }
        }
    }
    for (source, mode, network) in record_sources {
        let normalized = normalized_mode(&mode);
        let normalized_network = normalized_network(&network);
        c14_sources.push(json!({"source": source, "mode": normalized}));
        if normalized != effective_mode {
            c14_conflicts.push(json!({
                "source": source,
                "expected_mode": effective_mode,
                "actual_mode": normalized,
            }));
        }
        if !network.is_empty() && normalized_network != effective_network {
            c14_conflicts.push(json!({
                "source": source,
                "expected_network": effective_network,
                "actual_network": normalized_network,
            }));
        }
    }
    let c14_state = if !c14_conflicts.is_empty() {
        "fail"
    } else if input.config.description.is_none() {
        "not_evaluable"
    } else {
        "pass"
    };
    let c14 = check_json(
        "C14",
        "Mode consistency",
        true,
        c14_state,
        1,
        1,
        json!({"expected_mode": effective_mode, "expected_network": effective_network}),
        if c14_conflicts.is_empty() {
            c14_sources
        } else {
            c14_conflicts
        },
        if c14_state == "not_evaluable" {
            Some("bot description unavailable".to_string())
        } else {
            None
        },
    );

    // Check C15: approved budget per trade.
    let mut c15_evidence = Vec::new();
    let mut c15_failures = 0_usize;
    let mut c15_checked = 0_usize;
    let mut c15_required = 0_usize;
    for trade in &trade_results {
        if !trade.closed {
            continue;
        }
        c15_required += 1;
        let (Some(budget), Some(loss), Some(net)) = (trade.budget, trade.loss, trade.net_pnl)
        else {
            c15_evidence.push(json!({
                "trade_id": trade.trade_id,
                "issue": "missing_budget_or_result",
            }));
            continue;
        };
        c15_checked += 1;
        if loss > budget {
            c15_failures += 1;
            let mut causes = Vec::new();
            if trade.funding > Decimal::ZERO {
                causes.push("funding");
            }
            if trade.entry_within_slippage.is_some_and(|within| !within) {
                causes.push("entry_slippage");
            }
            if let Some(last) = trade.exit_reason.as_deref() {
                if last == "STOP" {
                    causes.push("stop_or_gap");
                }
            }
            if causes.is_empty() {
                causes.push("slippage_or_fees");
            }
            c15_evidence.push(json!({
                "trade_id": trade.trade_id,
                "budget": dec_text(budget),
                "loss": dec_text(loss),
                "net_pnl": dec_text(net),
                "funding": dec_text(trade.funding),
                "fees": dec_text(trade.fees),
                "causes": causes,
            }));
        }
    }
    let c15_state = if c15_failures > 0 {
        "fail"
    } else if c15_required == 0 {
        "pass"
    } else if c15_checked < c15_required {
        "not_evaluable"
    } else {
        "pass"
    };
    let c15 = check_json(
        "C15",
        "Trade risk budget",
        true,
        c15_state,
        c15_checked,
        c15_required,
        json!({"rule": "loss <= approved_trade_budget"}),
        c15_evidence,
        if c15_state == "not_evaluable" {
            Some("approved trade budget unavailable for one or more closed trades".to_string())
        } else {
            None
        },
    );

    let mut tracking = tracking::analyze(input, &mut dossiers)?;
    let (mut checks, conformance) = replay::analyze(input, tracking.complete);
    checks.extend([
        c08,
        if effective_mode == "paper" {
            check_json(
                "C09",
                "End-of-day venue reconciliation",
                false,
                "not_applicable",
                0,
                0,
                json!({}),
                Vec::new(),
                Some("exchange-only check; excluded in paper mode".to_string()),
            )
        } else {
            reconciliation::check(input)?
        },
        c10,
        c14,
        c15,
    ]);
    checks.append(&mut tracking.checks);
    checks.sort_by_key(|v| {
        v.get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    });
    let verdict_value = verdict(&checks);

    let mut sources_json = serde_json::Map::new();
    for (name, source) in &input.sources {
        sources_json.insert(
            name.clone(),
            json!({
                "read": source.read,
                "count": source.count,
                "detail": source.detail,
            }),
        );
    }
    let missing_exit_sources = events
        .iter()
        .filter(|event| {
            !event.kind.eq_ignore_ascii_case("OPEN")
                && event
                    .exit_price_source
                    .as_deref()
                    .is_none_or(|value| value.eq_ignore_ascii_case("unknown"))
        })
        .count();

    let completeness = json!({
        "sources": Value::Object(sources_json),
        "journal_events_total": events.len(),
        "journal_events_in_window": window_events.len(),
        "journal_duplicate_ids": duplicate_ids.into_iter().collect::<Vec<_>>(),
        "seq_range":tracking.seq_range,
        "audit_log": tracking.log,
        "gaps": tracking.log.get("gaps"),
        "candle_gaps":tracking.operations.get("candle_gaps"),
        "missing_exit_provenance": missing_exit_sources,
        "missing_candles": missing_path_candles,
        "risk_state_present": input.risk_state_present,
        "safety_state_present": input.safety_state_present,
        "tracking_started": !input.audit_log.is_empty(),
    });

    let overview = json!({
        "opening_balance": opt_dec(opening_balance),
        "closing_balance": opt_dec(closing_balance),
        "opening_equity": opt_dec(opening_equity),
        "closing_equity": opt_dec(closing_equity),
        "realized_gross": dec_text(realized_gross),
        "realized_pnl": dec_text(net_realized),
        "fees": dec_text(fees),
        "funding": dec_text(funding),
        "unrealized_pnl": opt_dec(closing_unrealized),
        "day_pnl": opt_dec(day_pnl),
        "trades": {
            "opened": entries,
            "closed": closed_in_window.len(),
            "wins": wins,
            "losses": losses,
            "mean_r": opt_dec(mean_r),
            "total": trade_results.len(),
        },
        "signals": {"generated":tracking.signals.get("generated"),"executed":entries,"blocked":tracking.signals.get("blocked"),"blocked_by_reason":tracking.signals.get("blocked_by_reason"),"complete":tracking.signals.get("complete")},
        "daily_loss_limit": opt_dec(daily_limit),
        "daily_loss_used": opt_dec(daily_used),
        "daily_loss_fraction_used": opt_dec(daily_fraction),
        "max_daily_trades": input.config.max_daily_trades,
        "readiness": tracking.readiness,
        "exit_events": exit_events.len(),
    });

    let config = json!({
        "active": {
            "market": market,
            "network": input.network,
            "mode": input.mode,
            "fee_bps": opt_dec(input.config.fee_bps),
            "slippage_bps": opt_dec(input.config.slippage_bps),
            "exit_slippage_bps": opt_dec(input.config.exit_slippage_bps),
            "max_daily_loss": opt_dec(input.config.max_daily_loss),
            "max_daily_trades": input.config.max_daily_trades,
            "paper_capital_usd": opt_dec(input.config.paper_capital_usd),
            "description_execution": input.config.description_execution,
            "description": input.config.description,
        },
        "changes": tracking.changes,
        "binary_version": input.config.binary_version,
        "policy_version": input.config.policy_version,

    });

    Ok(json!({
        "schema": "daily-audit/v1",
        "generated_at_ms": input.generated_at_ms,
        "bot": input.bot,
        "network": input.network,
        "mode": input.mode,
        "market": market,
        "calendar_day_utc": input.day_label,
        "window": {
            "from": input.window_from,
            "to": input.window_to,
            "semantics": "[from, to)",
        },
        "verdict": verdict_value,
        "completeness": completeness,
        "overview": overview,
        "checks": checks,
        "conformance": conformance,
        "trades": dossiers,
        "missed": missed::analyze(input),
        "operations": tracking.operations,
        "config": config,
        "history": {
            "available": false,
            "reason": "no history directory supplied",
        },
    }))
}

fn matching_add(a: Option<Decimal>, b: Option<Decimal>) -> Result<Option<Decimal>, String> {
    match (a, b) {
        (Some(a), Some(b)) => add(a, b).map(Some),
        _ => Ok(None),
    }
}

/// Render a compact human-readable summary that does not require an agent.
pub fn render_summary(bundle: &Value) -> Result<String, String> {
    let text = |value: Option<&Value>| -> String {
        match value {
            Some(Value::String(value)) => value.clone(),
            Some(Value::Null) | None => "n/a".to_string(),
            Some(other) => other.to_string(),
        }
    };
    let mut out = String::new();
    let bot = text(bundle.get("bot"));
    let day = text(bundle.get("calendar_day_utc"));
    let network = text(bundle.get("network"));
    let mode = text(bundle.get("mode"));
    let market = text(bundle.get("market"));
    let verdict = text(bundle.get("verdict").and_then(|value| value.get("status")));
    let _ = writeln!(out, "# Audit summary — {bot} — {day}");
    let _ = writeln!(out);
    let _ = writeln!(out, "- Verdict: **{verdict}**");
    let _ = writeln!(out, "- Scope: {network} / {mode} / {market}");
    if let Some(window) = bundle.get("window") {
        let from = text(window.get("from"));
        let to = text(window.get("to"));
        let _ = writeln!(out, "- Window: [{from}, {to}) UTC");
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## Completeness");
    let completeness = bundle.get("completeness");
    let _ = writeln!(
        out,
        "- Journal events: {} total, {} in window",
        text(completeness.and_then(|value| value.get("journal_events_total"))),
        text(completeness.and_then(|value| value.get("journal_events_in_window"))),
    );
    let _ = writeln!(
        out,
        "- Missing exit provenance: {}; missing candles: {}",
        text(completeness.and_then(|value| value.get("missing_exit_provenance"))),
        text(completeness.and_then(|value| value.get("missing_candles"))),
    );
    if let Some(gaps) = completeness
        .and_then(|c| c.get("gaps"))
        .and_then(Value::as_array)
    {
        for gap in gaps {
            let _ = writeln!(
                out,
                "- Audit gap from {} to {} UTC (Unix ms), {} dropped records reported",
                text(gap.get("from_ms")),
                text(gap.get("to_ms")),
                text(gap.get("dropped_records"))
            );
        }
    }
    let _ = writeln!(
        out,
        "- Decision audit log: {}",
        if completeness
            .and_then(|value| value.get("audit_log"))
            .and_then(|value| value.get("available"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            "available"
        } else {
            "not available (limits the verdict)"
        }
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "## Overview");
    let overview = bundle.get("overview");
    for key in [
        "opening_equity",
        "closing_equity",
        "realized_gross",
        "realized_pnl",
        "fees",
        "funding",
        "unrealized_pnl",
    ] {
        let _ = writeln!(
            out,
            "- {key}: {}",
            text(overview.and_then(|value| value.get(key)))
        );
    }
    if let Some(trades) = overview.and_then(|value| value.get("trades")) {
        let _ = writeln!(
            out,
            "- Trades: opened {}, closed {}, wins {}, losses {}, mean R {}",
            text(trades.get("opened")),
            text(trades.get("closed")),
            text(trades.get("wins")),
            text(trades.get("losses")),
            text(trades.get("mean_r")),
        );
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## Operations");
    for (name, path) in [
        ("Ready time (ms)", "/overview/readiness/ready_ms"),
        ("Blocked time (ms)", "/overview/readiness/not_ready_ms"),
        ("Unknown time (ms)", "/overview/readiness/unknown_ms"),
        (
            "Submission to fill p95 (ms)",
            "/operations/latencies/submit_to_fill/p95",
        ),
        (
            "Fill to verification p95 (ms)",
            "/operations/latencies/fill_to_protection/p95",
        ),
    ] {
        let _ = writeln!(out, "- {name}  {}", text(bundle.pointer(path)));
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## Decision replay");
    let _ = writeln!(
        out,
        "| Area | Total | Matching | Divergent | Unavailable | Omitted |"
    );
    let _ = writeln!(out, "| --- | ---: | ---: | ---: | ---: | ---: |");
    for area in ["strategy", "risk"] {
        let result = bundle.get("conformance").and_then(|v| v.get(area));
        let count = |key| text(result.and_then(|v| v.get(key)));
        let _ = writeln!(
            out,
            "| {area} | {} | {} | {} | {} | {} |",
            count("total"),
            count("matching"),
            count("divergent"),
            count("unavailable"),
            count("omitted")
        );
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## Checks");
    let _ = writeln!(out, "| ID | State | Reason |");
    let _ = writeln!(out, "| --- | --- | --- |");
    if let Some(checks) = bundle.get("checks").and_then(Value::as_array) {
        for check in checks {
            let _ = writeln!(
                out,
                "| {} | {} | {} |",
                text(check.get("id")),
                text(check.get("state")),
                text(check.get("reason")),
            );
        }
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## Trades");
    if let Some(trades) = bundle.get("trades").and_then(Value::as_array) {
        for trade in trades {
            let id = text(trade.get("trade_id"));
            let direction = text(trade.get("direction"));
            let reason = text(trade.get("exit_reason"));
            let r = text(trade.get("r"));
            let closed = trade
                .get("closed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let _ = writeln!(
                out,
                "- {id} {direction}: {} ({reason}), R {r}",
                if closed { "closed" } else { "open" }
            );
        }
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## Blocked signals (estimates)");
    if let Some(missed) = bundle.get("missed").and_then(Value::as_array) {
        for row in missed {
            let _ = writeln!(
                out,
                "- Estimate for {} ({}) — {} · gross R {}",
                text(row.get("signal_id")),
                text(row.get("reason")),
                text(
                    row.pointer("/estimate/result/outcome")
                        .or_else(|| row.pointer("/estimate/result/reason"))
                ),
                text(row.pointer("/estimate/result/gross_r"))
            );
        }
    }
    let _ = writeln!(
        out,
        "Estimates use complete candles after the block. Stop takes precedence on a tie. Gross R excludes fees, funding and exit slippage. Estimates do not affect P&L or the verdict."
    );
    let _ = writeln!(out, "\n## Daily history");
    if let Some(history) = bundle.get("history") {
        if let Some(current) = history.get("current") {
            let _=writeln!(out,"| UTC day | P&L | Mean entry slippage (bps) | Blocks by reason | Incidents by class | Complete log |");
            let _ = writeln!(out, "| --- | ---: | ---: | --- | --- | --- |");
            let mut line = |label: &str, row: &Value| {
                let _ = writeln!(
                    out,
                    "| {label} | {} | {} | {} | {} | {} |",
                    text(row.get("day_pnl")),
                    text(row.get("mean_entry_slippage_bps")),
                    text(row.get("blocked_by_reason")),
                    text(row.get("incidents_by_class")),
                    text(row.get("log_complete"))
                );
            };
            line(&day, current);
            if let Some(days) = history.get("days").and_then(Value::as_array) {
                for prior in days {
                    if let Some(metrics) = prior.get("metrics") {
                        line(&text(prior.get("day")), metrics);
                    }
                }
            }
        }
        if history.get("available") == Some(&Value::Bool(false)) {
            let _ = writeln!(
                out,
                "No comparable history ({})",
                text(history.get("reason"))
            );
        }
    }
    Ok(out)
}
