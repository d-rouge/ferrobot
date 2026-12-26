//! Counterfactual price paths are descriptive only. No order, fill or journal is created.
use super::{AuditCandle, AuditInput};
use crate::audit::{candle_from_snapshot, dec_from_value};
use ::audit::{AuditEvent as Event, EntryReviewedRecord};
use domain::Decimal;
use risk_engine::{Direction, RiskQuote, RiskSignal, StopLoss, TakeProfit};
use serde_json::{json, Value};
use std::collections::BTreeMap;

struct Levels {
    long: bool,
    price: Decimal,
    stop: Decimal,
    target: Option<Decimal>,
    source: &'static str,
}

fn levels(review: &EntryReviewedRecord, signal: &RiskSignal) -> Option<Levels> {
    let long = signal.direction == Direction::Long;
    let decimal = |v: f64| Decimal::try_from(v).ok();
    let (price, stop, target, source) =
        if let Some(plan) = review.assessment.pointer("/decision/plan") {
            (
                dec_from_value(plan.get("price")?).ok()?,
                dec_from_value(plan.get("stop")?).ok()?,
                crate::audit::optional_dec(plan, "target").ok()?,
                "approved_plan",
            )
        } else {
            let quote: RiskQuote =
                serde_json::from_value(review.input.pointer("/review/quote")?.clone()).ok()?;
            if quote.market.as_ref().is_some_and(|m| m != &signal.market)
                || quote.ask < quote.bid
                || quote.bid <= 0.0
            {
                return None;
            }
            let price = decimal(if long { quote.ask } else { quote.bid })?;
            let stop = match signal.stop_loss {
                StopLoss::Price(v) => decimal(v)?,
                StopLoss::Distance(v) => {
                    if long {
                        price.checked_sub(decimal(v)?)?
                    } else {
                        price.checked_add(decimal(v)?)?
                    }
                }
            };
            let target = match signal.take_profit {
                Some(TakeProfit::Price(v)) => Some(decimal(v)?),
                Some(TakeProfit::RiskMultiple(v)) => {
                    Some(price.checked_add(price.checked_sub(stop)?.checked_mul(decimal(v)?)?)?)
                }
                None => None,
            };
            (price, stop, target, if long { "ask" } else { "bid" })
        };
    if price <= Decimal::ZERO
        || stop <= Decimal::ZERO
        || (if long { stop >= price } else { stop <= price })
        || target.is_some_and(|t| t <= Decimal::ZERO || if long { t <= price } else { t >= price })
    {
        return None;
    }
    Some(Levels {
        long,
        price,
        stop,
        target,
        source,
    })
}

type Bars<'a> = BTreeMap<i64, Option<&'a AuditCandle>>;

fn bars<'a>(
    candles: &'a [AuditCandle],
    input: &AuditInput,
    market: &str,
) -> Option<(i64, Bars<'a>)> {
    let mut streams: BTreeMap<i64, Bars<'a>> = BTreeMap::new();
    for c in candles {
        if c.market != market
            || c.open_time < 0
            || c.close_time <= input.window_from
            || c.close_time > input.window_to
            || c.observed_at < c.close_time
            || c.observed_at > input.generated_at_ms
            || c.close_time <= c.open_time
        {
            continue;
        }
        let duration = c.close_time - c.open_time;
        if c.open_time % duration != 0 {
            continue;
        }
        let bar = streams
            .entry(duration)
            .or_default()
            .entry(c.open_time)
            .or_insert(Some(c));
        if c.low <= Decimal::ZERO
            || c.low > c.open.min(c.close)
            || c.high < c.open.max(c.close)
            || bar.is_some_and(|old| {
                (old.open, old.high, old.low, old.close) != (c.open, c.high, c.low, c.close)
            })
        {
            *bar = None;
        }
    }
    streams.into_iter().next()
}

fn path(levels: &Levels, from: i64, to: i64, stream: Option<&(i64, Bars<'_>)>) -> Value {
    let unavailable = |reason| json!({"state":"not_evaluable","reason":reason});
    let Some((duration, bars)) = stream else {
        return unavailable("missing_candles");
    };
    // A candle already open at the decision can contain a pre-decision touch.
    let Some(start) = from.checked_add(duration - 1).map(|t| t - t % duration) else {
        return unavailable("invalid_time");
    };
    let mut next = start;
    for (&open, bar) in bars.range(start..) {
        if open != next {
            return unavailable("candle_gap");
        }
        let Some(c) = bar else {
            return unavailable("invalid_or_conflicting_candle");
        };
        next = c.close_time;
        let stop = if levels.long {
            c.low <= levels.stop
        } else {
            c.high >= levels.stop
        };
        let target = levels.target.filter(|t| {
            if levels.long {
                c.high >= *t
            } else {
                c.low <= *t
            }
        });
        let (outcome, exit) = if stop {
            ("stop", levels.stop)
        } else if let Some(t) = target {
            ("target", t)
        } else {
            continue;
        };
        let multiple = exit
            .checked_sub(levels.price)
            .and_then(|gain| gain.checked_div(levels.price.checked_sub(levels.stop)?));
        return json!({"state":"estimated","outcome":outcome,"exit_price":exit,"gross_r":multiple,
            "both_touched":stop && target.is_some(),"from_ms":start,"candle_open_ms":open,"candle_close_ms":next,"interval_ms":duration});
    }
    if next == start || to.saturating_sub(next) >= *duration {
        return unavailable("incomplete_candles");
    }
    json!({"state":"estimated","outcome":"no_touch","from_ms":start,"through_ms":next,"interval_ms":duration})
}

pub(super) fn analyze(input: &AuditInput) -> Vec<Value> {
    let mut rows: Vec<_> = input
        .audit_log
        .iter()
        .filter(|r| r.envelope.recorded_at_ms < input.window_to)
        .collect();
    rows.sort_by_key(|r| r.envelope.seq);
    // A close at the cutoff can be the right-hand witness of the audit log.
    let observed: Vec<_> = input
        .audit_log
        .iter()
        .filter(|r| r.envelope.recorded_at_ms <= input.generated_at_ms)
        .filter_map(|row| match &row.event {
            Event::CandleObserved(c) if c.market.0 == row.envelope.scope.market => {
                candle_from_snapshot(c).ok()
            }
            _ => None,
        })
        .collect();
    let mut streams = BTreeMap::new();
    let mut entries = BTreeMap::new();
    let mut missed = Vec::new();
    for row in rows {
        let e = &row.envelope;
        let (stage, decision, entry) = match &row.event {
            Event::EntryReviewed(r) => {
                if let Some(id) = e.signal_id.as_deref() {
                    entries.insert(id, r);
                }
                ("entry", r.assessment.get("decision"), Some(r))
            }
            Event::PortfolioReviewed(r) => (
                "portfolio",
                Some(&r.decision),
                e.signal_id
                    .as_deref()
                    .and_then(|id| entries.get(id).copied()),
            ),
            _ => continue,
        };
        if e.recorded_at_ms < input.window_from {
            continue;
        }
        let Some(block) =
            decision.filter(|v| v.get("decision").and_then(Value::as_str) == Some("blocked"))
        else {
            continue;
        };
        let signal = entry
            .and_then(|r| r.input.pointer("/review/signal"))
            .and_then(|v| serde_json::from_value::<RiskSignal>(v.clone()).ok())
            .filter(|s| {
                s.market == e.scope.market && e.signal_id.as_ref().is_none_or(|id| id == &s.id)
            });
        let id = e
            .signal_id
            .as_ref()
            .or_else(|| signal.as_ref().map(|s| &s.id));
        let estimate = entry.zip(signal.as_ref()).and_then(|(review, s)| {
            let l = levels(review, s)?;
            let now = review.input.pointer("/review/now_ms")?.as_i64()?;
            let quote = review
                .input
                .pointer("/review/quote/timestamp")
                .and_then(Value::as_i64);
            let from = e
                .observed_at_ms
                .max(s.candle_close_time)
                .max(now)
                .max(quote.unwrap_or(now));
            if from < 0 || from >= input.window_to {
                return None;
            }
            let (source, stream) = streams.entry(s.market.clone()).or_insert_with(|| {
                match bars(&observed, input, &s.market) {
                    Some(bars) => ("audit_log", Some(bars)),
                    None => ("market_candles", bars(&input.candles, input, &s.market)),
                }
            });
            let result = path(&l, from, input.window_to, stream.as_ref());
            Some(json!({
                "direction":s.direction,"entry_price":l.price,"entry_source":l.source,
                "stop":l.stop,"target":l.target,"candle_source":source,"result":result
            }))
        });
        let estimate = estimate.unwrap_or_else(
            || json!({"result":{"state":"not_evaluable","reason":"missing_or_invalid_entry"}}),
        );
        missed.push(json!({"kind":"estimate","signal_id":id,"record_id":e.record_id,"blocked_at_ms":e.observed_at_ms,
            "stage":stage,"reason":block.get("reason"),"estimate":estimate}));
    }
    missed
}
