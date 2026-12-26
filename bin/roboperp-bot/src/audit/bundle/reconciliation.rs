//! Reconstruct both UTC cutoffs from immutable, account-bound venue history.
use super::{add, check_json, mul, not_evaluable_check, AuditInput};
use domain::Decimal;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const NAME: &str = "End-of-day venue reconciliation";

fn missing(reason: &str) -> Value {
    not_evaluable_check("C09", NAME, reason)
}

#[derive(Default)]
struct Execution {
    last: i64,
    size: Decimal,
    notional: Decimal,
    fee: Decimal,
}

#[derive(PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
struct JournalExecution {
    at_ms: i64,
    protective_tid: Option<String>,
    signed_size: Decimal,
    price: Decimal,
    fee: Decimal,
}

pub(super) fn check(input: &AuditInput) -> Result<Value, String> {
    let (from, to) = (input.window_from, input.window_to);
    if !input.risk_state_present || input.funding_complete_through.is_none_or(|t| t < to - 1) {
        return Ok(missing(
            "journal or funding watermark does not cover cutoff",
        ));
    }
    let mut history: Vec<_> = input
        .venue_history
        .iter()
        .filter(|h| h.received_ms <= input.generated_at_ms)
        .collect();
    history.sort_by_key(|h| h.end.at_ms);
    let Some(&first) = history
        .iter()
        .find(|h| h.start.at_ms < from && h.end.at_ms >= from)
    else {
        return Ok(missing(
            "no verified opening snapshot and subsequent history",
        ));
    };
    let mut boundary = &first.start;
    let mut opening = boundary.size;
    let mut closing = opening;
    let mut funding_until = from;
    let mut charges = BTreeMap::new();
    let mut receipts = BTreeMap::new();
    let mut fills = BTreeMap::new();
    let mut pages = Vec::new();
    let mut consistent = true;
    for h in history {
        if h.scope != first.scope {
            return Ok(missing("ambiguous account or market"));
        }
        if h.funding_pages > 0 && h.funding_from_ms <= funding_until && h.end.at_ms >= from {
            funding_until = funding_until.max(h.end.at_ms.saturating_add(1));
            for payment in &h.funding {
                let Ok(t) = i64::try_from(payment.charge_time.0) else {
                    return Ok(missing("invalid funding timestamp"));
                };
                if t < h.funding_from_ms || t > h.end.at_ms {
                    return Ok(missing("payment outside acquired history"));
                }
                if !(from..to).contains(&t) {
                    continue;
                }
                receipts.entry(t).or_insert(h.received_ms);
                if charges
                    .insert(t, payment.amount)
                    .is_some_and(|old| old != payment.amount)
                {
                    return Ok(missing("conflicting funding records"));
                }
            }
        }
        if h.end.at_ms < from || boundary.at_ms >= to - 1 || h.start == h.end {
            continue;
        }
        if h.start != *boundary || h.end.at_ms <= h.start.at_ms || h.fill_pages == 0 {
            return Ok(missing("missing fill page or discontinuous snapshots"));
        }
        let mut size = h.start.size;
        for fill in &h.fills {
            if fill.at_ms <= h.start.at_ms
                || fill.at_ms > h.end.at_ms
                || fill.signed_size.is_zero()
                || fill.price <= Decimal::ZERO
            {
                return Ok(missing(
                    "invalid fill or timestamp outside acquired history",
                ));
            }
            if let Some(old) = fills.insert((fill.tid, fill.oid), fill) {
                if old != fill {
                    return Ok(missing("conflicting fill ID"));
                }
                continue;
            }
            size = add(size, fill.signed_size)?;
            if fill.at_ms < from {
                opening = add(opening, fill.signed_size)?;
            }
            if fill.at_ms < to {
                closing = add(closing, fill.signed_size)?;
            }
        }
        consistent &= size == h.end.size;
        boundary = &h.end;
        pages.push(json!({"through_ms":boundary.at_ms,"received_ms":h.received_ms,"fill_pages":h.fill_pages,"funding_pages":h.funding_pages}));
    }
    if boundary.at_ms < to - 1 || funding_until < to {
        return Ok(missing("venue history does not cover cutoff"));
    }
    let mut journal_open = Decimal::ZERO;
    let mut journal_close = Decimal::ZERO;
    let mut journal = Vec::new();
    let mut protective = BTreeSet::new();
    for e in input.events.iter().filter(|e| e.timestamp < to) {
        if input.market.as_deref() != Some(&e.market)
            || !e.mode.eq_ignore_ascii_case("exchange")
            || e.bot_name != input.bot
            || !e.network.eq_ignore_ascii_case(&input.network)
        {
            return Ok(missing("mixed journal scope"));
        }
        let size = match (e.direction.as_str(), e.kind.as_str()) {
            ("LONG", "OPEN") | ("SHORT", "REDUCE" | "CLOSE") => e.quantity,
            ("SHORT", "OPEN") | ("LONG", "REDUCE" | "CLOSE") => -e.quantity,
            _ => return Ok(missing("unknown journal movement")),
        };
        journal_close = add(journal_close, size)?;
        if e.timestamp < from {
            journal_open = add(journal_open, size)?;
        } else {
            let tid = e
                .event_id
                .rsplit_once(":protection:")
                .and_then(|(_, id)| id.parse::<u64>().ok());
            if let Some(id) = tid {
                protective.insert(id);
            }
            journal.push(JournalExecution {
                at_ms: e.timestamp,
                protective_tid: tid.map(|id| id.to_string()),
                signed_size: size,
                price: e.price,
                fee: e.fee,
            });
        }
    }
    // IOC journal entries aggregate by order. Protective fills retain the trade ID.
    let mut executions = BTreeMap::<_, Execution>::new();
    let mut ids = Vec::new();
    for ((tid, oid), fill) in fills {
        if !(from..to).contains(&fill.at_ms) {
            continue;
        }
        ids.push(json!({"tid":tid.to_string(),"oid":oid.to_string()}));
        let key = (protective.contains(&tid).then_some(tid), oid);
        let x = executions.entry(key).or_default();
        x.last = x.last.max(fill.at_ms);
        x.size = add(x.size, fill.signed_size)?;
        x.notional = add(x.notional, mul(fill.price, fill.signed_size)?)?;
        x.fee = add(x.fee, fill.fee)?;
    }
    let mut venue = Vec::new();
    for ((tid, _), x) in executions {
        let Some(price) = x.notional.checked_div(x.size) else {
            return Ok(missing("invalid aggregate execution"));
        };
        venue.push(JournalExecution {
            at_ms: x.last,
            protective_tid: tid.map(|id| id.to_string()),
            signed_size: x.size,
            price,
            fee: x.fee,
        });
    }
    venue.sort();
    journal.sort();
    let mut payments: Vec<_> = input
        .funding
        .iter()
        .filter(|p| (from..to).contains(&p.settled_at))
        .map(|p| (p.settled_at, p.amount))
        .collect();
    payments.sort();
    let funding: Vec<_> = charges.into_iter().collect();
    let matches = consistent
        && opening == journal_open
        && closing == journal_close
        && venue == journal
        && funding == payments;
    let evidence = json!({
        "anchor_ms":first.start.at_ms,"pages":pages,"snapshots_consistent":consistent,
        "funding_received_ms_by_settlement":receipts,
        "positions_match":opening == journal_open && closing == journal_close,
        "executions_match":venue == journal,"funding_matches":funding == payments,
        "venue":{"opening":opening,"closing":closing,"fill_ids":ids,"executions":venue,"funding":funding},
        "journal":{"opening":journal_open,"closing":journal_close,"executions":journal,"funding":payments}
    });
    Ok(check_json(
        "C09",
        NAME,
        true,
        if matches { "pass" } else { "fail" },
        1,
        1,
        json!({}),
        vec![evidence],
        (!matches).then(|| "venue and journal disagree".into()),
    ))
}
