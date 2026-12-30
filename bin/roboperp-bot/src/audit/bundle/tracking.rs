//! Operational evidence is ordered by the fenced log, not by exchange clocks.
//! Late records can explain gaps, but never repair the committed sequence.
use super::{check_json, AuditInput};
use ::audit::{
    AuditEvent as Event, AuditRecord as Record, EvaluationKind, OrderOutcomeKind as Outcome,
};
use domain::Decimal;
use risk_engine::{PerpetualRisk, PortfolioDecision, RiskDecision};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Report {
    pub complete: bool,
    pub checks: Vec<Value>,
    pub log: Value,
    pub operations: Value,
    pub readiness: Value,
    pub changes: Vec<Value>,
    pub signals: Value,
    pub seq_range: Value,
}

#[derive(Default)]
struct Check {
    tested: usize,
    missing: usize,
    issues: Vec<Value>,
}
impl Check {
    fn test(&mut self, ok: Option<bool>, id: &str, reason: &str) {
        match ok {
            Some(true) => self.tested += 1,
            Some(false) => {
                self.tested += 1;
                self.issues.push(json!({"record_id":id,"reason":reason}));
            }
            None => self.missing += 1,
        }
    }
    fn finish(
        self,
        id: &str,
        name: &str,
        covered: bool,
        thresholds: Value,
        missing: &str,
    ) -> Value {
        let complete = covered && self.missing == 0;
        let state = if !self.issues.is_empty() {
            "fail"
        } else if complete {
            "pass"
        } else {
            "not_evaluable"
        };
        let mut check = check_json(
            id,
            name,
            true,
            state,
            self.tested,
            self.tested + self.missing,
            thresholds,
            self.issues,
            (!complete).then(|| missing.into()),
        );
        if let Some(coverage) = check.get_mut("coverage").and_then(Value::as_object_mut) {
            coverage.insert("complete".into(), json!(complete));
        }
        check
    }
}

fn distribution(mut times: Vec<i64>) -> Value {
    times.sort_unstable();
    let percentile = |p: usize| {
        times
            .len()
            .saturating_mul(p)
            .div_ceil(100)
            .checked_sub(1)
            .and_then(|i| times.get(i))
    };
    json!({"samples":times.len(),"p50":percentile(50),"p95":percentile(95),"max":times.last()})
}

fn at(r: &Record) -> i64 {
    r.envelope.recorded_at_ms
}
fn inside(input: &AuditInput, r: &Record) -> bool {
    (input.window_from..input.window_to).contains(&at(r))
}
fn trade(r: &Record) -> Option<&str> {
    r.envelope
        .trade_id
        .as_deref()
        .or(r.envelope.signal_id.as_deref())
}

fn coverage(input: &AuditInput, records: &[&Record]) -> (Value, Value, Value, bool) {
    let mut c = Check::default();
    let mut holes = Vec::new();
    let mut leases = Vec::new();
    let mut ids = BTreeSet::new();
    let mut previous: Option<&Record> = None;
    let mut first = None;
    let mut last = None;
    let mut count = 0usize;
    let mut left = false;
    let mut right = false;
    let mut gaps = input.audit_gaps.clone();
    for &r in records {
        let e = &r.envelope;
        if at(r) < input.window_from {
            previous = Some(r);
            left = true;
            continue;
        }
        if right {
            break;
        }
        right = at(r) >= input.window_to;
        if !right {
            count += 1;
            first.get_or_insert(e.seq);
            last = Some(e.seq);
            left |= at(r) == input.window_from;
            if let Event::AuditGap(g) = &r.event {
                let value = json!(g);
                if g.from_ms < input.window_to
                    && g.to_ms > input.window_from
                    && !gaps.contains(&value)
                {
                    gaps.push(value);
                }
            }
        }
        c.test(
            Some(ids.insert(&e.record_id)),
            &e.record_id,
            "duplicate_record_id",
        );
        if let Some(prev) = previous {
            let old = &prev.envelope;
            let contiguous = old.seq.checked_add(1) == Some(e.seq);
            if !contiguous {
                holes.push(json!({"after":old.seq,"before":e.seq,"record_id":e.record_id}));
            }
            c.test(Some(contiguous), &e.record_id, "sequence_discontinuity");
            c.test(
                Some(at(prev) <= at(r)),
                &e.record_id,
                "recorded_time_regression",
            );
            if old.fencing_epoch != e.fencing_epoch {
                leases.push(
                    json!({"from":old.fencing_epoch,"to":e.fencing_epoch,"record_id":e.record_id}),
                );
                c.test(
                    Some(e.fencing_epoch > old.fencing_epoch),
                    &e.record_id,
                    "lease_regression",
                );
                if !matches!(r.event, Event::Startup(_) | Event::AuditGap(_)) {
                    c.missing += 1;
                }
            }
        }
        previous = Some(r);
    }
    let late: Vec<_> = input
        .audit_late
        .iter()
        .filter(|r| inside(input, r))
        .map(|r| &r.envelope.record_id)
        .collect();
    let boundaries = left && right;
    let complete =
        boundaries && gaps.is_empty() && late.is_empty() && c.missing == 0 && c.issues.is_empty();
    let log = json!({"available":count>0||boundaries,"records":count,"gap_count":gaps.len(),"gaps":gaps,
        "sequence_holes":holes,"lease_changes":leases,"late_record_ids":late,"start_covered":left,"end_covered":right,"complete":complete});
    let range = first.map_or(Value::Null, |lo| json!({"first":lo,"last":last}));
    let check = c.finish(
        "C12",
        "Audit tracking completeness",
        boundaries && gaps.is_empty() && late.is_empty(),
        json!({"sequence_step":1}),
        "Missing boundary evidence, lease history, late records or an uncertain interval",
    );
    (log, range, check, complete)
}

#[derive(Default)]
struct Readiness {
    ready: Option<bool>,
    stopped: bool,
    intervals: Vec<Value>,
    cursor: i64,
    ready_ms: i64,
    blocked_ms: i64,
    unknown_ms: i64,
}
impl Readiness {
    fn effective(&self) -> Option<bool> {
        if self.stopped {
            Some(false)
        } else {
            self.ready
        }
    }
    fn advance(&mut self, end: i64) {
        if end <= self.cursor {
            return;
        }
        let duration = end - self.cursor;
        let state = match self.effective() {
            Some(true) => {
                self.ready_ms += duration;
                "ready"
            }
            Some(false) => {
                self.blocked_ms += duration;
                "not_ready"
            }
            None => {
                self.unknown_ms += duration;
                "unknown"
            }
        };
        self.intervals
            .push(json!({"from":self.cursor,"to":end,"state":state}));
        self.cursor = end;
    }
    fn update(&mut self, r: &Record) {
        match &r.event {
            Event::Startup(_) | Event::AuditGap(_) => {
                self.advance(at(r));
                self.ready = None;
                self.stopped = false;
            }
            Event::ReadinessChanged(v) => {
                self.advance(at(r));
                self.ready = Some(v.ready && !v.entries_paused);
            }
            Event::OperatorCommand(v) => {
                self.advance(at(r));
                self.stopped = v.command == "/stop";
                self.ready = None;
            }
            _ => {}
        }
    }
}

fn entry_allowed(e: &::audit::EntryReviewedRecord) -> Option<bool> {
    let decision = e.assessment.pointer("/decision/decision")?.as_str()?;
    if decision == "blocked" {
        return Some(false);
    }
    if decision != "allowed" || e.policy_version != PerpetualRisk::CONTRACT.id {
        return None;
    }
    let policy = PerpetualRisk::new(
        serde_json::from_value(e.input.get("config")?.clone()).ok()?,
        e.input.get("max_data_age_ms")?.as_i64()?,
    )
    .ok()?;
    let review = serde_json::from_value(e.input.get("review")?.clone()).ok()?;
    Some(matches!(
        policy.review_entry(&review).ok()?.decision,
        RiskDecision::Allowed { .. }
    ))
}
fn account_allowed(p: &::audit::PortfolioReviewedRecord) -> Option<bool> {
    if p.decision.get("decision")?.as_str()? == "blocked" {
        return Some(false);
    }
    let s = &p.snapshot;
    let decision = risk_engine::evaluate_account_risk_at(
        &serde_json::from_value(s.get("account")?.clone()).ok()?,
        &serde_json::from_value(p.reservations.clone()).ok()?,
        s.get("notional_usd")?.as_f64()?,
        s.get("margin_usd")?.as_f64()?,
        &serde_json::from_value(p.limits.clone()).ok()?,
        serde_json::from_value(s.get("daily_start_equity_usd")?.clone()).ok()?,
        s.get("daily_net_transfers_usd")?.as_f64()?,
        s.get("now_ms")?.as_i64()?,
        s.get("max_snapshot_age_ms")?.as_i64()?,
        s.get("max_clock_skew_ms")?.as_i64()?,
    );
    Some(matches!(decision, PortfolioDecision::Allowed))
}

#[derive(Default)]
struct Quality {
    ages: Vec<i64>,
    connection: Option<String>,
    reconnects: u64,
    fallbacks: u64,
    clock: Vec<i64>,
    connection_incidents: Vec<Value>,
    skew: Vec<i64>,
    candle_gaps: Vec<Value>,
    streams: BTreeMap<(String, String), BTreeMap<u64, (u64, String)>>,
    issues: Check,
}
impl Quality {
    fn observe(&mut self, r: &Record) {
        let e = &r.envelope;
        let input = match &r.event {
            Event::ConnectionObserved {
                reconnects,
                http_fallbacks,
                skew_ms,
                max_clock_skew_ms,
                skew_alarms,
                ..
            } => {
                self.connection = Some(e.record_id.clone());
                self.reconnects = self.reconnects.saturating_add(*reconnects);
                self.fallbacks = self.fallbacks.saturating_add(*http_fallbacks);
                if let Some(skew) = skew_ms {
                    self.clock.push(skew.saturating_abs());
                }
                let alarm = *skew_alarms > 0
                    || skew_ms.is_some_and(|s| s.unsigned_abs() > max_clock_skew_ms.unsigned_abs());
                if *reconnects > 0 || *http_fallbacks > 0 || alarm {
                    self.connection_incidents.push(json!({"record_id":e.record_id,"at_ms":at(r),"reconnects":reconnects,"http_fallbacks":http_fallbacks,"clock_skew_ms":skew_ms,"skew_alarms":skew_alarms}));
                }
                self.issues
                    .test(Some(!alarm), &e.record_id, "clock_skew_exceeded");
                return;
            }
            Event::EntryReviewed(v) => &v.input,
            Event::ExitReviewed(v) => &v.input,
            Event::CandleObserved(c) => {
                self.streams
                    .entry((c.source.0.clone(), c.timeframe.0.clone()))
                    .or_default()
                    .insert(c.open_time.0, (c.close_time.0, e.record_id.clone()));
                return;
            }
            _ => return,
        };
        let quoted = input
            .pointer("/review/quote/timestamp")
            .or_else(|| input.pointer("/review/quote_as_of_ms"))
            .and_then(Value::as_i64);
        let now = input.pointer("/review/now_ms").and_then(Value::as_i64);
        if let (Some(q), Some(n)) = (quoted, now) {
            let age = n.saturating_sub(q);
            self.ages.push(age.max(0));
            self.skew.push(q.saturating_sub(n).max(0));
            let max = input.get("max_data_age_ms").and_then(Value::as_i64);
            let skew = input
                .pointer("/config/max_clock_skew_ms")
                .and_then(Value::as_i64);
            self.issues.test(
                max.zip(skew)
                    .map(|(m, s)| age <= m && age >= s.saturating_neg()),
                &e.record_id,
                "stale_or_future_quote",
            );
        } else {
            self.issues.missing += 1;
        }
    }
    fn gaps(&mut self, input: &AuditInput, complete: bool) {
        for ((source, frame), bars) in &self.streams {
            let mut end = None;
            for (&open, (close, id)) in bars {
                if let Some(prev) = end.filter(|v| {
                    *v < open && open > input.window_from as u64 && *v < input.window_to as u64
                }) {
                    self.issues
                        .test(complete.then_some(false), id, "missing_candle_interval");
                    self.candle_gaps
                        .push(json!({"source":source,"timeframe":frame,"from":prev,"to":open}));
                }
                end = Some(*close);
            }
        }
    }
}

fn changes(input: &AuditInput, records: &[&Record]) -> (Vec<Value>, Check) {
    let mut list = Vec::new();
    let mut check = Check::default();
    let mut hash = None;
    let mut pending = BTreeMap::new();
    for &r in records.iter().filter(|r| at(r) < input.window_to) {
        let id = &r.envelope.record_id;
        match &r.event {
            Event::Startup(s) => {
                if inside(input, r) && hash.is_some() {
                    check.test(
                        Some(hash == Some(&s.config_hash)),
                        id,
                        "unrecorded_configuration_change",
                    );
                }
                hash = Some(&s.config_hash);
            }
            Event::ConfigChanged(c) => {
                if inside(input, r) {
                    list.push(json!({"record_id":id,"at_ms":at(r),"config_hash":c.config_hash,"previous_hash":c.previous_hash,"changes":c.changes}));
                    check.test(
                        hash.zip(c.previous_hash.as_ref()).map(|(a, b)| a == b),
                        id,
                        "previous_hash_mismatch",
                    );
                    if c.changes.is_empty() && c.previous_hash.as_ref() != Some(&c.config_hash) {
                        check.missing += 1;
                    }
                    for change in &c.changes {
                        if input.mode == "exchange"
                            && matches!(
                                change.field.as_str(),
                                "/risk/slippage_bps"
                                    | "/risk/max_clock_skew_ms"
                                    | "/market"
                                    | "/network"
                                    | "/bot_name"
                                    | "/capital"
                                    | "/strategy/entry_timeframe"
                                    | "/strategy/trend_timeframe"
                            )
                        {
                            check.test(Some(false), id, "exchange_scope_change");
                        }
                        if pending
                            .insert(change.field.as_str(), (id, change.after.as_deref()))
                            .is_some()
                        {
                            check.missing += 1;
                        }
                    }
                }
                hash = Some(&c.config_hash);
            }
            _ => {
                let (prefix, data) = match &r.event {
                    Event::EntryReviewed(v) => ("/risk/", v.input.get("config")),
                    Event::ExitReviewed(v) => ("/risk/", v.input.get("config")),
                    Event::PortfolioReviewed(v) => ("/portfolio_limits/", Some(&v.limits)),
                    Event::StrategyEvaluated(v) => ("/strategy/", v.parameters.get("periods")),
                    _ => continue,
                };
                pending.retain(|field, (change_id, expected)| {
                    let Some(key) = field.strip_prefix(prefix) else {
                        return true;
                    };
                    let actual = data.and_then(|v| v.get(key)).and_then(Value::as_f64);
                    let desired = expected.and_then(|v| v.parse::<f64>().ok());
                    check.test(
                        actual.zip(desired).map(|(a, b)| a == b),
                        change_id,
                        "next_decision_configuration_mismatch",
                    );
                    false
                });
            }
        }
    }
    check.missing += pending.len();
    if hash.is_none() {
        check.missing += 1;
    }
    (list, check)
}

fn timeline_event(r: &Record) -> Value {
    let e = &r.envelope;
    // Large strategy states, venue messages and review inputs stay in the
    // immutable log. The dossier refers to the source by record ID.
    let detail = match &r.event {
        Event::StrategyEvaluated(v) => {
            json!({"candle_id":v.candle_id,"evaluation":v.evaluation_kind})
        }
        Event::EntryReviewed(v) => json!(v.assessment),
        Event::ExitReviewed(v) => json!(v.decision),
        Event::PortfolioReviewed(v) => json!(v.decision),
        Event::ErrorClassified(v) => {
            json!({"operation":v.operation,"class":v.classification,"shape":v.shape})
        }
        _ => json!(r.event),
    };
    json!({"record_id":e.record_id,"seq":e.seq,"kind":r.event.kind(),"observed_at_ms":e.observed_at_ms,
        "recorded_at_ms":at(r),"signal_id":e.signal_id,"intent_id":e.intent_id,"client_order_id":e.client_order_id,"detail":detail})
}

#[derive(Default)]
struct Latencies {
    signal: Vec<i64>,
    fill: Vec<i64>,
    protection: Vec<i64>,
    exposure: Vec<Value>,
}
fn protect(
    input: &AuditInput,
    trade_id: &str,
    rows: &[&Record],
    complete: bool,
    stats: &mut Latencies,
    c: &mut Check,
) {
    let mut quantity = Decimal::ZERO;
    let mut pending: Option<(i64, &str)> = None;
    let mut plan = None;
    let mut generation = None;
    let mut verified = false;
    let mut opening_orders = BTreeSet::new();
    for &r in rows {
        let id = &r.envelope.record_id;
        match &r.event {
            Event::OrderSubmitted(s) if !s.reduce_only => {
                opening_orders.insert(s.client_order_id.as_str());
            }
            Event::OrderOutcome(o)
                if matches!(o.outcome, Outcome::Filled | Outcome::PartiallyFilled) =>
            {
                let Some(size) = o.filled_quantity.filter(|v| *v > Decimal::ZERO) else {
                    if inside(input, r) {
                        c.missing += 1;
                    }
                    continue;
                };
                let opening = opening_orders.contains(o.client_order_id.as_str());
                if opening {
                    quantity = size;
                    plan = input.events.iter().find(|e| {
                        e.trade_id == trade_id && e.kind == "OPEN" && e.timestamp < input.window_to
                    });
                } else if quantity > Decimal::ZERO {
                    quantity = quantity.saturating_sub(size).max(Decimal::ZERO);
                } else {
                    if inside(input, r) {
                        c.missing += 1;
                    }
                    continue;
                }
                if let Some((start, ref_id)) = pending.take() {
                    if inside(input, r) {
                        c.test(
                            complete.then_some(false),
                            ref_id,
                            "another_fill_before_verified_protection",
                        );
                        stats.exposure.push(json!({"trade_id":trade_id,"from":start.max(input.window_from),"to":at(r),"verified":false}));
                    }
                }
                verified = false;
                if quantity > Decimal::ZERO {
                    pending = Some((at(r), id.as_str()));
                }
            }
            Event::ProtectionChanged(p) => {
                if !p.venue_verified {
                    if verified && quantity > Decimal::ZERO {
                        pending = Some((at(r), id.as_str()));
                    }
                    verified = false;
                    continue;
                }
                if quantity <= Decimal::ZERO {
                    continue;
                }
                if inside(input, r) {
                    c.test(
                        Some(p.covered_quantity == quantity),
                        id,
                        "protection_quantity_mismatch",
                    );
                    c.test(
                        plan.map(|e| p.stop_trigger == e.stop && p.target_trigger == e.target),
                        id,
                        "protection_trigger_mismatch",
                    );
                    c.test(
                        Some(generation.is_none_or(|g| p.generation >= g)),
                        id,
                        "protection_generation_regression",
                    );
                }
                generation = Some(p.generation);
                verified = true;
                if let Some((start, ref_id)) = pending.take() {
                    if inside(input, r) {
                        let elapsed = at(r).saturating_sub(start);
                        stats.protection.push(elapsed);
                        stats.exposure.push(json!({"trade_id":trade_id,"from":start,"to":at(r),"duration_ms":elapsed,"verified":true,"record_id":ref_id}));
                        c.test(
                            input.protection_window_ms.map(|limit| elapsed <= limit),
                            id,
                            "protection_deadline_exceeded",
                        );
                    }
                }
            }
            _ => {}
        }
    }
    if let Some((start, id)) = pending {
        let elapsed = input.window_to.saturating_sub(start);
        stats.exposure.push(json!({"trade_id":trade_id,"from":start,"to":input.window_to,"duration_ms":elapsed,"verified":false,"record_id":id}));
        c.test(
            input
                .protection_window_ms
                .filter(|limit| complete && elapsed > *limit)
                .map(|_| false),
            id,
            "unprotected_at_cutoff",
        );
    }
}

pub(super) fn analyze(input: &AuditInput, dossiers: &mut [Value]) -> Result<Report, String> {
    for r in input.audit_log.iter().chain(&input.audit_late) {
        let s = &r.envelope.scope;
        if s.bot != input.bot
            || s.network != input.network
            || !format!("{:?}", s.mode).eq_ignore_ascii_case(&input.mode)
            || input.market.as_ref().is_some_and(|m| m != &s.market)
        {
            return Err("audit record scope mismatch".into());
        }
    }
    let mut records: Vec<_> = input.audit_log.iter().collect();
    records.sort_by_key(|r| r.envelope.seq);
    if let Some(first) = records.first() {
        if records
            .iter()
            .any(|r| r.envelope.scope != first.envelope.scope)
        {
            return Err("multiple account or market scopes in audit log".into());
        }
    }
    let (log, seq_range, c12, complete) = coverage(input, &records);
    let (config_changes, c13) = changes(input, &records);
    let mut c04 = Check::default();
    let mut c05 = Check::default();
    let mut c06 = Check::default();
    let mut c07 = Check::default();
    let mut quality = Quality::default();
    let mut state = Readiness {
        cursor: input.window_from,
        ..Default::default()
    };
    // A gap can be reported after the window. Revoke the last known
    // admission state at its start, not at the time the writer recovered.
    let mut gaps = log
        .get("gaps")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|g| Some((g.get("from_ms")?.as_i64()?, g.get("to_ms")?.as_i64()?)))
        .collect::<Vec<_>>();
    gaps.sort_unstable();
    let mut gaps = gaps.into_iter().peekable();
    let mut uncertain_until = 0;
    let mut previous_seq = None;
    let mut stats = Latencies::default();
    let mut signals = BTreeMap::new();
    let mut blocked = BTreeMap::<&str, usize>::new();
    let mut reviews = BTreeMap::new();
    let mut portfolio = BTreeMap::new();
    let mut intents = BTreeMap::new();
    let mut sent = BTreeMap::new();
    let mut active = BTreeMap::new();
    let mut unknown = BTreeMap::new();
    let mut ambiguous = Vec::new();
    let mut errors = Vec::new();
    let mut classes = BTreeMap::<String, usize>::new();
    let mut linked = BTreeMap::<&str, Vec<&Record>>::new();
    let mut ids = BTreeMap::new();
    let mut filled = BTreeSet::new();
    let mut submissions = BTreeSet::new();
    for &r in records.iter().filter(|r| at(r) < input.window_to) {
        let e = &r.envelope;
        let id = e.record_id.as_str();
        let current = inside(input, r);
        let key = trade(r);
        if let Some(t) = key {
            if let Some(intent) = &e.intent_id {
                ids.insert(intent.as_str(), t);
            }
            if let Some(client) = &e.client_order_id {
                ids.insert(client.as_str(), t);
            }
        }
        let key = key
            .or_else(|| e.intent_id.as_deref().and_then(|i| ids.get(i).copied()))
            .or_else(|| {
                e.client_order_id
                    .as_deref()
                    .and_then(|i| ids.get(i).copied())
            });
        if let Some(t) = key {
            linked.entry(t).or_default().push(r);
        }
        while let Some((start, end)) = gaps.next_if(|(start, _)| *start <= at(r)) {
            state.advance(start);
            state.ready = None;
            state.stopped = false;
            uncertain_until = uncertain_until.max(end);
        }
        if current && previous_seq.is_some_and(|s: u64| s.checked_add(1) != Some(e.seq)) {
            state.ready = None;
            state.stopped = false;
        }
        previous_seq = Some(e.seq);
        if at(r) >= uncertain_until {
            state.update(r);
        }
        if current {
            quality.observe(r);
        }
        match &r.event {
            Event::StrategyEvaluated(s)
                if s.evaluation_kind == EvaluationKind::Operational && current =>
            {
                if let Some(signal) = &e.signal_id {
                    signals.insert(signal.as_str(), at(r));
                }
            }
            Event::EntryReviewed(v) => {
                if let Some(t) = key {
                    reviews.insert(t, v);
                }
                if current {
                    if let Some(reason) = v
                        .assessment
                        .pointer("/decision/reason")
                        .and_then(Value::as_str)
                    {
                        *blocked.entry(reason).or_default() += 1;
                    }
                }
            }
            Event::PortfolioReviewed(v) => {
                if let Some(t) = key {
                    portfolio.insert(t, v);
                }
                if current {
                    if let Some(reason) = v.decision.get("reason").and_then(Value::as_str) {
                        *blocked.entry(reason).or_default() += 1;
                    }
                }
            }
            Event::IntentTransition(v) => {
                let intent = v.intent_id.as_str();
                if matches!(
                    v.to.as_str(),
                    "protected" | "closed" | "filled" | "resolved_no_fill"
                ) {
                    active.remove(intent);
                } else {
                    active.insert(intent, v.to.as_str());
                }
                if v.to == "submission_unknown" {
                    unknown.entry(intent).or_insert(id);
                }
                if matches!(
                    v.to.as_str(),
                    "entry_filled" | "filled" | "resolved_no_fill" | "closed"
                ) {
                    unknown.remove(intent);
                }
            }
            Event::OrderSubmitted(v) => {
                let client = v.client_order_id.as_str();
                let intent = e.intent_id.as_deref().unwrap_or(client);
                let repeated = intents.insert(intent, id).is_some() || sent.contains_key(client);
                sent.insert(client, (at(r), intent, v.reduce_only));
                if !current {
                    continue;
                }
                c07.test(Some(!repeated), id, "duplicate_submission");
                if !v.reduce_only {
                    let unresolved = active.keys().any(|k| *k != intent) || !unknown.is_empty();
                    c04.test(
                        if unresolved {
                            Some(false)
                        } else {
                            state.effective()
                        },
                        id,
                        "entry_while_blocked",
                    );
                    let review = key.and_then(|k| reviews.get(k).copied());
                    c05.test(
                        review.and_then(entry_allowed),
                        id,
                        "entry_without_risk_approval",
                    );
                    if input.mode == "exchange" {
                        c05.test(
                            key.and_then(|k| portfolio.get(k))
                                .and_then(|p| account_allowed(p)),
                            id,
                            "entry_without_portfolio_approval",
                        );
                    }
                    if let Some(t) = key {
                        submissions.insert(t);
                        if let Some(start) = signals.get(t) {
                            stats.signal.push(at(r).saturating_sub(*start));
                        }
                    }
                }
            }
            Event::OrderOutcome(o) => {
                let client = o.client_order_id.as_str();
                let order = sent.get(client);
                let intent = e
                    .intent_id
                    .as_deref()
                    .or_else(|| order.map(|x| x.1))
                    .unwrap_or(client);
                if o.outcome == Outcome::Ambiguous {
                    unknown.insert(intent, id);
                    if current {
                        ambiguous.push(json!({"record_id":id,"intent_id":intent,"client_order_id":client,"trade_id":key}));
                    }
                } else {
                    if unknown.remove(intent).is_some() && current {
                        c07.test(Some(true), id, "reconciled");
                    }
                    if matches!(o.outcome, Outcome::Filled | Outcome::PartiallyFilled) {
                        if let Some((start, _, reduce)) = order {
                            if current {
                                stats.fill.push(at(r).saturating_sub(*start));
                            }
                            if !reduce {
                                if let Some(t) = key {
                                    filled.insert(t);
                                }
                            }
                        }
                    }
                }
            }
            Event::ErrorClassified(v) if current => {
                let class = json!(v.classification);
                *classes
                    .entry(class.as_str().unwrap_or("unknown").to_string())
                    .or_default() += 1;
                errors.push(json!({"record_id":id,"at_ms":at(r),"operation":v.operation,"class":class,"shape":v.shape,"trade_id":key}));
            }
            _ => {}
        }
    }
    for id in unknown.values() {
        c07.test(complete.then_some(false), id, "unresolved_submission");
    }
    for (t, rows) in &linked {
        protect(input, t, rows, complete, &mut stats, &mut c06);
    }
    for event in input
        .events
        .iter()
        .filter(|e| e.kind == "OPEN" && e.timestamp < input.window_to)
    {
        if event.timestamp >= input.window_from && !submissions.contains(event.trade_id.as_str()) {
            c04.missing += 1;
            c05.missing += 1;
            c07.missing += 1;
        }
    }
    for dossier in dossiers {
        let Some(t) = dossier.get("trade_id").and_then(Value::as_str) else {
            continue;
        };
        let prior = linked
            .get(t)
            .into_iter()
            .flatten()
            .rev()
            .find(|r| at(r) < input.window_from && matches!(&r.event, Event::ProtectionChanged(_)))
            .map(|r| timeline_event(r));
        if !filled.contains(t) {
            c06.missing += 1;
        }
        let mut time = None;
        let mut timeline = Vec::new();
        for &r in linked
            .get(t)
            .into_iter()
            .flatten()
            .filter(|v| inside(input, v))
        {
            let mut item = timeline_event(r);
            if let Some(obj) = item.as_object_mut() {
                obj.insert(
                    "elapsed_ms".into(),
                    json!(time.map(|prev| at(r).saturating_sub(prev))),
                );
            }
            time = Some(at(r));
            timeline.push(item);
        }
        if let Some(obj) = dossier.as_object_mut() {
            obj.insert("opening_protection".into(), json!(prior));
            obj.insert("timeline_available".into(), json!(!timeline.is_empty()));
            obj.insert("timeline".into(), json!(timeline));
        }
    }
    if let Some((start, _)) = gaps.next() {
        state.advance(start.min(input.window_to));
        state.ready = None;
        state.stopped = false;
    }
    state.advance(input.window_to);
    quality.gaps(input, complete);
    let readiness = json!({"available":state.unknown_ms<input.window_to-input.window_from,"ready_ms":state.ready_ms,"not_ready_ms":state.blocked_ms,
        "unknown_ms":state.unknown_ms,"intervals":state.intervals,"last_snapshot":input.readiness_snapshot,"complete":complete&&state.unknown_ms==0});
    let available = log.get("available") == Some(&Value::Bool(true));
    let signals = json!({"generated":available.then_some(signals.len()),"blocked":available.then_some(blocked.values().sum::<usize>()),"blocked_by_reason":available.then_some(blocked),"complete":complete});
    let sampled = quality.connection.is_some();
    if let Some(id) = &quality.connection {
        quality.issues.test(
            input.max_reconnects.map(|n| quality.reconnects <= n),
            id,
            "reconnect_limit_exceeded",
        );
        quality.issues.test(
            input.max_http_fallbacks.map(|n| quality.fallbacks <= n),
            id,
            "http_fallback_limit_exceeded",
        );
    }
    let connection_covered = sampled && !quality.clock.is_empty();
    let data_covered =
        complete && connection_covered && !quality.ages.is_empty() && !quality.streams.is_empty();
    let operations = json!({"status":if !available{"not_evaluable"}else if data_covered{"available"}else{"partial"},
        "errors":errors,"incidents_by_class":classes,"ambiguous_orders":ambiguous,"unresolved_intents":unknown.keys().collect::<Vec<_>>(),
        "reconnects":sampled.then_some(quality.reconnects),"http_fallbacks":sampled.then_some(quality.fallbacks),
        "connection_incidents":quality.connection_incidents,"absolute_clock_skew_ms":distribution(quality.clock),"latencies":{"unit":"ms","method":"nearest_rank","clock":"recorded_at_ms",
        "signal_to_submit":distribution(stats.signal),"submit_to_fill":distribution(stats.fill),"fill_to_protection":distribution(stats.protection)},
        "unprotected_intervals":stats.exposure,"quote_age_ms":distribution(quality.ages),"future_quote_skew_ms":distribution(quality.skew),
        "candle_gaps":quality.candle_gaps,"reason":(!data_covered).then_some("Incomplete log, connection, clock, quote or candle observations")});
    let checks = vec![
        c04.finish(
            "C04",
            "Entry admission",
            complete && state.unknown_ms == 0,
            json!({}),
            "Missing admission history or submission evidence",
        ),
        c05.finish(
            "C05",
            "Daily and account limits",
            complete,
            json!({"source":"recorded_review"}),
            "Incomplete policy or account evidence",
        ),
        c06.finish(
            "C06",
            "Protection lifecycle",
            complete,
            json!({"window_ms":input.protection_window_ms}),
            "Missing deadline, fill, plan or verified protection",
        ),
        c07.finish(
            "C07",
            "Ambiguous outcomes",
            complete,
            json!({"max_submissions_per_intent":1}),
            "Incomplete order or intent history",
        ),
        quality.issues.finish(
            "C11",
            "Market data quality",
            data_covered,
            json!({"source":"recorded_review","max_reconnects":input.max_reconnects,"max_http_fallbacks":input.max_http_fallbacks}),
            "Incomplete data observations or missing connection thresholds",
        ),
        c12,
        c13.finish(
            "C13",
            "Configuration changes",
            complete,
            json!({}),
            "Missing hash chain or subsequent decision evidence",
        ),
    ];
    Ok(Report {
        complete,
        checks,
        log,
        operations,
        readiness,
        signals,
        seq_range,
        changes: config_changes,
    })
}
