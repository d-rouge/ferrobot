//! C01–C03. Use the committed sequence for replay and receipt time for report membership.
mod strategy;
use super::{check_json, not_evaluable_check, AuditInput};
use ::audit::{AuditEvent as Event, AuditRecord as Record, EvaluationKind};
use risk_engine::PerpetualRisk;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug)]
enum Issue {
    Missing(&'static str),
    Mismatch(&'static str, Box<(Value, Value)>),
}

fn mismatch(reason: &'static str, recorded: Value, replayed: Value) -> Issue {
    Issue::Mismatch(reason, Box::new((recorded, replayed)))
}

#[derive(Default)]
struct Results {
    matching: usize,
    divergent: usize,
    unavailable: usize,
    omitted: usize,
    details: Vec<Value>,
}
impl Results {
    fn record(&mut self, row: &Record, result: Result<(), Issue>) {
        let e = &row.envelope;
        let (reason, recorded, replayed) = match result {
            Ok(()) => {
                self.matching += 1;
                return;
            }
            Err(Issue::Missing(reason)) => {
                self.unavailable += 1;
                (reason, Value::Null, Value::Null)
            }
            Err(Issue::Mismatch(reason, values)) => {
                let (a, b) = *values;
                self.divergent += 1;
                (reason, a, b)
            }
        };
        let candle = match &row.event {
            Event::StrategyEvaluated(s) => Some(&s.candle_id),
            _ => None,
        };
        self.details.push(json!({"record_id":e.record_id,"seq":e.seq,"signal_id":e.signal_id,"trade_id":e.trade_id,"candle_id":candle,
            "reason":reason,"recorded":recorded,"replayed":replayed}));
    }
    fn finish(self, id: &str, name: &str, covered: bool) -> (Value, Value) {
        let evaluated = self.matching + self.divergent;
        let total = (evaluated + self.unavailable).saturating_add(self.omitted);
        let complete = covered && evaluated == total && total > 0;
        let state = if self.divergent > 0 {
            "fail"
        } else if complete {
            "pass"
        } else {
            "not_evaluable"
        };
        let report = json!({"total":total,"evaluated":evaluated,"matching":self.matching,"divergent":self.divergent,
            "unavailable":self.unavailable,"omitted":self.omitted,"coverage":if complete {"complete"} else if evaluated==0 {"none"} else {"partial"},"details":self.details});
        let mut check = check_json(
            id,
            name,
            true,
            state,
            evaluated,
            total,
            json!({}),
            self.details,
            (!complete)
                .then(|| "Incomplete log, unavailable replay inputs or omitted reviews".into()),
        );
        if let Some(flag) = check.pointer_mut("/coverage/complete") {
            *flag = json!(complete);
        }
        (check, report)
    }
}

fn risk(v: &Value, version: &str, entry: bool, recorded: &Value) -> Result<(), Issue> {
    use Issue::Missing;
    if version != PerpetualRisk::CONTRACT.id {
        return Err(Missing("unsupported_policy_version"));
    }
    let config = serde_json::from_value(v.get("config").ok_or(Missing("missing_config"))?.clone())
        .map_err(|_| Missing("invalid_config"))?;
    let policy = PerpetualRisk::new(
        config,
        v.get("max_data_age_ms")
            .and_then(Value::as_i64)
            .ok_or(Missing("missing_max_age"))?,
    )
    .map_err(|_| Missing("invalid_policy"))?;
    let raw = v.get("review").ok_or(Missing("missing_review"))?;
    let actual = if entry {
        let review =
            serde_json::from_value(raw.clone()).map_err(|_| Missing("invalid_entry_review"))?;
        policy.review_entry(&review).map(|r| json!(r))
    } else {
        let review =
            serde_json::from_value(raw.clone()).map_err(|_| Missing("invalid_exit_review"))?;
        policy.review_open(&review).map(|r| json!(r))
    }
    .map_err(|_| Missing("review_failed"))?;
    if &actual != recorded {
        return Err(mismatch("risk_decision", recorded.clone(), actual));
    }
    Ok(())
}

fn strategy_exit(row: &Record, record: &::audit::StrategyExitEvaluatedRecord) -> Result<(), Issue> {
    use Issue::Missing;
    if record.engine_version != crate::strategy_runtime::EXIT_REPLAY_VERSION {
        return Err(Missing("unsupported_strategy_exit_version"));
    }
    let input: crate::strategy_runtime::ExitReplayInput =
        serde_json::from_value(record.input.clone())
            .map_err(|_| Missing("invalid_strategy_exit_input"))?;
    if input.market != row.envelope.scope.market
        || row.envelope.scope.mode != domain::trace::Mode::Paper
        || row.envelope.trade_id.as_deref() != Some(input.trade_id.as_str())
        || input.observed_at_ms > row.envelope.observed_at_ms
    {
        return Err(mismatch(
            "strategy_exit_identity",
            json!({"market":input.market,"trade_id":input.trade_id,"mode":row.envelope.scope.mode,"observed_at_ms":input.observed_at_ms}),
            json!({"market":row.envelope.scope.market,"trade_id":row.envelope.trade_id,"mode":"paper","observed_at_ms_lte":row.envelope.observed_at_ms}),
        ));
    }
    if input.observed_at_ms < 0
        || input.interval_ms <= 0
        || input.opened_at.0 > input.observed_at_ms as u64
        || input.candles.len() < input.slow_period
        || input.candles.last().is_none_or(|candle| {
            candle.close_time
                != input.observed_at_ms - input.observed_at_ms.rem_euclid(input.interval_ms)
        })
    {
        return Err(Missing("strategy_exit_history_unavailable"));
    }
    let actual = input
        .evaluate()
        .map_err(|_| Missing("strategy_exit_replay_failed"))?;
    let value =
        serde_json::to_value(actual).map_err(|_| Missing("strategy_exit_encoding_failed"))?;
    if value != record.decision {
        return Err(mismatch(
            "strategy_exit_decision",
            record.decision.clone(),
            value,
        ));
    }
    Ok(())
}

fn strategy_exit_position(
    input: &AuditInput,
    record: &::audit::StrategyExitEvaluatedRecord,
) -> Result<(), Issue> {
    use Issue::Missing;
    let replay: crate::strategy_runtime::ExitReplayInput =
        serde_json::from_value(record.input.clone())
            .map_err(|_| Missing("invalid_strategy_exit_input"))?;
    let mut opens = input.events.iter().filter(|event| {
        event.trade_id == replay.trade_id && event.kind.eq_ignore_ascii_case("OPEN")
    });
    let open = opens.next().ok_or(Missing("strategy_exit_open_missing"))?;
    if opens.next().is_some() {
        return Err(Missing("strategy_exit_open_ambiguous"));
    }
    let direction = match replay.direction {
        domain::model::Direction::Long => "LONG",
        domain::model::Direction::Short => "SHORT",
    };
    let expected_open =
        i64::try_from(replay.opened_at.0).map_err(|_| Missing("strategy_exit_open_invalid"))?;
    if open.market != replay.market
        || !open.direction.eq_ignore_ascii_case(direction)
        || open.timestamp != expected_open
        || open.timestamp > replay.observed_at_ms
        || input.events.iter().any(|event| {
            event.trade_id == replay.trade_id
                && event.kind.eq_ignore_ascii_case("CLOSE")
                && event.timestamp < replay.observed_at_ms
        })
    {
        return Err(mismatch(
            "strategy_exit_position",
            json!({"market":replay.market,"direction":direction,
            "opened_at":expected_open,"observed_at_ms":replay.observed_at_ms}),
            json!({"market":open.market,"direction":open.direction,"opened_at":open.timestamp}),
        ));
    }
    Ok(())
}

#[derive(Default)]
struct Candles<'a> {
    durations: BTreeSet<u64>,
    evaluations: BTreeMap<u64, Vec<&'a str>>,
    observed: Vec<(u64, u64, &'a str)>,
    activation: Option<u64>,
}
impl Candles<'_> {
    fn finish(self, input: &AuditInput, covered: bool) -> Value {
        let name = "Evaluation coverage";
        let Some(&duration) = self
            .durations
            .first()
            .filter(|&&d| d > 0 && self.durations.len() == 1)
        else {
            return not_evaluable_check("C01", name, "Entry timeframe absent or changed");
        };
        let from = (input.window_from as u64)
            .max(self.activation.unwrap_or_default().saturating_add(duration));
        let to = input.window_to as u64;
        let expected = to
            .div_ceil(duration)
            .saturating_sub(from.div_ceil(duration));
        let mut issues = Vec::new();
        let mut known = BTreeSet::new();
        for (open, close, id) in self.observed {
            if close.checked_sub(open) != Some(duration) || !(from..to).contains(&close) {
                continue;
            }
            if known.insert(close) && !self.evaluations.contains_key(&close) && covered {
                issues.push(json!({"record_id":id,"close_ms":close,"reason":"missing_evaluation"}));
            }
        }
        let mut evaluated = 0;
        for (close, ids) in self.evaluations {
            if ids.len() > 1 {
                issues.push(
                    json!({"record_ids":ids,"close_ms":close,"reason":"duplicate_evaluation"}),
                );
            }
            if (from..to).contains(&close) && close.is_multiple_of(duration) {
                evaluated += 1;
            }
        }
        let required = usize::try_from(expected).unwrap_or(usize::MAX);
        let complete = covered && required > 0 && known.len() == required;
        let state = if !issues.is_empty() {
            "fail"
        } else if complete && evaluated == required {
            "pass"
        } else {
            "not_evaluable"
        };
        let mut check = check_json(
            "C01",
            name,
            true,
            state,
            evaluated,
            required,
            json!({"entry_ms":duration}),
            issues,
            (!complete).then(|| "Missing closed candles or incomplete log".into()),
        );
        if let Some(flag) = check.pointer_mut("/coverage/complete") {
            *flag = json!(complete);
        }
        check
    }
}

pub(super) fn analyze(input: &AuditInput, covered: bool) -> (Vec<Value>, Value) {
    let mut rows: Vec<_> = input
        .audit_log
        .iter()
        .filter(|r| r.envelope.recorded_at_ms < input.window_to)
        .collect();
    rows.sort_by_key(|r| r.envelope.seq);
    let mut chain = None;
    let mut steps = Results::default();
    let mut entry_steps = 0usize;
    let mut reviews = Results::default();
    let mut candles = Candles::default();
    for row in rows {
        let e = &row.envelope;
        let inside = e.recorded_at_ms >= input.window_from;
        match &row.event {
            Event::StrategyEvaluated(r) => {
                let result = strategy::evaluate(r, &e.scope.market, &mut chain);
                if !inside {
                    continue;
                }
                entry_steps = entry_steps.saturating_add(1);
                let c = &r.step_input.candle;
                if let Some(duration) = c.close_time.0.checked_sub(c.open_time.0) {
                    candles.durations.insert(duration);
                }
                candles.activation = Some(
                    candles
                        .activation
                        .map_or(r.activation.activation_open.0, |t| {
                            t.min(r.activation.activation_open.0)
                        }),
                );
                if matches!(r.evaluation_kind, EvaluationKind::Operational) {
                    candles
                        .evaluations
                        .entry(c.close_time.0)
                        .or_default()
                        .push(&e.record_id);
                }
                steps.record(row, result);
            }
            Event::StrategyExitEvaluated(r) if inside => {
                steps.record(
                    row,
                    strategy_exit(row, r).and_then(|_| strategy_exit_position(input, r)),
                );
            }
            Event::CandleObserved(c) if inside && c.market.0 == e.scope.market => candles
                .observed
                .push((c.open_time.0, c.close_time.0, &e.record_id)),
            Event::AuditGap(_) | Event::Startup(_) => chain = None,
            Event::EntryReviewed(r) if inside => {
                reviews.record(row, risk(&r.input, &r.policy_version, true, &r.assessment))
            }
            Event::ExitReviewed(r) if inside => {
                reviews.record(row, risk(&r.input, &r.policy_version, false, &r.decision))
            }
            Event::HoldSummary {
                from_ms,
                to_ms,
                total,
                retained,
            } if inside => {
                let omitted =
                    usize::try_from(total.saturating_sub(*retained)).unwrap_or(usize::MAX);
                reviews.omitted = reviews.omitted.saturating_add(omitted);
                reviews.details.push(json!({"record_id":e.record_id,"reason":"omitted_holds","from_ms":from_ms,"to_ms":to_ms,"omitted":omitted}));
            }
            _ => {}
        }
    }
    let c01 = candles.finish(input, covered);
    let (c02, strategy) = steps.finish("C02", "Strategy conformance", covered && entry_steps > 0);
    let (c03, risk) = reviews.finish("C03", "Risk conformance", covered);
    let checks = vec![c01, c02, c03];
    let state =
        |c: &Value, expected: &str| c.get("state").and_then(Value::as_str) == Some(expected);
    let status = if checks.iter().any(|c| state(c, "fail")) {
        "fail"
    } else if checks.iter().all(|c| state(c, "pass")) {
        "pass"
    } else {
        "not_evaluable"
    };
    (
        checks,
        json!({"status":status,"strategy":strategy,"risk":risk}),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::strategy_runtime::{ExitReplayInput, EXIT_REPLAY_VERSION};
    use domain::model::{Direction, Timestamp};
    use domain::trace::Mode;

    #[test]
    fn crossover_replay_distinguishes_matching_divergent_and_unavailable_decisions() {
        let start = 1_800_000_000_000i64;
        let candles = [95.0, 100.0, 94.0]
            .into_iter()
            .enumerate()
            .map(|(index, close)| {
                let open_time = start + index as i64 * 300_000;
                strategies::Candle {
                    open_time,
                    close_time: open_time + 300_000,
                    open: close,
                    high: close + 1.0,
                    low: close - 1.0,
                    close,
                    volume: None,
                }
            })
            .collect();
        let input = ExitReplayInput {
            fast_period: 1,
            slow_period: 2,
            interval_ms: 300_000,
            trade_id: "trade".into(),
            market: "BTC".into(),
            direction: Direction::Long,
            opened_at: Timestamp(start as u64),
            observed_at_ms: start + 900_000,
            candles,
        };
        let mut evaluation = ::audit::StrategyExitEvaluatedRecord {
            engine_version: EXIT_REPLAY_VERSION.into(),
            input: serde_json::to_value(&input).unwrap(),
            decision: serde_json::to_value(input.evaluate().unwrap()).unwrap(),
        };
        let scope = ::audit::AuditScope {
            bot: "bot".into(),
            account_ref: "account".into(),
            network: "testnet".into(),
            mode: Mode::Paper,
            market: "BTC".into(),
        };
        let mut row = ::audit::AuditRecord::new(
            scope,
            1,
            start + 900_000,
            start + 900_000,
            1,
            Event::StrategyExitEvaluated(Box::new(evaluation.clone())),
        );
        row.envelope.trade_id = Some("trade".into());
        assert!(strategy_exit(&row, &evaluation).is_ok());
        let mut wrong_scope = row.clone();
        wrong_scope.envelope.scope.market = "ETH".into();
        assert!(matches!(
            strategy_exit(&wrong_scope, &evaluation),
            Err(Issue::Mismatch(..))
        ));
        evaluation.decision = Value::Null;
        assert!(matches!(
            strategy_exit(&row, &evaluation),
            Err(Issue::Mismatch(..))
        ));
        evaluation.engine_version = "unknown".into();
        assert!(matches!(
            strategy_exit(&row, &evaluation),
            Err(Issue::Missing(_))
        ));
    }
}
