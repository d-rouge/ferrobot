//! Exercise the real backtest executable against event-at-a-time paper
//! dispatch and captured replay. No signal or execution outcome is an input.
use super::{hl_dataset, hl_job, records, run_in};
use domain::{model::BookLevel, Decimal};
use market_data::dataset::Manifest;
use roboperp_bot::{
    paper_runtime::PaperRuntime,
    paper_session::{
        EventClock, HistoricalBatch, HistoricalOrder, PaperClock, PaperEvent, PaperQuote,
        PaperSession, PaperStart,
    },
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc};

fn session(job: &Value, clock: &mut EventClock, saved: Option<&str>) -> PaperSession {
    try_session(job, clock, saved).unwrap()
}

fn try_session(
    job: &Value,
    clock: &mut EventClock,
    saved: Option<&str>,
) -> Result<PaperSession, String> {
    let risk = &job["risk"];
    let start:PaperStart=serde_json::from_value(json!({
        "bot_name":"backtest","account":"offline","network":job["network"],"market":risk["market"],
        "seed_capital":risk["paper_capital_usd"],"max_data_age_ms":job["max_data_age_ms"],
        "entry_interval_ms":job["entry_interval_ms"],"risk":risk,"strategy":job["strategy"],"schedule":job["schedule"],
        "paper":{"size_decimals":job["size_decimals"],"tick_size":job["tick_size"],"fee_bps":risk["fee_bps"],
            "slippage_bps":risk["slippage_bps"],"leverage":risk["leverage"],"min_order_value_usd":risk["min_order_value_usd"],
            "exit_slippage_bps":job["exit_slippage_bps"],"partial_exit_ratio":1.0}
    })).unwrap();
    let (config, strategy) = start.build().unwrap();
    let rt = match saved {
        None => PaperRuntime::new_hyperliquid(config),
        Some(state) => PaperRuntime::from_json(config, state),
    }
    .unwrap();
    PaperSession::new(Arc::new(rt), strategy, clock).with_activation(
        job["activation_open_ms"].as_i64().unwrap(),
        serde_json::from_value(job["anchor"].clone()).unwrap(),
    )
}

// Fixed one-level quotes for the four opens in the synthetic feed. Keep
// these independent of the backtest spread, rounding and depth generator.
fn book(at: i64, open: Decimal, size: Decimal) -> PaperEvent {
    let (bid, ask) = match open.to_string().as_str() {
        "100" => ("99.950", "100.05"),
        "101" => ("100.94", "101.06"),
        "102" => ("101.94", "102.06"),
        "105" => ("104.94", "105.06"),
        _ => panic!("missing paper quote at {at}"),
    };
    let bid = bid.parse().unwrap();
    let ask = ask.parse().unwrap();
    let levels = |price| Some(vec![BookLevel { price, size }]);
    PaperEvent::Book {
        event_id: format!("open-5m:{at}"),
        observed_at_ms: at,
        funding: None,
        quote: PaperQuote {
            bid,
            ask,
            bid_size: size,
            ask_size: size,
            bid_levels: levels(bid),
            ask_levels: levels(ask),
        },
    }
}

fn feed(job: &Value) -> Vec<HistoricalBatch> {
    let root = hl_dataset();
    let end = job["range"]["end"].as_u64().unwrap();
    let manifest = Manifest::verify(&root, job["dataset_sha256"].as_str().unwrap()).unwrap();
    let hl = manifest.hyperliquid.unwrap();
    let mut inputs = BTreeMap::new();
    for stream in manifest.streams {
        for &day in &stream.stream.days {
            for bar in stream.read_day(&root, day).unwrap() {
                let open = bar.open_time.0 as i64;
                let frame = bar.stream.timeframe;
                if frame == "5m" && bar.open_time.0 < end {
                    inputs.insert((open, 3), book(open, bar.open, hl.max_order_size));
                }
                if bar.observed_at.0 <= end {
                    let at = bar.observed_at.0 as i64;
                    inputs.insert(
                        (at, u8::from(frame == "5m")),
                        PaperEvent::Candle {
                            timeframe: frame,
                            open_time: open,
                            close_time: bar.close_time.0 as i64,
                            open: bar.open.as_f64(),
                            high: bar.high.as_f64(),
                            low: bar.low.as_f64(),
                            close: bar.close.as_f64(),
                            volume: Some(bar.volume),
                            observed_at_ms: at,
                            quote: None,
                            funding: None,
                        },
                    );
                }
            }
        }
    }
    for (time, payment) in hl.settlements(&root).unwrap() {
        let rate = payment.rate.unwrap();
        let oracle = payment.oracle.unwrap();
        let at = rate.observed_at.max(oracle.observed_at);
        if at.0 <= end {
            inputs.insert(
                (at.0 as i64, 2),
                PaperEvent::OracleSettlement {
                    time: time.0 as i64,
                    rate: rate.value,
                    oracle: oracle.value,
                },
            );
        }
    }
    let mut groups = BTreeMap::<i64, Vec<_>>::new();
    for ((at, _), event) in inputs {
        groups.entry(at).or_default().push(event);
    }
    groups
        .into_iter()
        .map(|(at_ms, events)| HistoricalBatch { at_ms, events })
        .collect()
}

fn event(at: i64, response: Value) -> Value {
    json!({"event":"backtest_event","at_ms":at,"response":response})
}

async fn finish(s: &PaperSession, trace: &mut Vec<Value>) {
    s.shutdown(|_| Ok(())).await.unwrap();
    let rt = s.runtime();
    let (activation, state) = rt.strategy_snapshot().await.unwrap();
    let risk = rt.persisted_risk();
    trace.push(
        json!({"activation":activation,"journal":risk.events,"funding_payments":risk.funding,
        "funding_complete_through":risk.funding_complete_through,"open_position":rt.position(),
        "state_hash":state.state_hash,"last_candle":state.candle_id}),
    );
}

async fn paper(job: &Value, restart: bool) -> Vec<Value> {
    let mut clock = EventClock::default();
    let mut s = session(job, &mut clock, None);
    let mut trace = vec![];
    let mut restarts = 0;
    for HistoricalBatch { at_ms, events } in feed(job) {
        // Drive earlier deadlines independently of the replay scheduler.
        while let Some(wake) = s
            .next_wakeup(clock.now().unwrap_or(at_ms))
            .unwrap()
            .filter(|w| w.at_ms < at_ms)
        {
            clock.observe(wake.at_ms);
            let timer = s.wake_due(wake.at_ms, |_| Ok(())).await.unwrap().unwrap();
            trace.push(event(wake.at_ms, timer));
        }
        clock.observe(at_ms);
        for input in events {
            let mut response = s.dispatch(input, &mut clock, |_| Ok(())).await.unwrap();
            let timer = response.as_object_mut().unwrap().remove("timer");
            let cut = response["decision"]["signal"].is_object()
                || response.get("strategy_action").is_some()
                || (response.get("protection").is_some() && s.runtime().position().is_none());
            trace.push(event(at_ms, response));
            if let Some(timer) = timer {
                trace.push(event(at_ms, timer));
            }
            if restart && cut {
                let saved = s.runtime().to_json().unwrap();
                drop(s);
                clock = EventClock::default();
                s = session(job, &mut clock, Some(&saved));
                restarts += 1;
            }
        }
    }
    if restart {
        assert!(restarts >= 3);
    }
    assert_eq!(clock.now(), job["range"]["end"].as_i64());
    finish(&s, &mut trace).await;
    trace
}

async fn captured(job: &Value) -> Vec<Value> {
    let mut clock = EventClock::default();
    let mut s = session(job, &mut clock, None);
    let mut trace = vec![];
    let mut batches = feed(job);
    let split = batches.partition_point(|b| {
        b.at_ms
            <= job["activation_open_ms"].as_i64().unwrap()
                + job["entry_interval_ms"].as_i64().unwrap()
    });
    let tail = batches.split_off(split);
    for chunk in [batches, tail] {
        let end = chunk.last().unwrap().at_ms;
        s.replay(
            HistoricalOrder::Captured,
            chunk,
            end,
            &mut clock,
            |at, response| {
                trace.push(event(at, response));
                Ok(())
            },
        )
        .await
        .unwrap();
        if end < job["range"]["end"].as_i64().unwrap() {
            assert!(s.runtime().position().is_some());
            let saved = s.runtime().to_json().unwrap();
            drop(s);
            clock = EventClock::default();
            s = session(job, &mut clock, Some(&saved));
        }
    }
    finish(&s, &mut trace).await;
    trace
}

fn difference(a: &Value, b: &Value, path: &str) -> Option<String> {
    match (a, b) {
        (Value::Object(left), Value::Object(right)) => {
            for key in left
                .keys()
                .chain(right.keys().filter(|k| !left.contains_key(*k)))
            {
                let location = format!("{path}/{key}");
                let (Some(x), Some(y)) = (left.get(key), right.get(key)) else {
                    return Some(format!(
                        "{location} missing field, paper={:?} replay={:?}",
                        left.get(key),
                        right.get(key)
                    ));
                };
                if let Some(diff) = difference(x, y, &location) {
                    return Some(diff);
                }
            }
            None
        }
        (Value::Array(left), Value::Array(right)) => {
            for (index, (x, y)) in left.iter().zip(right).enumerate() {
                if let Some(diff) = difference(x, y, &format!("{path}/{index}")) {
                    return Some(diff);
                }
            }
            (left.len() != right.len()).then(|| {
                format!(
                    "{path}/{} missing row, paper length={} replay length={}",
                    left.len().min(right.len()),
                    left.len(),
                    right.len()
                )
            })
        }
        _ if a == b => None,
        _ => Some(format!("{path} paper={a} replay={b}")),
    }
}

#[tokio::test]
async fn generated_ema_atr_matches_paper_and_captured_restarts() {
    let job = hl_job();
    let paper_trace = paper(&job, false).await;
    let mut cli = records(run_in(&job, &hl_dataset()));
    let summary = cli.last_mut().unwrap();
    let final_state = paper_trace.last().unwrap();
    summary
        .as_object_mut()
        .unwrap()
        .retain(|key, _| final_state.get(key).is_some());
    let reference = Value::Array(paper_trace);
    for (name, actual) in [
        ("backtest", cli),
        ("restarted paper", paper(&job, true).await),
        ("restarted captured", captured(&job).await),
    ] {
        if let Some(diff) = difference(&reference, &Value::Array(actual), "") {
            panic!("first {name} mismatch at {diff}");
        }
    }
    let rows = reference.as_array().unwrap();
    assert!(rows
        .iter()
        .any(|r| r["response"]["decision"]["signal"].is_object()));
    assert!(rows.iter().any(|r| r["response"]["event"] == "wakeup"));
    let state = rows.last().unwrap();
    assert_eq!(state["journal"].as_array().unwrap().len(), 2);
    assert_eq!(
        state["funding_payments"][0]["trade_id"],
        state["journal"][0]["trade_id"]
    );
    assert!(state["state_hash"].as_str().is_some_and(|s| !s.is_empty()));
}

#[test]
fn first_mismatch_identifies_the_earliest_field_including_missing_nulls() {
    let paper = json!([{"decision":null},{"fill":1}]);
    let other = json!([{},{"fill":2}]);
    assert!(difference(&paper, &other, "")
        .unwrap()
        .starts_with("/0/decision "));
}

#[tokio::test]
async fn pending_entry_must_match_restored_activation_and_candle() {
    let mut job = hl_job();
    let mut clock = EventClock::default();
    let s = session(&job, &mut clock, None);
    for batch in feed(&job) {
        for input in batch.events {
            let response = s.dispatch(input, &mut clock, |_| Ok(())).await.unwrap();
            if response["decision"]["signal"].is_object() {
                let saved = s.runtime().to_json().unwrap();
                let mut damaged: Value = serde_json::from_str(&saved).unwrap();
                damaged["decisions"]["pending"][1]["candle_open_time"] = json!(i64::MIN);
                let error =
                    try_session(&job, &mut EventClock::default(), Some(&damaged.to_string()))
                        .err()
                        .unwrap();
                assert!(error.contains("invalid pending"));
                job["strategy"]["execution"]["target_r_multiple"] = json!(3);
                let error = try_session(&job, &mut EventClock::default(), Some(&saved))
                    .err()
                    .unwrap();
                assert!(error.contains("activation changed"));
                return;
            }
        }
    }
    panic!("expected an EMA/ATR signal");
}
