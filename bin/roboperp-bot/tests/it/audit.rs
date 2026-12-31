use std::collections::BTreeMap;

use domain::Decimal;
use roboperp_bot::audit::{
    build_bundle, build_input, render_summary, AuditAllocation, AuditCandle, AuditConfig,
    AuditEvent, AuditInput, AuditIntent, SourceRecord,
};
use serde_json::{json, Value};
use telemetry::AuditDocuments;

const FROM: i64 = 1_800_000_000_000;
const TO: i64 = FROM + 86_400_000;

fn dec(value: &str) -> Decimal {
    value.parse().unwrap()
}

fn candle(close_time: i64, high: &str, low: &str, close: &str) -> AuditCandle {
    AuditCandle {
        market: "BTC".into(),
        timeframe: "5m".into(),
        open_time: close_time - 300_000,
        close_time,
        open: dec(close),
        high: dec(high),
        low: dec(low),
        close: dec(close),
        volume: Decimal::from(10),
        observed_at: close_time,
    }
}

#[allow(clippy::too_many_arguments)]
fn event(
    trade_id: &str,
    kind: &str,
    timestamp: i64,
    price: &str,
    fee: &str,
    balance: &str,
    reason: &str,
    realized: Option<&str>,
) -> AuditEvent {
    AuditEvent {
        bot_name: "test-bot".into(),
        network: "testnet".into(),
        mode: "paper".into(),
        event_id: format!("{trade_id}:{kind}"),
        trade_id: trade_id.into(),
        kind: kind.into(),
        market: "BTC".into(),
        direction: "LONG".into(),
        timestamp,
        quote_timestamp: timestamp.saturating_sub(10),
        signal_candle_time: timestamp.saturating_sub(600_000),
        bid: dec("99.99"),
        ask: dec("100"),
        price: dec(price),
        quantity: Decimal::ONE,
        spread: dec("0.01"),
        slippage: Decimal::ZERO,
        fee: dec(fee),
        balance: dec(balance),
        stop: dec("95"),
        target: Some(dec("110")),
        reason: reason.into(),
        realized_pnl: realized.map(dec),
        funding: None,
        exit_price_source: None,
        exit_evidence: None,
        trigger_candle: None,
        funding_unavailable: false,
        candle_unavailable: false,
    }
}

fn intent(trade_id: &str, budget: &str) -> AuditIntent {
    AuditIntent {
        intent_id: format!("intent-{trade_id}"),
        signal_id: format!("signal-{trade_id}"),
        trade_id: trade_id.into(),
        network: "testnet".into(),
        mode: "paper".into(),
        direction: "LONG".into(),
        quantity: Decimal::ONE,
        price: dec("100"),
        stop: dec("95"),
        target: Some(dec("110")),
        approved_trade_budget: Some(dec(budget)),
        state: "PROTECTED".into(),
        filled_quantity: Some(Decimal::ONE),
        filled_price: Some(dec("100")),
        filled_fee: Some(dec("0.05")),
        created_at_ms: FROM + 500,
        updated_at_ms: FROM + 1000,
    }
}

fn sources() -> BTreeMap<String, SourceRecord> {
    let mut sources = BTreeMap::new();
    for name in [
        "journal",
        "intents",
        "risk_state",
        "safety_state",
        "capital_allocations",
        "market_candles",
        "bot",
    ] {
        sources.insert(
            name.to_string(),
            SourceRecord {
                read: true,
                count: 1,
                detail: None,
            },
        );
    }
    sources
}

fn input_with_events(events: Vec<AuditEvent>, intents: Vec<AuditIntent>) -> AuditInput {
    AuditInput {
        venue_history: vec![],
        funding_complete_through: None,
        bot: "test-bot".into(),
        network: "testnet".into(),
        mode: "paper".into(),
        market: Some("BTC".into()),
        day_label: "2027-01-15".into(),
        window_from: FROM,
        window_to: TO,
        generated_at_ms: FROM + 90_000_000,
        config: AuditConfig {
            fee_bps: Some(dec("5")),
            slippage_bps: Some(dec("2")),
            exit_slippage_bps: Some(dec("2")),
            max_daily_loss: Some(dec("0.01")),
            max_daily_trades: Some(6),
            paper_capital_usd: Some(dec("1000")),
            policy_version: Some("perpetual-bot-risk/v1".into()),
            binary_version: "test".into(),
            description: Some(json!({
                "market": "BTC perpetual",
                "venue": "Hyperliquid",
                "network": "Testnet",
                "execution": "Hyperliquid testnet paper simulation",
                "summary": "Simulates protected IOC orders in paper mode.",
                "details": "No orders are sent to the exchange and no API agent signs orders."
            })),
            description_execution: Some("Hyperliquid testnet paper simulation".into()),
        },
        events,
        intents,
        allocations: vec![AuditAllocation {
            effective_from: 0,
            starting_balance_usd: dec("1000"),
        }],
        approved_budgets: BTreeMap::new(),
        funding: Vec::new(),
        candles: Vec::new(),
        seed_capital: Some(dec("1000")),
        mode_sources: vec![("bot_settings".into(), "paper".into())],
        sources: sources(),
        audit_log: vec![],
        audit_late: vec![],
        protection_window_ms: None,
        max_reconnects: None,
        max_http_fallbacks: None,
        audit_gaps: Vec::new(),
        risk_state_present: true,
        safety_state_present: true,
        readiness_snapshot: None,
    }
}

#[test]
fn crossover_exit_divergence_is_reported_by_c02() {
    let bars: Vec<_> = [95.0, 100.0, 94.0]
        .into_iter()
        .enumerate()
        .map(|(index, price)| {
            let open = FROM + index as i64 * 300_000;
            json!({"open_time":open,"close_time":open+300_000,"open":price,
            "high":price+1.0,"low":price-1.0,"close":price,"volume":null})
        })
        .collect();
    let evaluation = ::audit::StrategyExitEvaluatedRecord {
        engine_version: "paper-ema-crossover-exit/v1".into(),
        input: json!({"fast_period":1,"slow_period":2,"interval_ms":300_000,
            "trade_id":"trade","market":"BTC","direction":"long","opened_at":FROM,
            "observed_at_ms":FROM+900_000,"candles":bars}),
        decision: Value::Null,
    };
    let scope = ::audit::AuditScope {
        bot: "test-bot".into(),
        account_ref: "opaque".into(),
        network: "testnet".into(),
        mode: domain::trace::Mode::Paper,
        market: "BTC".into(),
    };
    let mut row = ::audit::AuditRecord::new(
        scope,
        1,
        FROM + 900_000,
        FROM + 900_000,
        1,
        ::audit::AuditEvent::StrategyExitEvaluated(Box::new(evaluation)),
    );
    row.envelope.trade_id = Some("trade".into());
    let mut input = input_with_events(vec![], vec![]);
    input.audit_log.push(row);
    let bundle = build_bundle(&input).unwrap();
    let check = bundle["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "C02")
        .unwrap();
    assert_eq!(check["state"], "fail");
    assert!(check["evidence"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["reason"] == "strategy_exit_decision"));

    let row = input.audit_log.first_mut().unwrap();
    let ::audit::AuditEvent::StrategyExitEvaluated(evaluation) = &mut row.event else {
        panic!("expected strategy exit evaluation");
    };
    evaluation.decision = json!({"trade_id":"trade","market":"BTC",
        "position_direction":"long","candle_closed_at":FROM+900_000});
    let scope = row.envelope.scope.clone();
    row.envelope.seq = 2;
    row.envelope.record_id = "exit-evaluation-2".into();
    let startup = || {
        ::audit::AuditEvent::Startup(::audit::StartupRecord {
            binary_version: "test".into(),
            config_hash: "hash".into(),
            policy_version: None,
        })
    };
    input.audit_log.insert(
        0,
        ::audit::AuditRecord::new(scope.clone(), 1, FROM - 1, FROM - 1, 1, startup()),
    );
    input
        .audit_log
        .push(::audit::AuditRecord::new(scope, 3, TO, TO, 1, startup()));
    let bundle = build_bundle(&input).unwrap();
    let check = bundle["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "C02")
        .unwrap();
    assert_eq!(check["state"], "not_evaluable");
    input.events.push(event(
        "trade", "OPEN", FROM, "100", "0", "1000", "SIGNAL", None,
    ));
    input.events.last_mut().unwrap().direction = "SHORT".into();
    let bundle = build_bundle(&input).unwrap();
    let check = bundle["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "C02")
        .unwrap();
    assert_eq!(check["state"], "fail");
    assert!(check["evidence"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["reason"] == "strategy_exit_position"));
}

fn synthetic_day() -> AuditInput {
    let target_open_at = FROM + 100_000;
    let target_close_at = FROM + 1_000_000;
    let stop_open_at = FROM + 2_000_000;
    let stop_close_at = FROM + 3_000_000;
    let mut target_open = event(
        "target-trade",
        "OPEN",
        target_open_at,
        "100",
        "0.05",
        "999.95",
        "SIGNAL",
        None,
    );
    target_open.exit_price_source = None;
    let mut target_close = event(
        "target-trade",
        "CLOSE",
        target_close_at,
        "110",
        "0.055",
        "1009.895",
        "TARGET",
        Some("9.895"),
    );
    target_close.exit_price_source = Some("trade_ohlc".into());
    target_close.trigger_candle = Some(candle(target_close_at, "111", "100", "110"));
    let stop_open = event(
        "stop-trade",
        "OPEN",
        stop_open_at,
        "100",
        "0.05",
        "1009.845",
        "SIGNAL",
        None,
    );
    let mut stop_close = event(
        "stop-trade",
        "CLOSE",
        stop_close_at,
        "95",
        "0.0475",
        "1004.7975",
        "STOP",
        Some("-5.0975"),
    );
    stop_close.exit_price_source = Some("trade_ohlc".into());
    stop_close.trigger_candle = Some(candle(stop_close_at, "100", "94.5", "95"));
    input_with_events(
        vec![target_open, target_close, stop_open, stop_close],
        vec![intent("target-trade", "5"), intent("stop-trade", "6")],
    )
}

fn check<'a>(bundle: &'a Value, id: &str) -> &'a Value {
    bundle["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["id"] == id)
        .unwrap()
}

#[test]
fn synthetic_day_reports_trade_r_and_price_path_consistency() {
    let input = synthetic_day();
    let bundle = build_bundle(&input).unwrap();
    assert_eq!(bundle["schema"], "daily-audit/v1");
    assert_eq!(bundle["verdict"]["status"], "non_determinabile");

    let trades = bundle["trades"].as_array().unwrap();
    assert_eq!(trades.len(), 2);
    let target = trades
        .iter()
        .find(|trade| trade["trade_id"] == "target-trade")
        .unwrap();
    let stop = trades
        .iter()
        .find(|trade| trade["trade_id"] == "stop-trade")
        .unwrap();
    assert_eq!(target["exit_reason"], "TARGET");
    assert_eq!(stop["exit_reason"], "STOP");
    assert!(target["r"].as_str().unwrap().parse::<Decimal>().unwrap() > Decimal::ZERO);
    assert!(stop["r"].as_str().unwrap().parse::<Decimal>().unwrap() < Decimal::ZERO);
    assert_eq!(target["exit_checks"][0]["path_consistent"], true);
    assert_eq!(stop["exit_checks"][0]["path_consistent"], true);
    assert_eq!(bundle["overview"]["trades"]["closed"], 2);
    assert_eq!(bundle["overview"]["trades"]["wins"], 1);
    assert_eq!(bundle["overview"]["trades"]["losses"], 1);
    assert_eq!(bundle["overview"]["trades"]["opened"], 2);

    assert_eq!(check(&bundle, "C08")["state"], "pass");
    assert_eq!(check(&bundle, "C10")["state"], "pass");
    assert_eq!(check(&bundle, "C14")["state"], "pass");
    assert_eq!(check(&bundle, "C15")["state"], "pass");
    assert_eq!(check(&bundle, "C09")["applicable"], false);
    assert_eq!(check(&bundle, "C09")["state"], "not_applicable");
    assert_eq!(check(&bundle, "C01")["state"], "not_evaluable");

    let summary = render_summary(&bundle).unwrap();
    assert!(summary.contains("non_determinabile"));
    assert!(summary.contains("target-trade"));
    assert!(summary.contains("stop-trade"));

    let repeat = build_bundle(&input).unwrap();
    assert_eq!(bundle, repeat);
}

#[test]
fn missing_exit_price_source_is_a_c08_warning() {
    let mut input = synthetic_day();
    for event in &mut input.events {
        if event.kind == "CLOSE" {
            event.exit_price_source = None;
        }
    }
    let bundle = build_bundle(&input).unwrap();
    let c08 = check(&bundle, "C08");
    assert_eq!(c08["state"], "warn");
    let evidence = c08["evidence"].as_array().unwrap();
    assert!(evidence.iter().any(|row| row["issues"]
        .as_array()
        .unwrap()
        .iter()
        .any(|issue| issue == "missing_exit_price_source")));
    assert!(bundle["verdict"]["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .any(|id| id == "C08"));
}

#[test]
fn contradictory_exit_path_is_a_c08_failure() {
    let mut input = synthetic_day();
    for event in &mut input.events {
        if event.trade_id == "stop-trade" && event.kind == "CLOSE" {
            event.trigger_candle = Some(candle(event.timestamp, "100", "99", "99"));
        }
    }
    let bundle = build_bundle(&input).unwrap();
    assert_eq!(check(&bundle, "C08")["state"], "fail");
    assert_eq!(bundle["verdict"]["status"], "non_conforme");
}

#[test]
fn systematic_cost_deviation_warns_c10() {
    let mut input = synthetic_day();
    for event in &mut input.events {
        if event.kind == "OPEN" {
            event.price = dec("101");
        }
    }
    let bundle = build_bundle(&input).unwrap();
    let c10 = check(&bundle, "C10");
    assert_eq!(c10["state"], "warn");
    assert!(c10["evidence"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["check"] == "entry_slippage"));
}

#[test]
fn budget_overspend_fails_c15_even_when_other_checks_are_missing() {
    let mut input = synthetic_day();
    for intent in &mut input.intents {
        if intent.trade_id == "stop-trade" {
            intent.approved_trade_budget = Some(dec("1"));
        }
    }
    let bundle = build_bundle(&input).unwrap();
    let c15 = check(&bundle, "C15");
    assert_eq!(c15["state"], "fail");
    assert_eq!(bundle["verdict"]["status"], "non_conforme");
    assert!(c15["evidence"][0]["causes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|cause| cause == "stop_or_gap"));
}

#[test]
fn mode_conflict_fails_c14() {
    let mut input = synthetic_day();
    input
        .mode_sources
        .push(("bot_settings".into(), "exchange".into()));
    let bundle = build_bundle(&input).unwrap();
    assert_eq!(check(&bundle, "C14")["state"], "fail");
    assert_eq!(bundle["verdict"]["status"], "non_conforme");
}

#[test]
fn legacy_documents_are_normalized_into_the_audit_input() {
    let mut documents = AuditDocuments {
        bot: Some(json!({
            "_id": "legacy-bot",
            "network": "testnet",
            "settings": {
                "market": "BTC",
                "risk": {"maxDailyLoss": 0.01, "maxDailyTrades": 4},
                "execution": {"mode": "paper", "feeBps": 5, "slippageBps": 2}
            },
            "description": {
                "network": "Testnet",
                "execution": "Hyperliquid testnet paper simulation",
                "summary": "Paper simulation",
                "details": "No orders are sent."
            }
        })),
        execution_events: vec![json!({
            "botName": "legacy-bot",
            "network": "testnet",
            "mode": "paper",
            "eventId": "legacy-open",
            "tradeId": "legacy-trade",
            "type": "OPEN",
            "market": "BTC",
            "direction": "LONG",
            "timestamp": FROM + 10_000,
            "quoteTimestamp": FROM + 9_000,
            "signalCandleTime": FROM - 300_000,
            "bid": 99.9,
            "ask": 100.0,
            "price": 100.0,
            "quantity": 1.0,
            "spread": 0.1,
            "slippage": 0.0,
            "fee": 0.05,
            "balance": 999.95,
            "stop": 95.0,
            "target": 110.0,
            "reason": "SIGNAL",
            "realizedPnl": null
        })],
        execution_intents: vec![json!({
            "_id": "legacy-intent",
            "botName": "legacy-bot",
            "network": "testnet",
            "market": "BTC",
            "mode": "paper",
            "signalId": "sig",
            "tradeId": "legacy-trade",
            "direction": "LONG",
            "quantity": 1.0,
            "price": 100.0,
            "stop": 95.0,
            "target": 110.0,
            "state": "PREPARED",
            "openedAt": FROM + 10_000
        })],
        capital_allocations: vec![json!({
            "botName": "legacy-bot",
            "network": "testnet",
            "market": "BTC",
            "mode": "paper",
            "version": 1,
            "startingBalanceUsd": 1000.0,
            "effectiveFrom": 0
        })],
        market_candles: vec![json!({
            "instrumentId": "hyperliquid:testnet:perpetual:BTC",
            "timeframe": "5m",
            "openTime": FROM - 290_000,
            "closeTime": FROM,
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 2.0,
            "sourceObservedAt": FROM
        })],
        ..AuditDocuments::default()
    };
    let mut other = documents.market_candles.first().unwrap().clone();
    other["instrumentId"] = json!("hyperliquid:mainnet:perpetual:BTC");
    other["close"] = json!(99);
    documents.market_candles.push(other);
    let input = build_input(
        &documents,
        "legacy-bot",
        None,
        None,
        "2027-01-15",
        FROM,
        TO,
        FROM + 90_000_000,
    )
    .unwrap();
    assert_eq!(input.network, "testnet");
    assert_eq!(input.mode, "paper");
    assert_eq!(input.events.len(), 1);
    assert_eq!(input.intents.len(), 1);
    assert_eq!(input.allocations.len(), 1);
    assert_eq!(input.candles.len(), 1);
    assert_eq!(input.candles[0].close, dec("100.5"));
    assert_eq!(input.config.fee_bps, Some(dec("5")));
    assert_eq!(input.config.max_daily_trades, Some(4));
    let bundle = build_bundle(&input).unwrap();
    assert_eq!(bundle["schema"], "daily-audit/v1");
    assert_eq!(check(&bundle, "C14")["state"], "pass");
}

#[test]
fn example_fixture_contains_the_planted_findings() {
    let bundle: Value = serde_json::from_str(include_str!(
        "../../../../fixtures/audit/example/bundle.json"
    ))
    .unwrap();
    assert_eq!(bundle["schema"], "daily-audit/v1");
    assert_eq!(bundle["verdict"]["status"], "non_determinabile");
    assert_eq!(check(&bundle, "C08")["state"], "warn");
    assert!(check(&bundle, "C08")["evidence"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| {
            row["event_id"] == "stop-trade:CLOSE"
                && row["issues"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|issue| issue == "missing_exit_price_source")
        }));
    assert_eq!(check(&bundle, "C10")["state"], "warn");
    assert!(check(&bundle, "C10")["evidence"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| {
            row["event_id"] == "stop-trade:OPEN"
                && row["check"] == "entry_slippage"
                && row["actual_bps"] == "10.000"
                && row["assumed_bps"] == "2"
        }));
    let target = bundle["trades"]
        .as_array()
        .unwrap()
        .iter()
        .find(|trade| trade["trade_id"] == "target-trade")
        .unwrap();
    assert_eq!(target["exit_reason"], "TARGET");
    assert_eq!(target["exit_checks"][0]["path_consistent"], true);
    assert_eq!(bundle["completeness"]["audit_log"]["available"], false);
    assert_eq!(
        bundle["completeness"]["sources"]["market_candles"]["read"],
        false
    );
    assert!(bundle["checks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|check| check["id"] == "C01" && check["state"] == "not_evaluable"));
}

mod tracking {
    use super::*;
    use ::audit::{AuditEvent as E, AuditRecord, AuditScope, OrderOutcomeKind as Outcome};
    fn record(seq: u64, time: i64, e: E) -> AuditRecord {
        AuditRecord::new(
            AuditScope {
                bot: "test-bot".into(),
                account_ref: "opaque".into(),
                network: "testnet".into(),
                mode: domain::trace::Mode::Paper,
                market: "BTC".into(),
            },
            seq,
            time,
            time,
            1,
            e,
        )
    }
    fn blocked(at: i64, short: bool) -> ::audit::AuditRecord {
        let (mut signal, mut quote) = crate::entry_observations(at);
        signal.stop_loss = risk_engine::StopLoss::Distance(5.0);
        signal.take_profit = Some(risk_engine::TakeProfit::RiskMultiple(2.0));
        if short {
            signal.direction = risk_engine::Direction::Short;
            quote.bid = 100.;
            quote.ask = 101.;
        }
        let review = ::audit::EntryReviewedRecord {
            input: json!({"review":{"now_ms":at,"signal":signal,"quote":quote}}),
            assessment: json!({"decision":{"decision":"blocked","reason":"daily_loss_limit"}}),
            policy_version: "test".into(),
        };
        record(1, at, E::EntryReviewed(review)).correlate(Some(&signal.id), None, None, None)
    }

    #[test]
    fn blocked_estimates_use_first_full_candle_and_stop_first_without_affecting_verdict() {
        let mut i = input_with_events(vec![], vec![]);
        i.audit_log = vec![blocked(FROM + 10, false)];
        let before = build_bundle(&i).unwrap();
        assert_eq!(
            before["missed"][0]["estimate"]["result"]["state"],
            "not_evaluable"
        );
        i.candles = vec![
            candle(FROM + 300_000, "120", "99", "100"),
            candle(FROM + 900_000, "115", "99", "100"),
            candle(FROM + 600_000, "110", "95", "100"),
        ];
        let b = build_bundle(&i).unwrap();
        let m = &b["missed"][0];
        assert_eq!(m["kind"], "estimate");
        assert_eq!(m["reason"], "daily_loss_limit");
        assert_eq!(m["estimate"]["result"]["outcome"], "stop");
        assert_eq!(m["estimate"]["result"]["both_touched"], true);
        assert_eq!(m["estimate"]["result"]["candle_open_ms"], FROM + 300_000);
        assert_eq!(b["verdict"], before["verdict"]);
        assert_eq!(b["overview"]["day_pnl"], before["overview"]["day_pnl"]);
        assert!(render_summary(&b).unwrap().contains("Estimate for"));
        i.candles.pop();
        assert_eq!(
            build_bundle(&i).unwrap()["missed"][0]["estimate"]["result"]["reason"],
            "candle_gap"
        );
    }

    #[test]
    fn portfolio_block_uses_correlated_plan_and_rejects_missing_inputs() {
        let mut i = input_with_events(vec![], vec![]);
        let mut entry = blocked(FROM, true);
        let id = entry.envelope.signal_id.clone();
        let E::EntryReviewed(review) = &mut entry.event else {
            panic!()
        };
        review.assessment =
            json!({"decision":{"decision":"allowed","plan":{"price":99,"stop":104,"target":89}}});
        let portfolio = E::PortfolioReviewed(::audit::PortfolioReviewedRecord {
            snapshot: Value::Null,
            reservations: Value::Null,
            limits: json!({}),
            decision: json!({"decision":"blocked","reason":"account_limit"}),
        });
        i.audit_log = vec![
            entry,
            record(2, FROM, portfolio.clone()).correlate(id.as_deref(), None, None, None),
            record(3, FROM, portfolio).correlate(Some("different"), None, None, None),
        ];
        i.candles = vec![
            candle(FROM + 300_000, "102", "89", "99"),
            candle(FROM + 600_000, "108", "98", "100"),
        ];
        let b = build_bundle(&i).unwrap();
        assert_eq!(b["missed"].as_array().unwrap().len(), 2);
        let m = &b["missed"][0];
        assert_eq!(m["stage"], "portfolio");
        assert_eq!(m["estimate"]["result"]["outcome"], "target");
        assert_eq!(m["estimate"]["result"]["gross_r"], "2");
        assert_eq!(
            b["missed"][1]["estimate"]["result"]["state"],
            "not_evaluable"
        );
    }

    #[test]
    fn short_estimate_respects_cutoff_and_does_not_infer_a_fill() {
        let mut i = input_with_events(vec![], vec![]);
        i.audit_log = vec![blocked(FROM, true)];
        i.candles = vec![
            candle(FROM + 300_000, "101", "99", "100"),
            candle(FROM + 600_000, "101", "90", "100"),
        ];
        i.window_to = FROM + 300_000;
        assert_eq!(
            build_bundle(&i).unwrap()["missed"][0]["estimate"]["result"]["outcome"],
            "no_touch"
        );
        i.window_to = FROM + 600_000;
        let b = build_bundle(&i).unwrap();
        assert_eq!(b["missed"][0]["estimate"]["result"]["outcome"], "target");
        assert_eq!(b["overview"]["trades"]["opened"], 0);
    }

    fn ready(value: bool) -> E {
        E::ReadinessChanged(::audit::ReadinessChangedRecord {
            ready: value,
            entries_paused: !value,
            reason: None,
        })
    }
    fn tracked() -> AuditInput {
        let mut i = input_with_events(
            vec![event(
                "trade",
                "OPEN",
                FROM + 120,
                "100",
                "0.05",
                "999.95",
                "SIGNAL",
                None,
            )],
            vec![intent("trade", "5")],
        );
        i.protection_window_ms = Some(50);
        let outcome = |kind| {
            E::OrderOutcome(::audit::OrderOutcomeRecord {
                client_order_id: "client".into(),
                outcome: kind,
                exchange_order_id: None,
                filled_quantity: (kind == Outcome::Filled).then_some(Decimal::ONE),
                filled_price: None,
                fee: None,
                error_class: None,
                settled_at_ms: FROM + 120,
            })
        };
        i.audit_log = vec![
            record(
                1,
                FROM - 200,
                E::Startup(::audit::StartupRecord {
                    binary_version: "test".into(),
                    config_hash: "a".into(),
                    policy_version: None,
                }),
            ),
            record(2, FROM - 100, ready(true)),
            record(
                3,
                FROM + 100,
                E::OrderSubmitted(::audit::OrderSubmittedRecord {
                    client_order_id: "client".into(),
                    side: "buy".into(),
                    quantity: Decimal::ONE,
                    limit_price: dec("101"),
                    reduce_only: false,
                    submitted_at_ms: FROM + 100,
                }),
            ),
            record(4, FROM + 110, outcome(Outcome::Ambiguous)),
            record(5, FROM + 120, outcome(Outcome::Filled)),
            record(
                6,
                FROM + 150,
                E::ProtectionChanged(::audit::ProtectionChangedRecord {
                    trade_id: "trade".into(),
                    generation: 0,
                    stop_trigger: dec("95"),
                    target_trigger: Some(dec("110")),
                    covered_quantity: Decimal::ONE,
                    venue_verified: true,
                    observed_at_ms: FROM + 150,
                }),
            ),
            record(7, FROM + 200, ready(false)),
            record(8, TO, ready(true)),
        ];
        for r in i
            .audit_log
            .iter_mut()
            .filter(|r| (3..=6).contains(&r.envelope.seq))
        {
            *r = r
                .clone()
                .correlate(Some("trade"), Some("intent"), Some("trade"), Some("client"));
        }
        i
    }
    #[test]
    fn boundary_state_and_correlated_durations_exclude_the_next_day() {
        let mut i = tracked();
        i.audit_log.reverse();
        let b = build_bundle(&i).unwrap();
        for code in ["C04", "C06", "C07", "C12", "C13"] {
            assert_eq!(check(&b, code)["state"], "pass", "{code}");
        }
        assert_eq!(b["overview"]["readiness"]["ready_ms"], 200);
        assert_eq!(b["overview"]["readiness"]["not_ready_ms"], TO - FROM - 200);
        assert_eq!(b["trades"][0]["timeline"].as_array().unwrap().len(), 4);
        assert_eq!(b["operations"]["latencies"]["submit_to_fill"]["p95"], 20);
        assert_eq!(
            b["operations"]["latencies"]["fill_to_protection"]["p50"],
            30
        );
        assert_eq!(
            b["operations"]["ambiguous_orders"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(b["completeness"]["seq_range"]["last"], 7);
        i.protection_window_ms = None;
        assert_eq!(
            check(&build_bundle(&i).unwrap(), "C06")["state"],
            "not_evaluable"
        );
    }

    #[test]
    fn failures_are_preserved_even_if_other_checks_lack_data() {
        let mut i = tracked();
        i.audit_log[1].event = ready(false);
        i.audit_log[4].event = i.audit_log[2].event.clone();
        i.audit_log[6].event = E::ConfigChanged(::audit::ConfigChangedRecord {
            config_hash: "b".into(),
            previous_hash: Some("other".into()),
            changes: vec![],
        });
        let b = build_bundle(&i).unwrap();
        for code in ["C04", "C07", "C13"] {
            assert_eq!(check(&b, code)["state"], "fail", "{code}");
        }
        assert_eq!(b["verdict"]["status"], "non_conforme");
        let mut i = tracked();
        i.protection_window_ms = Some(10);
        assert_eq!(check(&build_bundle(&i).unwrap(), "C06")["state"], "fail");
        let late = i.audit_log.remove(3);
        i.audit_late.push(late);
        let b = build_bundle(&i).unwrap();
        assert_eq!(check(&b, "C12")["state"], "fail");
        assert_eq!(
            b["completeness"]["audit_log"]["late_record_ids"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    #[test]
    fn stale_quotes_and_blocked_submissions_have_record_evidence() {
        let mut i = tracked();
        i.audit_log.insert(2,record(3,FROM+90,E::EntryReviewed(::audit::EntryReviewedRecord{
            input:json!({"config":{"max_clock_skew_ms":5},"review":{"now_ms":FROM+90,"quote":{"timestamp":FROM}},"max_data_age_ms":20}),
            assessment:json!({"decision":{"decision":"blocked","reason":"daily_loss_limit"}}),policy_version:"v1".into()
        })).correlate(Some("trade"),None,None,None));
        for r in i.audit_log.iter_mut().skip(3) {
            r.envelope.seq += 1;
            r.envelope.record_id = format!("record-{}", r.envelope.seq);
        }
        let b = build_bundle(&i).unwrap();
        for code in ["C05", "C11"] {
            assert_eq!(check(&b, code)["state"], "fail");
            assert!(check(&b, code)["evidence"][0]["record_id"].is_string());
        }
        assert_eq!(
            b["overview"]["signals"]["blocked_by_reason"]["daily_loss_limit"],
            1
        );
    }
    #[test]
    fn coverage_does_not_extend_readiness_across_a_gap_or_lease_loss() {
        let mut i = tracked();
        i.audit_gaps
            .push(json!({"from_ms":FROM+40,"to_ms":FROM+140,"reason":"offline"}));
        let b = build_bundle(&i).unwrap();
        assert_eq!(b["overview"]["readiness"]["ready_ms"], 40);
        assert_eq!(b["overview"]["readiness"]["unknown_ms"], 160);
        assert_eq!(check(&b, "C12")["state"], "not_evaluable");
        assert_eq!(check(&b, "C04")["state"], "not_evaluable");
        i.audit_gaps.clear();
        i.audit_log[3].envelope.fencing_epoch = 2;
        let b = build_bundle(&i).unwrap();
        assert_eq!(check(&b, "C12")["state"], "fail");
        assert!(!b["completeness"]["audit_log"]["lease_changes"]
            .as_array()
            .unwrap()
            .is_empty());
    }
    #[test]
    fn changed_risk_setting_must_reach_the_next_decision() {
        let mut i = tracked();
        i.audit_log[2].event = E::ConfigChanged(::audit::ConfigChangedRecord {
            config_hash: "next".into(),
            previous_hash: Some("a".into()),
            changes: vec![::audit::ConfigChange {
                field: "/risk/leverage".into(),
                before: Some("1".into()),
                after: Some("2".into()),
            }],
        });
        let review = |leverage| {
            E::EntryReviewed(::audit::EntryReviewedRecord {
                input: json!({"config":{"leverage":leverage}}),
                assessment: json!({}),
                policy_version: "v1".into(),
            })
        };
        i.audit_log[3].event = review(1);
        assert_eq!(check(&build_bundle(&i).unwrap(), "C13")["state"], "fail");
        i.audit_log[3].event = review(2);
        let b = build_bundle(&i).unwrap();
        assert_eq!(check(&b, "C13")["state"], "pass");
        assert_eq!(b["config"]["changes"][0]["config_hash"], "next");
    }
    #[test]
    fn missing_history_does_not_imply_zero_signals_or_compliance() {
        let b = build_bundle(&synthetic_day()).unwrap();
        for code in ["C04", "C05", "C06", "C07", "C11", "C12", "C13"] {
            assert_eq!(check(&b, code)["state"], "not_evaluable", "{code}");
        }
        assert!(b["overview"]["signals"]["generated"].is_null());
        assert_eq!(b["overview"]["readiness"]["unknown_ms"], TO - FROM);
    }
    #[test]
    fn data_quality_uses_window_deltas_and_detects_candle_holes() {
        use domain::trace::{CandleSnapshot, MarketId, PriceSource, Timeframe, TimestampMs};
        let bar = |open| {
            E::CandleObserved(CandleSnapshot {
                market: MarketId("BTC".into()),
                timeframe: Timeframe("5m".into()),
                source: PriceSource("paper".into()),
                open_time: TimestampMs(open),
                close_time: TimestampMs(open + 300000),
                observed_at: TimestampMs(open + 300000),
                open: Decimal::ONE,
                high: Decimal::ONE,
                low: Decimal::ONE,
                close: Decimal::ONE,
                volume: Decimal::ZERO,
            })
        };
        let sample = |n| E::ConnectionObserved {
            snapshot: None,
            reconnects: n,
            http_fallbacks: 1,
            skew_ms: Some(-4),
            max_clock_skew_ms: 10,
            skew_alarms: 0,
        };
        let mut i = input_with_events(vec![], vec![]);
        i.audit_log = vec![
            record(1, FROM - 1, sample(18)),
            record(2, FROM, sample(1)),
            record(3, FROM + 300000, bar(FROM as u64)),
            record(4, FROM + 600000, bar(FROM as u64 + 300000)),
            record(
                5,
                FROM + 600001,
                E::EntryReviewed(::audit::EntryReviewedRecord {
                    input: json!({"config":{"max_clock_skew_ms":5},"review":{"now_ms":FROM+600001,"quote":{"timestamp":FROM+600000}},"max_data_age_ms":20}),
                    assessment: json!({}),
                    policy_version: "v1".into(),
                }),
            ),
            record(6, FROM + 600002, sample(2)),
            record(7, TO, sample(9)),
        ];
        i.max_reconnects = Some(3);
        i.max_http_fallbacks = Some(2);
        let b = build_bundle(&i).unwrap();
        assert_eq!(b["operations"]["reconnects"], 3);
        assert_eq!(b["operations"]["http_fallbacks"], 2);
        assert_eq!(check(&b, "C11")["state"], "pass");
        i.max_reconnects = Some(2);
        assert_eq!(check(&build_bundle(&i).unwrap(), "C11")["state"], "fail");
        i.max_reconnects = Some(3);
        i.audit_log[3].event = bar(FROM as u64 + 600000);
        let b = build_bundle(&i).unwrap();
        assert_eq!(check(&b, "C11")["state"], "fail");
        assert_eq!(b["operations"]["candle_gaps"][0]["from"], FROM + 300000);
    }
}

#[test]
fn audit_day_cli_dispatches_and_validates_thresholds_before_connecting() {
    for (extra, expected) in [
        (
            vec!["--max-reconnects", "0", "--protection-window-ms", "100"],
            "ROBOPER_DATABASE_URL is required",
        ),
        (
            vec!["--protection-window-ms", "0"],
            "invalid protection window",
        ),
        (
            vec!["--max-http-fallbacks", "-1"],
            "invalid --max-http-fallbacks",
        ),
    ] {
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .args(["audit", "day", "--bot", "test-bot", "--day", "2026-12-26"])
            .args(extra)
            .env_remove("ROBOPER_DATABASE_URL")
            .output()
            .unwrap();
        assert!(!result.status.success());
        let err = String::from_utf8_lossy(&result.stderr);
        assert!(err.contains(expected), "{err}");
    }
}

#[tokio::test]
async fn exchange_reconciliation_spans_midnight_and_requires_complete_history() {
    use domain::model::{
        ClientOrderId, FundingCharge, ProtectiveFill, ReconciliationFill, Symbol, Timestamp,
        VenueBoundary, VenueHistory,
    };
    use exchange_port::ExecutionClient;
    use mock_exchange::MockExchange;
    let venue = MockExchange::default();
    let symbol = Symbol::from("BTC");
    let client = ClientOrderId("stop".into());
    let midnight = chrono::DateTime::from_timestamp_millis(FROM)
        .unwrap()
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let day = TO - FROM;
    let start = midnight - day;
    let end = midnight + day;
    let mut open = event(
        "trade",
        "OPEN",
        midnight - 20_000,
        "100",
        "0.1",
        "1000",
        "entry",
        None,
    );
    open.quantity = Decimal::TWO;
    let mut partial = event(
        "trade",
        "REDUCE",
        midnight,
        "101",
        "0.05",
        "1001",
        "stop",
        Some("1"),
    );
    partial.event_id = "scope:protection:7".into();
    let close = event(
        "trade",
        "CLOSE",
        midnight + 20_000,
        "102",
        "0.05",
        "1003",
        "target",
        Some("2"),
    );
    let mut fills = vec![ReconciliationFill {
        tid: 1,
        oid: 1,
        at_ms: open.timestamp,
        signed_size: open.quantity,
        price: open.price,
        fee: open.fee,
    }];
    for (tid, e) in [(7, &partial), (8, &close)] {
        venue.add_protective_fill(
            "BTC",
            ProtectiveFill {
                tid,
                client_order_id: client.clone(),
                order_id: tid,
                price: e.price,
                size: e.quantity,
                fee: e.fee,
                closed_pnl: Decimal::ONE,
                time: Timestamp(e.timestamp as u64),
                price_source: domain::trace::ExitPriceSource::VenueFill,
                trigger_candle: None,
            },
        );
    }
    for f in venue
        .protective_fills(&symbol, Timestamp(start as u64), &[client])
        .await
        .unwrap()
    {
        let fill = ReconciliationFill {
            tid: f.tid,
            oid: f.order_id,
            at_ms: f.time.0 as i64,
            signed_size: -f.size,
            price: f.price,
            fee: f.fee,
        };
        fills.extend([fill.clone(), fill]);
    }
    let mut input = input_with_events(vec![open, partial, close], vec![]);
    input.mode = "exchange".into();
    input.mode_sources.clear();
    for e in &mut input.events {
        e.mode = input.mode.clone();
    }
    input.window_from = start;
    input.window_to = end;
    input.generated_at_ms = end + 100;
    let mut previous = VenueBoundary {
        at_ms: start - 1,
        size: Decimal::ZERO,
    };
    for (at_ms, size) in [
        (midnight - 10_000, Decimal::TWO),
        (midnight + 10_000, Decimal::ONE),
        (midnight + 30_000, Decimal::ZERO),
        (end, Decimal::ZERO),
    ] {
        let boundary = VenueBoundary { at_ms, size };
        let batch = fills
            .iter()
            .filter(|f| f.at_ms > previous.at_ms && f.at_ms <= at_ms)
            .cloned()
            .collect();
        input.venue_history.push(VenueHistory {
            scope: "bot:opaque".into(),
            start: previous,
            end: boundary.clone(),
            received_ms: at_ms + 1,
            fill_pages: 1,
            fills: batch,
            funding_pages: 1,
            funding_from_ms: at_ms - day,
            funding: vec![],
        });
        previous = boundary;
    }
    let c09 = |i: &AuditInput| check(&build_bundle(i).unwrap(), "C09").clone();
    input.funding_complete_through = Some(midnight - 1);
    assert_eq!(c09(&input)["state"], "not_evaluable");
    venue.add_funding(
        "BTC",
        FundingCharge {
            charge_time: Timestamp(midnight as u64),
            amount: dec("-0.2"),
        },
    );
    // The following poll first sees the settlement from midnight.
    let late = input
        .venue_history
        .iter_mut()
        .find(|h| h.end.at_ms == midnight + 30_000)
        .unwrap();
    late.funding = venue
        .funding_charges(&symbol, Timestamp(midnight as u64), Timestamp(end as u64))
        .await
        .unwrap();
    input.funding.push(roboperp_bot::audit::AuditFunding {
        trade_id: "trade".into(),
        settled_at: midnight,
        amount: dec("-0.2"),
    });
    input.funding_complete_through = Some(end);
    let whole = c09(&input);
    assert_eq!(whole["state"], "pass", "{whole}");
    let mut left = input.clone();
    left.window_to = midnight;
    let mut right = input.clone();
    right.window_from = midnight;
    let (a, b) = (c09(&left), c09(&right));
    assert_eq!(a["state"], "pass");
    assert_eq!(b["state"], "pass");
    assert_eq!(
        a["evidence"][0]["venue"]["closing"],
        b["evidence"][0]["venue"]["opening"]
    );
    for key in ["executions", "funding"] {
        let rows = |v: &Value| v["evidence"][0]["venue"][key].as_array().unwrap().clone();
        assert_eq!([rows(&a), rows(&b)].concat(), rows(&whole));
    }
    let mut missing = input.clone();
    missing.venue_history.remove(1);
    assert_eq!(c09(&missing)["state"], "not_evaluable");
    input.events.first_mut().unwrap().fee += Decimal::ONE;
    assert_eq!(c09(&input)["state"], "fail");
    input.venue_history.first_mut().unwrap().fill_pages = 0;
    assert_eq!(c09(&input)["state"], "not_evaluable");
}

#[test]
fn exchange_history_must_match_checkpoint_account_and_as_of_time() {
    use domain::model::{VenueBoundary, VenueHistory};
    use roboperp_bot::recorder::venue_scope;
    let id = "bot:testnet:BTC:exchange:alpha";
    let mut docs = AuditDocuments {
        execution_leases: vec![json!({"_id":id,"checkpoint":{"risk":{
            "scope":{"bot_name":"bot","network":"testnet","market":"BTC","mode":"exchange","account":"alpha"},
            "day":null,"approved_budgets":{},"events":[],"funding":[],"funding_complete_through":TO,
            "capital_epochs":[],"net_transfers":"0","seed_capital":"1000"
        }}})],
        venue_history: vec![VenueHistory {
            scope: venue_scope("bot", "bot:testnet:BTC:exchange:beta"),
            start: VenueBoundary {
                at_ms: FROM - 1,
                size: Decimal::ZERO,
            },
            end: VenueBoundary {
                at_ms: TO,
                size: Decimal::ZERO,
            },
            received_ms: TO + 1,
            fill_pages: 1,
            funding_pages: 1,
            funding_from_ms: FROM,
            funding: vec![],
            fills: vec![],
        }],
        ..Default::default()
    };
    let state = |docs: &AuditDocuments, at| {
        let input = build_input(docs, "bot", None, None, "day", FROM, TO, at).unwrap();
        check(&build_bundle(&input).unwrap(), "C09")["state"].clone()
    };
    assert_eq!(state(&docs, TO + 1), "not_evaluable");
    docs.venue_history.first_mut().unwrap().scope = venue_scope("bot", id);
    assert_eq!(state(&docs, TO), "not_evaluable");
    assert_eq!(state(&docs, TO + 1), "pass");
}

#[test]
fn daily_reports_preserve_verdict_coverage_and_finding_references() {
    for (case, expected, failures) in [
        ("example", "non_determinabile", vec![]),
        (
            "violations",
            "non_conforme",
            vec!["C02", "C04", "C06", "C15"],
        ),
    ] {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/audit")
            .join(case);
        let read = |file: &str| std::fs::read_to_string(root.join(file)).unwrap();
        let bundle: Value = serde_json::from_str(&read("bundle.json")).unwrap();
        assert_eq!(render_summary(&bundle).unwrap(), read("summary.md"));
        let verdict = &bundle["verdict"];
        assert_eq!(verdict["status"], expected);
        assert_eq!(verdict["failing"], json!(failures));
        assert!(!verdict["not_evaluable"].as_array().unwrap().is_empty());

        let report = read("report.md");
        let sections: Vec<_> = report
            .split("## ")
            .skip(1)
            .map(|s| s.split_once('\n').unwrap())
            .collect();
        assert_eq!(
            sections.iter().map(|(title, _)| *title).collect::<Vec<_>>(),
            [
                "Esito",
                "Rispetto della logica",
                "Problemi",
                "Perché è andata così",
                "Cosa correggere",
                "Cosa ha funzionato",
                "Limiti"
            ]
        );
        assert!(sections[0].1.trim().starts_with(&format!("**{expected}**")));
        let rows: Vec<_> = sections[1]
            .1
            .lines()
            .filter(|s| s.starts_with("| C"))
            .collect();
        assert_eq!(rows.len(), 15);
        for (i, row) in rows.iter().enumerate() {
            let id = format!("C{:02}", i + 1);
            let c = check(&bundle, &id);
            let coverage = &c["coverage"];
            let applicable = c["applicable"].as_bool().unwrap();
            let state = c["state"].as_str().unwrap();
            let cells: Vec<_> = row.split('|').map(str::trim).collect();
            assert_eq!(cells[1], id);
            assert_eq!(cells[3], if applicable { "sì" } else { "no" });
            assert_eq!(cells[4], format!("`{state}`"));
            let partial = if applicable && coverage["complete"] == false {
                " parziale"
            } else {
                ""
            };
            assert_eq!(
                cells[5],
                format!(
                    "{}/{}{partial}",
                    coverage["evaluated"], coverage["required"]
                )
            );
            if matches!(state, "fail" | "warn") {
                let problem = sections[2]
                    .1
                    .lines()
                    .find(|line| line.starts_with(&format!("- **{id} ")))
                    .unwrap();
                let evidence = c["evidence"].as_array().unwrap();
                assert!(!evidence.is_empty());
                for item in evidence {
                    let reference = ["record_id", "event_id", "trade_id"]
                        .iter()
                        .find_map(|key| item[*key].as_str())
                        .unwrap();
                    assert!(
                        problem.contains(&format!("`{reference}`")),
                        "{id}: {reference}"
                    );
                }
            }
        }
    }
}

#[test]
fn violations_report_explains_the_four_failures_even_with_partial_admission_history() {
    let bundle: Value = serde_json::from_str(include_str!(
        "../../../../fixtures/audit/violations/bundle.json"
    ))
    .unwrap();
    let problems = include_str!("../../../../fixtures/audit/violations/report.md")
        .split("## Problemi")
        .nth(1)
        .unwrap()
        .split("##")
        .next()
        .unwrap();
    let timeline = bundle["trades"][0]["timeline"].as_array().unwrap();
    let admission = check(&bundle, "C04");
    assert_eq!(admission["coverage"]["complete"], false);
    let pause = timeline
        .windows(2)
        .find(|pair| pair[1]["record_id"] == admission["evidence"][0]["record_id"])
        .unwrap();
    assert_eq!(pause[0]["detail"]["entries_paused"], true);
    assert!(problems.contains(pause[0]["record_id"].as_str().unwrap()));
    assert!(problems.contains("entries_paused=true"));

    let decision = &check(&bundle, "C02")["evidence"][0];
    let reasons = |side: &str| {
        decision[side]["diagnostics"]["reason_codes"]
            .as_array()
            .unwrap()
    };
    let extra = reasons("recorded")
        .iter()
        .find(|code| !reasons("replayed").contains(code))
        .unwrap();
    assert!(problems.contains(extra.as_str().unwrap()));

    let protection = check(&bundle, "C06");
    let verified = timeline
        .iter()
        .find(|row| row["record_id"] == protection["evidence"][0]["record_id"])
        .unwrap();
    assert!(problems.contains(&format!(
        "{} ms contro {} ms",
        verified["elapsed_ms"], protection["thresholds"]["window_ms"]
    )));
    let loss = &check(&bundle, "C15")["evidence"][0];
    assert!(problems.contains(&format!(
        "{} supera il budget {}",
        loss["loss"].as_str().unwrap(),
        loss["budget"].as_str().unwrap()
    )));
}

#[test]
fn scheduled_failure_identifies_the_job_without_forwarding_database_errors() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
        .args(["audit", "daily", "--bot", "example"])
        .env_remove("ROBOPER_DATABASE_URL")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let notice = String::from_utf8(output.stderr).unwrap();
    assert!(notice.contains("example"));
    assert!(notice.contains("UTC"));
    assert!(!notice.contains("ROBOPER_DATABASE_URL"));
}
