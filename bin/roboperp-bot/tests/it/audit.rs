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
        audit_gaps: Vec::new(),
        risk_state_present: true,
        safety_state_present: true,
        readiness_snapshot: None,
    }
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
    let documents = AuditDocuments {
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
