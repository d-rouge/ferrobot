#![allow(clippy::expect_used)]

use std::collections::BTreeMap;

use domain::strategy::{
    Action, ActionKind, ActionRejection, DataRequirements, Decision, Diagnostics, EntryExecution,
    ExecutionCapabilities, ExitOutcome, PartialExit, PendingEntryContext, Readiness, RecentExit,
    RecentTradeSummary, ReduceSize, RegimeChangePolicy, StepInput, StopSpec, StrategyAnchor,
    StrategyCandle, StrategyCapabilities, StrategyDescriptor, StrategyIdentity, TargetSpec,
    TradeContext, TrailingPolicy,
};
use domain::trace::{CursorId, Direction, StrategyId, Timeframe};
use domain::{Decimal, Timestamp};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::json;

fn round_trip<T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug>(value: &T) {
    let json = serde_json::to_string(value).expect("serialize strategy contract");
    let decoded: T = serde_json::from_str(&json).expect("deserialize strategy contract");
    assert_eq!(decoded, *value);
}

fn candle(timeframe: &str, open: u64, close: u64) -> StrategyCandle {
    StrategyCandle {
        id: CursorId(format!("BTC-PERP|{timeframe}|{open}")),
        open_time: Timestamp(open),
        close_time: Timestamp(close),
        open: 100.0,
        high: 102.0,
        low: 99.0,
        close: 100.123_456_789_012_34,
        volume: 1.5,
    }
}

#[test]
fn step_input_round_trips_market_data_and_execution_feedback() {
    let quantity = Decimal::new(123_456_789_012_345_678, 18);
    let input = StepInput {
        candle: candle("15m", 2_700_000, 3_600_000),
        secondary: BTreeMap::from([(Timeframe("1h".into()), vec![candle("1h", 0, 3_600_000)])]),
        trade: Some(TradeContext {
            trade_id: "trade-1".into(),
            direction: Direction::Long,
            origin_module: Some("pullback".into()),
            entry_price: 99.5,
            initial_quantity: quantity + quantity,
            remaining_quantity: quantity,
            current_stop: 98.0,
            current_target: Some(104.0),
            initial_risk: 1.5,
            favorable_extreme: 102.0,
            adverse_extreme: 99.0,
            partial_exits: vec![PartialExit {
                candle_id: CursorId("BTC-PERP|15m|1800000".into()),
                price: 101.5,
                quantity,
            }],
        }),
        pending_entry: Some(PendingEntryContext {
            price: 99.5,
            age_candles: 1,
            remaining_quantity: quantity,
        }),
        recent: RecentTradeSummary {
            last_exit: Some(RecentExit {
                candle_id: CursorId("BTC-PERP|15m|900000".into()),
                direction: Direction::Short,
                outcome: ExitOutcome::Stop,
            }),
            trades_opened_today_utc: 2,
            consecutive_losses: 1,
        },
        rejections: vec![ActionRejection {
            action: ActionKind::UpdateProtection,
            reason: "stop_would_loosen".into(),
        }],
    };

    round_trip(&input);
    let wire = serde_json::to_value(&input).expect("serialize step input");
    assert_eq!(
        wire.pointer("/trade/remaining_quantity"),
        Some(&json!("0.123456789012345678"))
    );
    assert_eq!(
        wire.pointer("/rejections/0/action"),
        Some(&json!("update_protection"))
    );
}

#[test]
fn decisions_round_trip_each_action_and_a_not_ready_noop() {
    let actions = [
        Action::Enter {
            direction: Direction::Long,
            signal_id: "signal-1".into(),
            stop: StopSpec::Distance(1.25),
            target_policy: Some(TargetSpec::RiskMultiple(2.0)),
            execution: EntryExecution::ProtectedIoc,
            reason: "pullback".into(),
        },
        Action::Enter {
            direction: Direction::Short,
            signal_id: "signal-2".into(),
            stop: StopSpec::Price(102.0),
            target_policy: None,
            execution: EntryExecution::PostOnlyLimit {
                price: 100.0,
                ttl_candles: 2,
            },
            reason: "retest".into(),
        },
        Action::UpdateProtection {
            stop: None,
            target: Some(TargetSpec::Price(103.0)),
            trailing_policy: Some(TrailingPolicy { distance: 0.75 }),
        },
        Action::Reduce {
            size: ReduceSize::Fraction(0.5),
            reason: "first_target".into(),
        },
        Action::Reduce {
            size: ReduceSize::Quantity(Decimal::new(25, 2)),
            reason: "position_limit".into(),
        },
        Action::Exit {
            reason: "regime_change".into(),
        },
        Action::CancelEntry {
            reason: "setup_invalidated".into(),
        },
    ];
    for action in actions {
        let wire = serde_json::to_value(&action).expect("serialize action");
        let kind = serde_json::to_value(action.kind()).expect("serialize action kind");
        assert_eq!(wire.get("kind"), Some(&kind));
        round_trip(&Decision {
            actions: vec![action],
            diagnostics: Diagnostics::default(),
            readiness: Readiness::Ready,
        });
    }

    round_trip(&Decision {
        actions: vec![],
        diagnostics: Diagnostics::default(),
        readiness: Readiness::NotReady {
            reason: "warmup".into(),
        },
    });
}

#[test]
fn strategy_descriptor_and_identity_round_trip() {
    let strategy_id = StrategyId("pullback".into());
    let primary = Timeframe("15m".into());
    let secondary = Timeframe("1h".into());
    round_trip(&StrategyDescriptor {
        strategy_id: strategy_id.clone(),
        primary,
        secondary: vec![secondary.clone()],
        history_bars: 200,
        max_lookback: 50,
        indicators: BTreeMap::from([("ema".into(), "1.0.0".into())]),
        primitives: BTreeMap::from([("cross_up".into(), "1.0.0".into())]),
        capabilities: StrategyCapabilities {
            data: DataRequirements { volume: true },
            exec: ExecutionCapabilities {
                protection_update: true,
                trailing: true,
                partial_exit: true,
                post_only_limit: false,
            },
        },
        parameters: json!({"properties": {"period": {
            "type": "integer", "minimum": 1, "default": 50, "unit": "candles"
        }}}),
        regime_change_policy: Some(RegimeChangePolicy::EntryBound),
    });
    round_trip(&StrategyIdentity {
        strategy_id,
        content_hash: "a".repeat(64),
        parameter_hash: "b".repeat(64),
        descriptor_hash: "c".repeat(64),
        engine_version: "1.0.0".into(),
        anchor: StrategyAnchor {
            primary: CursorId("BTC-PERP|15m|3600000".into()),
            secondary: BTreeMap::from([(secondary, CursorId("BTC-PERP|1h|0".into()))]),
        },
    });
}

#[test]
fn strategy_decision_has_canonical_json_bytes() {
    let decision = Decision {
        actions: vec![Action::Reduce {
            size: ReduceSize::Quantity(Decimal::new(123_456_789_012_345_678, 18)),
            reason: "first_target".into(),
        }],
        diagnostics: Diagnostics {
            indicators: BTreeMap::from([
                ("\u{e000}".into(), 1e-7),
                ("\u{1f600}".into(), 1e-6),
                ("z".into(), -0.0),
            ]),
            ..Diagnostics::default()
        },
        readiness: Readiness::Ready,
    };
    // UTF-16 sorts the supplementary-plane key before the BMP private-use key.
    // The JCS number format also normalizes negative zero.
    let expected = concat!(
        r#"{"actions":[{"kind":"reduce","reason":"first_target","size":{"kind":"quantity","value":"0.123456789012345678"}}],"#,
        r#""diagnostics":{"indicators":{"z":0,"😀":0.000001,""#,
        "\u{e000}",
        r#"":1e-7},"module":null,"reason_codes":[],"regime":null},"readiness":{"status":"ready"}}"#,
    );

    let canonical = serde_json_canonicalizer::to_vec(&decision).expect("canonical decision");
    assert_eq!(canonical, expected.as_bytes());
    let decoded: Decision = serde_json::from_slice(&canonical).expect("decode canonical decision");
    assert_eq!(decoded, decision);
    assert_eq!(
        serde_json_canonicalizer::to_vec(&decoded).expect("canonical re-encoding"),
        canonical
    );
}
