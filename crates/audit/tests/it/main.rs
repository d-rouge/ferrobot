#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    clippy::indexing_slicing
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use audit::{
    AuditError, AuditEvent, AuditGapRecord, AuditRecord, AuditScope, AuditSink, AuditSpool,
    ConfigChange, ConfigChangedRecord, EntryReviewedRecord, ErrorClassifiedRecord, EvaluationKind,
    ExitReviewedRecord, IntentTransitionRecord, MemorySink, OperatorCommandRecord,
    OrderOutcomeKind, OrderOutcomeRecord, OrderSubmittedRecord, PortfolioReviewedRecord,
    ProtectionChangedRecord, ReadinessChangedRecord, ReconStateChangedRecord, SpoolConfig,
    StartupRecord, StrategyEvaluatedRecord,
};
use domain::model::Timestamp;
use domain::strategy::{
    Decision, Diagnostics, Readiness, StepInput, StrategyActivation, StrategyAnchor,
    StrategyCandle, StrategyIdentity,
};
use domain::trace::{
    AccountSource, CursorId, ErrorClass, ErrorShape, Mode, ReconState, StrategyId, Timeframe,
};
use domain::Decimal;
use serde_json::json;

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "roboperp-audit-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scope() -> AuditScope {
    AuditScope {
        bot: "audit-bot".into(),
        account_ref: "acct-ref-1".into(),
        network: "testnet".into(),
        mode: Mode::Paper,
        market: "BTC".into(),
    }
}

fn startup(version: &str) -> AuditEvent {
    AuditEvent::Startup(StartupRecord {
        binary_version: version.into(),
        config_hash: "hash-1".into(),
        policy_version: Some("perpetual-bot-risk/v1".into()),
    })
}

fn record(seq: u64, recorded_at_ms: i64) -> AuditRecord {
    AuditRecord::new(
        scope(),
        seq,
        recorded_at_ms,
        recorded_at_ms,
        3,
        startup("0.1.0"),
    )
}

fn strategy_record() -> StrategyEvaluatedRecord {
    let candle = StrategyCandle {
        id: CursorId("BTC|5m|1800000000000".into()),
        open_time: Timestamp(1_800_000_000_000),
        close_time: Timestamp(1_800_000_300_000),
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: 100.5,
        volume: 10.0,
    };
    let input = StepInput {
        candle,
        secondary: BTreeMap::new(),
        trade: None,
        pending_entry: None,
        recent: Default::default(),
        rejections: Vec::new(),
    };
    let decision = Decision {
        actions: Vec::new(),
        diagnostics: Diagnostics {
            regime: Some("TREND".into()),
            module: Some("ema-atr".into()),
            reason_codes: vec!["no_pullback".into()],
            indicators: BTreeMap::from([("atr".into(), 1.25)]),
        },
        readiness: Readiness::Ready,
    };
    let primary = CursorId("BTC|5m|1800000000000".into());
    let identity = StrategyIdentity {
        strategy_id: StrategyId("ema-atr-pullback".into()),
        content_hash: "content-hash".into(),
        parameter_hash: "parameter-hash".into(),
        descriptor_hash: "descriptor-hash".into(),
        engine_version: "0.1.0".into(),
        anchor: StrategyAnchor {
            primary: primary.clone(),
            secondary: BTreeMap::from([(
                Timeframe("15m".into()),
                CursorId("BTC|15m|1800000000000".into()),
            )]),
        },
    };
    let activation = StrategyActivation {
        activation_id: "activation-1".into(),
        activation_open: Timestamp(1_800_000_000_000),
        identity,
        warmup_start: None,
    };
    StrategyEvaluatedRecord {
        activation,
        candle_id: primary,
        engine_version: "0.1.0".into(),
        strategy_content_hash: "content-hash".into(),
        parameter_hash: "parameter-hash".into(),
        descriptor_hash: "descriptor-hash".into(),
        parameters: json!({"fast_period": 8}),
        anchor: StrategyAnchor {
            primary: CursorId("BTC|5m|1800000000000".into()),
            secondary: BTreeMap::new(),
        },
        canonical_state_before: None,
        state_hash_before: "before".into(),
        state_hash_after: "after".into(),
        state_reference: Some("checkpoint-1".into()),
        evaluation_kind: EvaluationKind::Operational,
        step_input: input,
        decision,
    }
}

fn all_events() -> Vec<AuditEvent> {
    vec![
        startup("0.1.0"),
        AuditEvent::ConnectionObserved {
            snapshot: None,
            reconnects: 1,
            http_fallbacks: 2,
            skew_ms: Some(-12),
            max_clock_skew_ms: 1000,
            skew_alarms: 0,
        },
        AuditEvent::CandleObserved(domain::trace::CandleSnapshot {
            market: domain::trace::MarketId("BTC".into()),
            timeframe: Timeframe("5m".into()),
            source: domain::trace::PriceSource("paper".into()),
            open_time: domain::trace::TimestampMs(0),
            close_time: domain::trace::TimestampMs(300000),
            observed_at: domain::trace::TimestampMs(300001),
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ZERO,
        }),
        AuditEvent::StrategyEvaluated(Box::new(strategy_record())),
        AuditEvent::StrategyExitEvaluated(Box::new(audit::StrategyExitEvaluatedRecord {
            engine_version: "paper-ema-crossover-exit/v1".into(),
            input: json!({"market":"BTC"}),
            decision: serde_json::Value::Null,
        })),
        AuditEvent::EntryReviewed(EntryReviewedRecord {
            input: json!({"signal": "signal-1"}),
            assessment: json!({"decision": "allowed"}),
            policy_version: "perpetual-bot-risk/v1".into(),
        }),
        AuditEvent::PortfolioReviewed(PortfolioReviewedRecord {
            snapshot: json!({"account_value_usd": 1000.0}),
            reservations: json!({"count": 0}),
            limits: json!({"max_open_positions": 1}),
            decision: json!({"allowed": true}),
        }),
        AuditEvent::ExitReviewed(ExitReviewedRecord {
            input: json!({"event_id": "exit-1"}),
            decision: json!({"decision": "hold"}),
            policy_version: "perpetual-bot-risk/v1".into(),
        }),
        AuditEvent::OrderSubmitted(OrderSubmittedRecord {
            client_order_id: "0xclient".into(),
            side: "buy".into(),
            quantity: Decimal::ONE,
            limit_price: Decimal::from(100),
            reduce_only: false,
            submitted_at_ms: 1000,
        }),
        AuditEvent::OrderOutcome(OrderOutcomeRecord {
            client_order_id: "0xclient".into(),
            outcome: OrderOutcomeKind::Filled,
            exchange_order_id: Some(7),
            filled_quantity: Some(Decimal::ONE),
            filled_price: Some(Decimal::from(100)),
            fee: Some(Decimal::new(5, 2)),
            error_class: None,
            settled_at_ms: 1100,
        }),
        AuditEvent::ProtectionChanged(ProtectionChangedRecord {
            trade_id: "trade-1".into(),
            generation: 1,
            stop_trigger: Decimal::from(95),
            target_trigger: Some(Decimal::from(110)),
            covered_quantity: Decimal::ONE,
            venue_verified: true,
            observed_at_ms: 1200,
        }),
        AuditEvent::IntentTransition(IntentTransitionRecord {
            intent_id: "intent-1".into(),
            from: Some("prepared".into()),
            to: "protected".into(),
            reason: Some("venue_confirmed".into()),
            occurred_at_ms: 1200,
        }),
        AuditEvent::ReconStateChanged(ReconStateChangedRecord {
            state: ReconState::VerifiedPosition,
            reason: Some("verified".into()),
            position_size: Some(Decimal::ONE),
            open_protective_orders: Some(2),
            source: Some(AccountSource::Venue),
        }),
        AuditEvent::ReadinessChanged(ReadinessChangedRecord {
            ready: true,
            reason: None,
            entries_paused: false,
        }),
        AuditEvent::ErrorClassified(ErrorClassifiedRecord {
            shape: ErrorShape::Transport,
            classification: ErrorClass::Retryable,
            operation: "subscribe_candles".into(),
            message: "venue timeout".into(),
            cause_chain: vec!["timeout".into()],
        }),
        AuditEvent::OperatorCommand(OperatorCommandRecord {
            command: "stop".into(),
            actor: Some("operator".into()),
            reason: Some("maintenance".into()),
        }),
        AuditEvent::ConfigChanged(ConfigChangedRecord {
            config_hash: "hash-2".into(),
            previous_hash: Some("hash-1".into()),
            changes: vec![ConfigChange {
                field: "risk.max_daily_loss".into(),
                before: Some("0.05".into()),
                after: Some("0.01".into()),
            }],
        }),
        AuditEvent::AuditGap(AuditGapRecord {
            from_ms: 1000,
            to_ms: 2000,
            reason: "spool_saturated".into(),
            dropped_records: 2,
            last_confirmed_seq: Some(4),
            last_confirmed_record_id: Some("record-4".into()),
        }),
    ]
}

#[test]
fn every_record_variant_round_trips() {
    for (index, event) in all_events().into_iter().enumerate() {
        let record = AuditRecord::new(
            scope(),
            index as u64 + 1,
            1_800_000_000_000 + index as i64,
            1_800_000_000_000 + index as i64,
            2,
            event,
        )
        .correlate(
            Some("signal-1"),
            Some("intent-1"),
            Some("trade-1"),
            Some("0xclient"),
        );
        let kind = record.event.kind();
        let line = record.to_json_line().unwrap();
        let parsed = AuditRecord::from_json_line(&line).unwrap();
        assert_eq!(parsed, record);
        assert_eq!(parsed.event.kind(), kind);
    }
}

#[test]
fn spool_preserves_order_after_reopening() {
    let dir = TempDir::new("order");
    let path = dir.join("spool.ndjson");
    let config = SpoolConfig::new(8, 512 * 1024).unwrap();
    let first = record(1, 1000);
    let second = record(2, 2000);
    let third = record(3, 3000);
    {
        let mut spool = AuditSpool::open(&path, config).unwrap();
        spool.push(first.clone()).unwrap();
        spool.push(second.clone()).unwrap();
        spool.push(third.clone()).unwrap();
        assert_eq!(spool.len(), 3);
        assert!(!spool.is_saturated());
    }
    let mut reopened = AuditSpool::open(&path, config).unwrap();
    assert_eq!(reopened.len(), 3);
    assert_eq!(
        reopened.read_all().unwrap(),
        vec![first.clone(), second.clone(), third.clone()]
    );
    assert!(reopened.take_recovery_gap(10_000).unwrap().is_none());
    reopened.push(record(4, 4000)).unwrap();
    drop(reopened);
    let reopened = AuditSpool::open(&path, config).unwrap();
    let records = reopened.read_all().unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(records[0].envelope.seq, 1);
    assert_eq!(records[3].envelope.seq, 4);
    assert!(records
        .windows(2)
        .all(|pair| pair[0].envelope.seq < pair[1].envelope.seq));
}

#[test]
fn saturation_and_restart_emit_one_uncertain_interval_gap() {
    let dir = TempDir::new("saturation");
    let path = dir.join("spool.ndjson");
    let config = SpoolConfig::new(2, 512 * 1024).unwrap();
    let first = record(1, 1000);
    let second = record(2, 2000);
    {
        let mut spool = AuditSpool::open(&path, config).unwrap();
        spool.push(first.clone()).unwrap();
        spool.push(second.clone()).unwrap();
        assert!(matches!(spool.push(record(3, 3000)), Err(AuditError(_))));
        assert!(matches!(spool.push(record(4, 4000)), Err(AuditError(_))));
        assert!(spool.is_saturated());
    }
    let mut reopened = AuditSpool::open(&path, config).unwrap();
    assert!(reopened.is_saturated());
    assert_eq!(reopened.read_all().unwrap(), vec![first, second]);
    let gap = reopened
        .take_recovery_gap(5000)
        .unwrap()
        .expect("saturated spool must emit an audit gap");
    assert_eq!(gap.from_ms, 3000);
    assert_eq!(gap.to_ms, 5000);
    assert_eq!(gap.reason, "spool_saturated");
    assert_eq!(gap.dropped_records, 2);
    assert_eq!(gap.last_confirmed_seq, Some(2));
    assert_eq!(
        gap.last_confirmed_record_id.as_deref(),
        Some("audit-bot:testnet:paper:BTC:2")
    );
    assert!(reopened.take_recovery_gap(6000).unwrap().is_none());
    drop(reopened);

    // The marker is cleared durably: a later restart does not emit it twice.
    let mut reopened = AuditSpool::open(&path, config).unwrap();
    assert!(!reopened.is_saturated());
    assert!(reopened.take_recovery_gap(7000).unwrap().is_none());
    reopened.clear().unwrap();
    let gap_record = AuditRecord::new(scope(), 3, 5100, 5100, 3, AuditEvent::AuditGap(gap));
    reopened.push(gap_record).unwrap();
    drop(reopened);
    let reopened = AuditSpool::open(&path, config).unwrap();
    let records = reopened.read_all().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].event.kind(), "audit_gap");
}

#[test]
fn spool_bit_limit_saturates_without_writing_the_rejected_record() {
    let dir = TempDir::new("bytes");
    let path = dir.join("spool.ndjson");
    let line_len = record(1, 1000).to_json_line().unwrap().len() as u64;
    let config = SpoolConfig::new(100, line_len + 10).unwrap();
    let mut spool = AuditSpool::open(&path, config).unwrap();
    spool.push(record(1, 1000)).unwrap();
    assert!(spool.push(record(2, 2000)).is_err());
    assert_eq!(spool.read_all().unwrap().len(), 1);
    assert!(spool.is_saturated());
    let gap = spool.take_recovery_gap(3000).unwrap().unwrap();
    assert_eq!(gap.from_ms, 2000);
    assert_eq!(gap.to_ms, 3000);
}

#[test]
fn malformed_spool_file_returns_an_error() {
    let dir = TempDir::new("malformed");
    let path = dir.join("spool.ndjson");
    std::fs::write(&path, "{\"schema_version\":\"audit/v1\"").unwrap();
    assert!(AuditSpool::open(&path, SpoolConfig::default()).is_err());
}

#[test]
fn memory_sink_is_idempotent_and_rejects_conflicts() {
    let mut sink = MemorySink::new();
    let first = record(1, 1000);
    sink.append(first.clone()).unwrap();
    sink.append(first.clone()).unwrap();
    assert_eq!(sink.len(), 1);
    let mut conflicting = first.clone();
    if let AuditEvent::Startup(startup) = &mut conflicting.event {
        startup.binary_version = "9.9.9".into();
    }
    assert!(sink.append(conflicting).is_err());
    let duplicate_seq = AuditRecord::new(scope(), 1, 2000, 2000, 3, startup("0.2.0"));
    assert!(sink.append(duplicate_seq).is_err());
    sink.append(record(2, 2000)).unwrap();
    assert_eq!(sink.records().len(), 2);

    let mut limited = MemorySink::with_limit(1).unwrap();
    limited.append(record(1, 1000)).unwrap();
    assert!(limited.append(record(2, 2000)).is_err());
}

#[test]
fn hostile_audit_inputs_are_rejected() {
    assert!(AuditRecord::from_json_line("{\"schema_version\":\"audit/v1\"").is_err());
    let mut huge = String::from("{\"schema_version\":\"audit/v1\",\"record_id\":\"");
    huge.push_str(&"x".repeat(300 * 1024));
    assert!(AuditRecord::from_json_line(&huge).is_err());
    let mut bad = record(1, 1000);
    if let AuditEvent::Startup(startup) = &mut bad.event {
        startup.binary_version = "x".repeat(2_000);
    }
    assert!(bad.validate().is_err());
    let unknown = AuditRecord::from_json_line(
        r#"{"schema_version":"audit/v1","record_id":"r","scope":{"bot":"b","account_ref":"a","network":"testnet","mode":"paper","market":"BTC"},"seq":1,"recorded_at_ms":1,"observed_at_ms":1,"fencing_epoch":1,"event":{"kind":"unknown"}}"#,
    );
    assert!(unknown.is_err());
}
