use super::*;
use ::audit::{AuditEvent, AuditRecord, AuditScope, AuditSpool, SpoolConfig};
use roboperp_bot::{
    controller_http::ControllerRouter,
    qualification::Clock,
    recorder::{scope, Recorder, UNAVAILABLE},
};
use serde_json::json;
use std::{fs, path::PathBuf};
use telemetry::{AuditStore, MongoStore};

struct Fixed(i64);
impl Clock for Fixed {
    fn now_ms(&self) -> i64 {
        self.0
    }
}

fn fixture(label: &str) -> (PathBuf, AuditScope) {
    let name = format!(
        "d5-{label}-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    (
        std::env::temp_dir().join(&name),
        scope(&name, "testnet", "BTC", "private-account", Mode::Paper),
    )
}

fn read(dir: &std::path::Path) -> Vec<AuditRecord> {
    let path = fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|s| s == "ndjson"))
        .unwrap();
    AuditSpool::open(path, SpoolConfig::default())
        .unwrap()
        .read_all()
        .unwrap()
}

#[tokio::test]
async fn strategy_exit_records_replayable_decision_inputs() {
    let (dir, key) = fixture("strategy-exit-gap");
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config).unwrap();
    feed_strategy_exit_warmup(&runtime);
    open_paper_trade(&runtime).await;
    let rec = Recorder::spawn(
        key,
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let runtime = runtime.with_audit(Some(rec.clone()));
    for (index, price) in [95.0, 100.0, 94.0].into_iter().enumerate() {
        let open = PAPER_ENTRY_CLOSE + index as i64 * PROTECTION_INTERVAL;
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: open + PROTECTION_INTERVAL,
                    open: price,
                    high: price + 1.0,
                    low: price - 1.0,
                    close: price,
                },
                open + PROTECTION_INTERVAL,
            )
            .unwrap();
    }
    let at = PAPER_ENTRY_CLOSE + 3 * PROTECTION_INTERVAL;
    assert!(matches!(
        runtime
            .on_book("exit", &paper_quote(94, 95), at, None)
            .await
            .unwrap()
            .outcome,
        PaperActionOutcome::StrategyClose { .. }
    ));
    rec.shutdown().await;
    let rows = read(&dir);
    assert!(rows.iter().any(
        |row| matches!(&row.event, AuditEvent::StrategyExitEvaluated(evaluation)
        if evaluation.engine_version == "paper-ema-crossover-exit/v1"
            && evaluation.input["observed_at_ms"] == json!(at)
            && evaluation.input["candles"].as_array().is_some_and(|bars| bars.len() == 5)
            && evaluation.decision["candle_closed_at"] == json!(at))
    ));
    assert!(!rows.iter().any(|row| matches!(&row.event, AuditEvent::AuditGap(gap) if gap.reason == "strategy_exit_replay_unavailable")));
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn strategy_exit_records_no_signal_once_for_an_unchanged_candle() {
    let (dir, key) = fixture("exit-no-signal");
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config).unwrap();
    feed_strategy_exit_warmup(&runtime);
    open_paper_trade(&runtime).await;
    let rec = Recorder::spawn(
        key,
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let runtime = runtime.with_audit(Some(rec.clone()));
    let at = PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL;
    runtime
        .feed_candle(
            "5m",
            Candle {
                open_time: PAPER_ENTRY_CLOSE,
                close_time: at,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
            },
            at,
        )
        .unwrap();
    runtime
        .on_book("first", &paper_quote(99, 100), at, None)
        .await
        .unwrap();
    runtime
        .on_book("second", &paper_quote(99, 100), at + 1, None)
        .await
        .unwrap();
    rec.shutdown().await;
    let rows = read(&dir);
    let evaluations: Vec<_> = rows
        .iter()
        .filter_map(|row| match &row.event {
            AuditEvent::StrategyExitEvaluated(evaluation) => Some(evaluation),
            _ => None,
        })
        .collect();
    assert_eq!(evaluations.len(), 1);
    assert!(evaluations.first().unwrap().decision.is_null());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn strategy_exit_reemits_original_evaluation_after_restart() {
    let (dir1, key1) = fixture("exit-gap-first");
    let (dir2, key2) = fixture("exit-gap-resume");
    let (dir3, key3) = fixture("exit-gap-legacy");
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    feed_strategy_exit_warmup(&runtime);
    open_paper_trade(&runtime).await;
    let first = Recorder::spawn(
        key1,
        &json!({}),
        None,
        dir1.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let runtime = runtime.with_audit(Some(first.clone()));
    for (index, price) in [95.0, 100.0, 94.0].into_iter().enumerate() {
        let open = PAPER_ENTRY_CLOSE + index as i64 * PROTECTION_INTERVAL;
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: open + PROTECTION_INTERVAL,
                    open: price,
                    high: price + 1.0,
                    low: price - 1.0,
                    close: price,
                },
                open + PROTECTION_INTERVAL,
            )
            .unwrap();
    }
    let at = PAPER_ENTRY_CLOSE + 3 * PROTECTION_INTERVAL;
    let mut thin = paper_quote(94, 95);
    thin.bid_size = Decimal::new(4, 1);
    assert!(matches!(
        runtime
            .on_book("partial", &thin, at, None)
            .await
            .unwrap()
            .outcome,
        PaperActionOutcome::StrategyReduce { .. }
    ));
    let snapshot = runtime.to_json().unwrap();
    assert!(snapshot.contains("paper-ema-crossover-exit/v1"));
    first.shutdown().await;
    let second = Recorder::spawn(
        key2,
        &json!({}),
        None,
        dir2.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let restored = PaperRuntime::from_json(config.clone(), &snapshot)
        .unwrap()
        .with_audit(Some(second.clone()));
    assert!(matches!(
        restored
            .on_book("resume", &paper_quote(94, 95), at + 1, None)
            .await
            .unwrap()
            .outcome,
        PaperActionOutcome::StrategyClose { .. }
    ));
    second.shutdown().await;
    let rows = read(&dir2);
    assert!(rows.iter().any(
        |row| matches!(&row.event, AuditEvent::StrategyExitEvaluated(evaluation)
        if evaluation.input["observed_at_ms"] == json!(at)
            && evaluation.decision["candle_closed_at"] == json!(at)
            && row.envelope.observed_at_ms == at + 1)
    ));
    assert!(!rows.iter().any(|row| matches!(&row.event, AuditEvent::AuditGap(gap) if gap.reason == "strategy_exit_replay_unavailable")));
    let mut legacy: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
    legacy["pending_strategy_exit"]
        .as_object_mut()
        .unwrap()
        .remove("evaluation");
    let third = Recorder::spawn(
        key3,
        &json!({}),
        None,
        dir3.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let legacy = PaperRuntime::from_json(config, &legacy.to_string())
        .unwrap()
        .with_audit(Some(third.clone()));
    assert!(matches!(
        legacy
            .on_book("legacy-resume", &paper_quote(94, 95), at + 1, None)
            .await
            .unwrap()
            .outcome,
        PaperActionOutcome::StrategyClose { .. }
    ));
    third.shutdown().await;
    assert!(read(&dir3).iter().any(|row| matches!(&row.event, AuditEvent::AuditGap(gap) if gap.reason == "strategy_exit_replay_unavailable")));
    fs::remove_dir_all(dir1).unwrap();
    fs::remove_dir_all(dir2).unwrap();
    fs::remove_dir_all(dir3).unwrap();
}

#[tokio::test]
async fn offline_commands_are_ordered_and_redacted_before_spooling() {
    let (dir, key) = fixture("commands");
    let settings = json!({"risk":{"leverage":2},"token":"private-token"});
    let rec = Recorder::spawn(
        key.clone(),
        &settings,
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let router =
        ControllerRouter::new(&key.bot, settings.clone(), None, None).with_audit(Some(rec));
    let stop = json!({"reason":"maintenance","actor":"private-user"});
    assert_eq!(
        router.handle("POST", "/stop", Some(&stop), NOW).await.0,
        200
    );
    let change = json!({"original":settings,"settings":{"risk":{"leverage":3,"fee_bps":"private-value"},"secret":"private-token"}});
    assert_eq!(
        router
            .handle("PUT", "/settings", Some(&change), NOW)
            .await
            .0,
        200
    );
    let start = json!({"reason":format!("{} private-key","x".repeat(4096))});
    let (_, response) = router.handle("POST", "/start", Some(&start), NOW).await;
    assert_eq!(response.get("pauseReason"), Some(&json!(UNAVAILABLE)));
    router.shutdown_audit().await;
    let rows = read(&dir);
    assert_eq!(rows.len(), 6);
    assert!(
        matches!(&rows[2].event,AuditEvent::ReadinessChanged(r) if !r.ready && r.entries_paused)
    );
    assert!(
        matches!(&rows[5].event,AuditEvent::ReadinessChanged(r) if !r.ready && r.reason.as_deref()==Some(UNAVAILABLE))
    );
    assert!(rows
        .windows(2)
        .all(|pair| pair[0].envelope.seq + 1 == pair[1].envelope.seq));
    assert!(rows.iter().all(|row| row.envelope.recorded_at_ms == NOW));
    assert!(!serde_json::to_string(&rows).unwrap().contains("private-"));
    assert!(matches!(&rows[0].event, AuditEvent::Startup(_)));
    assert!(
        matches!(&rows[1].event,AuditEvent::OperatorCommand(c) if c.command=="/stop" && c.reason.as_deref()==Some("maintenance") && c.actor.is_none())
    );
    assert!(
        matches!(&rows[3].event,AuditEvent::ConfigChanged(c) if c.changes.len()==1 && c.changes[0].field=="/risk/leverage" && c.previous_hash.as_ref()!=Some(&c.config_hash))
    );
    assert!(
        matches!(&rows[4].event,AuditEvent::OperatorCommand(c) if c.reason.as_deref()==Some("redacted"))
    );
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn protections_settle_during_mongo_and_spool_outage() {
    for capacity in [1, 10] {
        let (dir, key) = fixture("stop");
        let runtime = PaperRuntime::new(paper_runtime_config()).unwrap();
        open_paper_trade(&runtime).await;
        let rec = Recorder::spawn(
            key.clone(),
            &json!({}),
            None,
            dir.clone(),
            SpoolConfig::new(capacity, 65536).unwrap(),
            Arc::new(Fixed(NOW)),
        )
        .unwrap();
        let rt = Arc::new(runtime.with_audit(Some(rec.clone())));
        let router = ControllerRouter::new(&key.bot, json!({}), None, Some(rt.clone()))
            .with_audit(Some(rec));
        router.handle("POST", "/start", None, NOW).await;
        assert!(rt.entries_paused());
        let next = PAPER_ENTRY_CLOSE + ENTRY_INTERVAL;
        rt.feed_candle(
            "15m",
            Candle {
                open_time: PAPER_ENTRY_CLOSE,
                close_time: next,
                open: 100.,
                high: 101.,
                low: 99.,
                close: 100.,
            },
            next,
        )
        .unwrap();
        let blocked = rt
            .on_signal(
                "blocked",
                &paper_signal(PAPER_ENTRY_CLOSE, next),
                &paper_quote(99, 100),
                next,
                None,
            )
            .await
            .unwrap();
        assert!(
            matches!(blocked.outcome, PaperActionOutcome::Blocked{reason} if reason==UNAVAILABLE)
        );
        let stop = next + PROTECTION_INTERVAL;
        rt.feed_candle(
            "5m",
            Candle {
                open_time: next,
                close_time: stop,
                open: 99.,
                high: 101.,
                low: 88.,
                close: 95.,
            },
            stop,
        )
        .unwrap();
        let result = rt
            .on_book("stop", &paper_quote(99, 100), stop, None)
            .await
            .unwrap();
        assert!(matches!(
            result.outcome,
            PaperActionOutcome::ProtectiveSettled { .. }
        ));
        assert!(rt.position().is_none());
        router.shutdown_audit().await;
        let rows = read(&dir);
        let expected = [
            "startup",
            "operator_command",
            "readiness_changed",
            "candle_observed",
            "candle_observed",
            "order_outcome",
        ];
        assert_eq!(
            rows.iter().map(|r| r.event.kind()).collect::<Vec<_>>(),
            expected.iter().take(capacity).copied().collect::<Vec<_>>()
        );
        if capacity > 1 {
            let AuditEvent::CandleObserved(c) = &rows[4].event else {
                panic!("missing protective candle")
            };
            assert_eq!(c.close_time.0, stop as u64);
            assert_eq!(c.observed_at.0, stop as u64);
            assert_eq!(c.source.0, "paper_no_volume");
        }
        fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires an isolated local MongoDB replica set"]
async fn unclosed_session_and_saturated_spool_recover_into_daily_bundle() {
    let store = MongoStore::connect(&std::env::var("MONGODB_URI").unwrap())
        .await
        .unwrap();
    let (dir, key) = fixture("restart");
    let now = chrono::Utc::now().timestamp_millis();
    let id = AuditStore::lease_id(&key).unwrap();
    let audit = store.audit_store().await.unwrap();
    let lease = store
        .acquire_lease(&id, "old", 60000, now - 2000)
        .await
        .unwrap();
    audit.begin_session(&key, &lease, now - 2000).await.unwrap();
    let first = AuditRecord::new(
        key.clone(),
        1,
        now - 1000,
        now - 1000,
        lease.epoch,
        AuditEvent::Startup(::audit::StartupRecord {
            binary_version: "test".into(),
            config_hash: "test".into(),
            policy_version: None,
        }),
    );
    audit.append(&lease, &first).await.unwrap();
    // Simulate lease loss without the clean session marker.
    store
        .release_lease(&id, "old", lease.epoch, now)
        .await
        .unwrap();
    let rec = Recorder::spawn(
        key.clone(),
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::new(1, 65536).unwrap(),
        Arc::new(Fixed(now - 500)),
    )
    .unwrap();
    let router = ControllerRouter::new(&key.bot, json!({}), None, None).with_audit(Some(rec));
    router.handle("POST", "/stop", None, now).await;
    router.shutdown_audit().await;
    assert_eq!(read(&dir).len(), 1);
    let recovered = Recorder::spawn(
        key.clone(),
        &json!({}),
        Some(store.clone()),
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(now)),
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        while recovered.blocked() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    recovered.shutdown().await;
    assert!(read(&dir).is_empty());
    assert_eq!(audit.cursor(&key).await.unwrap(), 3);
    let docs = store
        .load_audit_documents(&key.bot, now - 3000, now + 1)
        .await
        .unwrap();
    let input = roboperp_bot::audit::build_input(
        &docs,
        &key.bot,
        None,
        None,
        "2026-12-24",
        now - 3000,
        now + 1,
        now + 1,
    )
    .unwrap();
    let bundle = roboperp_bot::audit::build_bundle(&input).unwrap();
    assert_eq!(
        bundle.pointer("/completeness/audit_log/gap_count"),
        Some(&json!(1))
    );
    assert_eq!(
        bundle.pointer("/completeness/gaps/0/from_ms"),
        Some(&json!(now - 1000))
    );
    assert_eq!(
        bundle.pointer("/completeness/gaps/0/to_ms"),
        Some(&json!(now))
    );
    assert!(store
        .load_audit_documents(&key.bot, now - 3000, now - 1000)
        .await
        .unwrap()
        .audit_gaps
        .is_empty());
    assert!(store
        .load_audit_documents(&key.bot, now, now + 1000)
        .await
        .unwrap()
        .audit_gaps
        .is_empty());
    let next = store
        .acquire_lease(&id, "clean", 60000, now + 1)
        .await
        .unwrap();
    let (_, unfinished) = audit.begin_session(&key, &next, now + 1).await.unwrap();
    assert_eq!(unfinished, None);
    audit.finish_session(&key, &next).await.unwrap();
    store
        .release_lease(&id, "clean", next.epoch, now + 2)
        .await
        .unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn hostile_paper_mongo_startup_spools_without_driver_panics() {
    for uri in [
        "mongodb://127.0.0.1:1/offline?directConnection=true&serverSelectionTimeoutMS=100",
        "mongodb://[invalid",
    ] {
        let (dir, _) = fixture("hostile");
        let mut child = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .args([
                "--mode",
                "paper",
                "--listen",
                "127.0.0.1:0",
                "--clock",
                "event",
            ])
            .env("ROBOPER_AUDIT_DIR", &dir)
            .env("MONGODB_URI", uri)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        writeln!(stdin, "{}", paper_cli_start()).unwrap();
        writeln!(
            stdin,
            "{}",
            json!({"event":"pause","paused":true,"reason":"maintenance"})
        )
        .unwrap();
        drop(stdin);
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        // Tokio background tasks can panic without a non-zero process exit.
        assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
        let records = read(&dir);
        assert!(matches!(&records[0].event, AuditEvent::Startup(_)));
        assert!(matches!(&records[1].event, AuditEvent::ReadinessChanged(r) if !r.ready));
        assert!(
            matches!(&records[2].event,AuditEvent::OperatorCommand(c) if c.reason.as_deref()==Some("maintenance"))
        );
        fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn daily_loss_and_open_reviews_replay_from_spool() {
    let (dir, key) = fixture("review");
    let recorder = Recorder::spawn(
        key,
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW + 1)),
    )
    .unwrap();
    let mut rt = runtime();
    rt.set_audit(Some(recorder.clone()));
    let capital = Decimal::from(1000);
    rt.open_day(NOW, capital, Decimal::from(100), capital)
        .unwrap();
    rt.mark_funding_complete_through(Timestamp(NOW as u64))
        .unwrap();
    let (signal, quote) = entry_observations(NOW);
    let assessment = rt
        .review_entry(&signal, &quote, NOW, None, capital, false, false)
        .unwrap();
    assert!(matches!(
        assessment.decision,
        RiskDecision::Blocked {
            reason: "daily_loss_limit"
        }
    ));
    let exit = ExitReview {
        trigger: RiskTrigger::Book,
        event_id: "book-update".into(),
        now_ms: NOW,
        quote_as_of_ms: NOW,
        protection_as_of_ms: NOW,
        position: OpenRiskPosition {
            trade_id: "open-trade".into(),
            market: "BTC".into(),
            direction: RiskDirection::Long,
            quantity: Decimal::ONE,
            entry_price: Decimal::from(100),
            net_cash_pnl: Decimal::ZERO,
            approved_trade_budget: Decimal::from(10),
            size_decimals: 5,
        },
        executable_close_price: Decimal::from(75),
        stop_trigger: Decimal::from(95),
        stop_covered_quantity: Decimal::ONE,
        next_funding_debit_per_unit: Decimal::ZERO,
        action_pending: false,
    };
    rt.review_open(&exit).unwrap();
    recorder.shutdown().await;
    let rows = read(&dir);
    let policy = |v: &serde_json::Value| {
        PerpetualRisk::new(
            serde_json::from_value(v["config"].clone()).unwrap(),
            v["max_data_age_ms"].as_i64().unwrap(),
        )
        .unwrap()
    };
    let AuditEvent::EntryReviewed(entry) = &rows[1].event else {
        panic!("missing entry")
    };
    let review: EntryReview = serde_json::from_value(entry.input["review"].clone()).unwrap();
    let replay = policy(&entry.input).review_entry(&review).unwrap();
    assert_eq!(json!(replay), entry.assessment);
    assert!(matches!(
        replay.decision,
        RiskDecision::Blocked {
            reason: "daily_loss_limit"
        }
    ));
    assert_eq!(rows[1].envelope.signal_id.as_ref(), Some(&signal.id));
    assert_eq!(rows[1].envelope.observed_at_ms, NOW);
    assert_eq!(rows[1].envelope.recorded_at_ms, NOW + 1);
    let AuditEvent::ExitReviewed(record) = &rows[2].event else {
        panic!("missing exit")
    };
    let review: ExitReview = serde_json::from_value(record.input["review"].clone()).unwrap();
    assert_eq!(
        json!(policy(&record.input).review_open(&review).unwrap()),
        record.decision
    );
    assert_eq!(
        rows[2].envelope.trade_id.as_ref(),
        Some(&exit.position.trade_id)
    );
    let replayed = replay_report(rows.clone(), NOW + 1, NOW + 2);
    assert_eq!(replay_state(&replayed, "C03"), "pass");
    assert_eq!(replayed["conformance"]["risk"]["matching"], 2);
    let mut edited = rows.clone();
    let AuditEvent::ExitReviewed(r) = &mut edited[2].event else {
        panic!()
    };
    r.decision = json!({"decision":"hold"});
    let mismatch = replay_report(edited, NOW + 1, NOW + 2);
    assert_eq!(replay_state(&mismatch, "C03"), "fail");
    assert_eq!(
        mismatch["conformance"]["risk"]["details"][0]["record_id"],
        rows[2].envelope.record_id
    );
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn replay_ema_steps_from_archived_state_including_warmup_and_no_signal() {
    use roboperp_bot::strategy_runtime::{evaluate_ema_atr, EmaAtrCache, LocalCheckpoints};
    use sha2::{Digest, Sha256};
    use strategies::{
        ema_atr::{EmaAtrBlock, EmaAtrState},
        runtime::Strategy,
        EmaAtrPullback, EMA_ATR_DEFAULTS,
    };
    let (dir, key) = fixture("steps");
    let rec = Recorder::spawn(
        key,
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC").unwrap();
    let settings = super::strategy_runtime::SETTINGS;
    let (trend, mut entry) = super::strategy_runtime::ema_history();
    let mut cache = EmaAtrCache::default();
    cache.set_audit(Some(rec.clone()));
    let store = LocalCheckpoints::default();
    let signal = evaluate_ema_atr(&strategy, settings, &trend, &entry, NOW, &store, &mut cache)
        .await
        .unwrap()
        .signal
        .unwrap();
    for i in 0..2 {
        entry.push(strategies::Candle {
            open_time: NOW + i * 300000,
            close_time: NOW + (i + 1) * 300000,
            open: 115.,
            high: 121.,
            low: 114.,
            close: 115.,
            volume: None,
        });
    }
    evaluate_ema_atr(
        &strategy,
        settings,
        &trend,
        &entry,
        NOW + 600000,
        &store,
        &mut cache,
    )
    .await
    .unwrap();
    rec.shutdown().await;
    let rows = read(&dir);
    let mut state: Option<EmaAtrState> = None;
    let mut kinds = std::collections::BTreeSet::new();
    let mut no_signal = false;
    let mut correlated = false;
    let digest = |v: &EmaAtrState| {
        format!(
            "{:x}",
            Sha256::digest(serde_json_canonicalizer::to_vec(v).unwrap())
        )
    };
    for row in rows.iter().skip(1) {
        let AuditEvent::StrategyEvaluated(r) = &row.event else {
            panic!("expected strategy step")
        };
        if let Some(text) = &r.canonical_state_before {
            state = Some(serde_json::from_str(text).unwrap());
        }
        let before = state.as_ref().unwrap();
        assert_eq!(digest(before), r.state_hash_before);
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(serde_json_canonicalizer::to_vec(&r.parameters).unwrap())
            ),
            r.parameter_hash
        );
        let params: roboperp_bot::strategy_runtime::StrategyExecutionSettings =
            serde_json::from_value(r.parameters["execution"].clone()).unwrap();
        let entry_ms = r.parameters["entry_ms"].as_i64().unwrap();
        let strategy = EmaAtrPullback::with_timeframes(
            serde_json::from_value(r.parameters["periods"].clone()).unwrap(),
            r.parameters["market"].as_str().unwrap(),
            r.parameters["trend_ms"].as_i64().unwrap(),
            entry_ms,
        )
        .unwrap();
        let anchor = r
            .anchor
            .primary
            .0
            .rsplit('|')
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        let bars = (r.activation.activation_open.0 - anchor) / entry_ms as u64;
        let block = EmaAtrBlock::new(
            strategy,
            bars.try_into().unwrap(),
            params.entry_history_bars,
            params.trend_history_bars,
            params.stop_atr_multiple,
            params.target_r_multiple,
        )
        .unwrap();
        let (after, decision) = block.step(before, &r.step_input, &Ok(None)).unwrap();
        assert_eq!(decision, r.decision);
        assert_eq!(digest(&after), r.state_hash_after);
        state = Some(after);
        correlated |= row.envelope.signal_id.as_ref() == Some(&signal.id);
        no_signal |=
            r.decision.actions.is_empty() && !r.decision.diagnostics.reason_codes.is_empty();
        kinds.insert(json!(r.evaluation_kind).to_string());
    }
    assert!(no_signal && correlated);
    assert_eq!(kinds.len(), 3);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated local MongoDB replica set"]
async fn portfolio_block_replays_without_the_account_or_reservation_key() {
    use risk_engine::{evaluate_account_risk_at, AccountRiskLimits, PortfolioDecision};
    use roboperp_bot::account_guard::{
        reserve_account_risk, AccountGuardRequest, AccountGuardScope,
    };
    let (dir, mut key) = fixture("portfolio");
    key.mode = Mode::Exchange;
    let rec = Recorder::spawn(
        key.clone(),
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let store = MongoStore::connect(&std::env::var("MONGODB_URI").unwrap())
        .await
        .unwrap();
    let account = format!("private-{}", key.bot);
    let request = AccountGuardRequest {
        audit: Some((&rec, "entry-signal")),
        scope: AccountGuardScope {
            bot_name: &key.bot,
            venue: "hyperliquid",
            network: "testnet",
            account: &account,
            scope_id: "private-scope",
        },
        reservation_id: "private-reservation",
        notional_usd: 200.,
        margin_usd: 20.,
        limits: AccountRiskLimits {
            max_notional_usd: 100.,
            max_margin_utilization: 1.,
            max_open_positions: 4,
            max_daily_loss_pct: 0.,
        },
        daily_start_equity_usd: Some(1000.),
        daily_net_transfers_usd: 5.,
        now_ms: 1_700_000_000_000,
        max_snapshot_age_ms: 30000,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        reservation_ttl_ms: 60000,
        lock_ttl_ms: 5000,
    };
    let outcome = reserve_account_risk(
        &store,
        &mock_exchange::MockExchange::default(),
        &request,
        async |_, _| Ok(Decimal::ZERO),
    )
    .await
    .unwrap();
    assert!(matches!(
        outcome.decision,
        PortfolioDecision::Blocked {
            reason: "account_notional_limit"
        }
    ));
    rec.shutdown().await;
    let rows = read(&dir);
    assert!(!serde_json::to_string(&rows).unwrap().contains("private-"));
    let AuditEvent::PortfolioReviewed(r) = &rows[1].event else {
        panic!("missing guard")
    };
    let v = &r.snapshot;
    let decision = evaluate_account_risk_at(
        &serde_json::from_value(v["account"].clone()).unwrap(),
        &serde_json::from_value(r.reservations.clone()).unwrap(),
        v["notional_usd"].as_f64().unwrap(),
        v["margin_usd"].as_f64().unwrap(),
        &serde_json::from_value(r.limits.clone()).unwrap(),
        v["daily_start_equity_usd"].as_f64(),
        v["daily_net_transfers_usd"].as_f64().unwrap(),
        v["now_ms"].as_i64().unwrap(),
        v["max_snapshot_age_ms"].as_i64().unwrap(),
        v["max_clock_skew_ms"].as_i64().unwrap(),
    );
    assert_eq!(json!(decision), r.decision);
    assert_eq!(rows[1].envelope.signal_id.as_deref(), Some("entry-signal"));
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn off_grid_observation_does_not_poison_the_retry_queue() {
    use domain::model::{Candle, Symbol, Timeframe, Timestamp};
    use domain::trace::PriceSource;
    let (dir, key) = fixture("grid");
    let rec = Recorder::spawn(
        key,
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    for open in [1, 900_000] {
        let c = Candle {
            symbol: Symbol::from("BTC"),
            timeframe: Timeframe("15m".into()),
            open_time: Timestamp(open),
            close_time: Timestamp(open + 899_999),
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ONE,
            source: PriceSource("exchange".into()),
            observed_at: Timestamp(open + 900_000),
        };
        rec.exchange_candle(&c, open + 900_000);
    }
    rec.shutdown().await;
    let rows = read(&dir);
    assert_eq!(rows.len(), 2);
    let AuditEvent::CandleObserved(c) = &rows[1].event else {
        panic!("missing valid exchange candle")
    };
    assert_eq!(c.open_time.0, 900_000);
    assert_eq!(c.close_time, c.observed_at);
    assert_eq!(rows[1].envelope.seq, rows[0].envelope.seq + 1);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn lost_ack_is_reconciled_without_resubmitting_the_entry() {
    use super::qualification_mocks::{MockPersistence, MockVenue, SharedLog, TestClock};
    use ::audit::OrderOutcomeKind;
    use roboperp_bot::qualification::{
        cleanup_run, maintain_exchange, run_exchange_entry, ExchangeEntry, QualificationScope,
        RunTracker,
    };
    let (dir, mut key) = fixture("lost");
    key.mode = Mode::Exchange;
    let rec = Recorder::spawn(
        key.clone(),
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let scope = QualificationScope {
        audit: Some(rec.clone()),
        bot: &key.bot,
        account: "private-account",
        network: "testnet",
        market: "BTC",
        owner: "test",
        epoch: 1,
    };
    let log = Arc::new(SharedLog::default());
    let mut venue = MockVenue::new(log.clone());
    venue.execution = Some(mock_exchange::MockExchange::new(
        Decimal::from(1000),
        Decimal::ZERO,
    ));
    venue.state.lock().unwrap().ambiguous_entry = true;
    let db = MockPersistence {
        log,
        checkpoint: Mutex::new(None),
        daily_start_equity: Mutex::new(None),
    };
    let clock = TestClock::fixed(NOW);
    let mut tracker = RunTracker::default();
    let mut signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
    signal.stop_loss = StopLoss::Distance(10.);
    let mut config = risk_config();
    config.leverage = 1.;
    let entry = ExchangeEntry {
        signal: &signal,
        config: &config,
        capital: Decimal::from(1000),
        portfolio_limits: risk_engine::AccountRiskLimits {
            max_notional_usd: 1000.,
            max_margin_utilization: 1.,
            max_open_positions: 1,
            max_daily_loss_pct: 0.05,
        },
        entries_paused: false,
        operator_paused: None,
    };
    let error = run_exchange_entry(&venue, &db, &clock, &scope, &mut tracker, &entry)
        .await
        .unwrap_err();
    assert!(error.contains("ambiguous"), "{error}");
    for _ in 0..2 {
        maintain_exchange(&venue, &db, &clock, &scope, &config, entry.capital, true)
            .await
            .unwrap();
    }
    cleanup_run(&venue, &db, &clock, &scope, &mut tracker)
        .await
        .unwrap();
    rec.shutdown().await;
    let rows = read(&dir);
    assert!(!serde_json::to_string(&rows).unwrap().contains("private-"));
    let client = tracker.attempted_entry_cloid.unwrap();
    let mut states = Vec::new();
    let mut outcomes = Vec::new();
    let mut submissions = 0;
    for row in &rows {
        if row.envelope.client_order_id.as_ref() != Some(&client) {
            continue;
        }
        assert_eq!(row.envelope.trade_id.as_ref(), Some(&signal.id));
        assert!(row.envelope.intent_id.is_some());
        match &row.event {
            AuditEvent::IntentTransition(t) => {
                assert_eq!(t.from.as_ref(), states.last());
                states.push(t.to.clone());
            }
            AuditEvent::OrderSubmitted(_) => submissions += 1,
            AuditEvent::OrderOutcome(o) => outcomes.push(o.outcome),
            _ => {}
        }
    }
    assert_eq!(submissions, 1);
    assert_eq!(
        venue
            .state
            .lock()
            .unwrap()
            .mutations
            .iter()
            .filter(|m| m.contains("reduce_only=false"))
            .count(),
        1
    );
    assert_eq!(
        outcomes,
        [OrderOutcomeKind::Ambiguous, OrderOutcomeKind::Filled]
    );
    assert_eq!(
        states,
        [
            "prepared",
            "dispatching",
            "submission_unknown",
            "entry_filled",
            "protection_pending",
            "protected",
            "closed"
        ]
    );
    assert!(rows.iter().any(|r|matches!(&r.event,AuditEvent::ErrorClassified(e) if e.shape==domain::trace::ErrorShape::Ambiguous && !e.cause_chain.is_empty())));
    assert!(rows
        .iter()
        .any(|r| matches!(&r.event,AuditEvent::ProtectionChanged(p) if p.venue_verified)));
    assert!(rows
        .iter()
        .any(|r| matches!(&r.event,AuditEvent::OrderSubmitted(o) if o.reduce_only)));
    assert!(rows.iter().any(|r|matches!(&r.event,AuditEvent::ReconStateChanged(s) if s.state==domain::trace::ReconState::VerifiedFlat)));
    fs::remove_dir_all(dir).unwrap();
}

fn replay_report(mut rows: Vec<AuditRecord>, from: i64, to: i64) -> serde_json::Value {
    use roboperp_bot::audit::{build_bundle, build_input};
    let scope = rows.first().unwrap().envelope.scope.clone();
    let end = rows.last().unwrap().envelope.seq + 1;
    rows.push(AuditRecord::new(
        scope.clone(),
        end,
        to,
        to,
        rows.last().unwrap().envelope.fencing_epoch,
        AuditEvent::ReadinessChanged(::audit::ReadinessChangedRecord {
            ready: true,
            entries_paused: false,
            reason: None,
        }),
    ));
    let docs = telemetry::AuditDocuments {
        audit_log: rows,
        ..Default::default()
    };
    let input = build_input(&docs, &scope.bot, None, None, "replay", from, to, to + 1).unwrap();
    build_bundle(&input).unwrap()
}

fn replay_state(report: &serde_json::Value, id: &str) -> serde_json::Value {
    report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == id)
        .unwrap()["state"]
        .clone()
}

async fn archived_day() -> Vec<AuditRecord> {
    use domain::model::{Candle, Symbol, Timeframe};
    use roboperp_bot::strategy_runtime::{evaluate_ema_atr, EmaAtrCache, LocalCheckpoints};
    use strategies::{runtime::CheckpointStore, EmaAtrPullback, EMA_ATR_DEFAULTS};
    let (dir, key) = fixture("daily-replay");
    let rec = Recorder::spawn(
        key.clone(),
        &json!({}),
        None,
        dir.clone(),
        SpoolConfig::default(),
        Arc::new(Fixed(NOW)),
    )
    .unwrap();
    let (mut trend, mut entry) = super::strategy_runtime::ema_history();
    let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC").unwrap();
    let settings = super::strategy_runtime::SETTINGS;
    let store = LocalCheckpoints::default();
    let mut cache = EmaAtrCache::default();
    cache.set_audit(Some(rec.clone()));
    let mut rt = runtime();
    rt.set_audit(Some(rec.clone()));
    let capital = Decimal::from(1000);
    rt.open_day(NOW, capital, Decimal::from(100), capital)
        .unwrap();
    rt.mark_funding_complete_through(Timestamp(NOW as u64))
        .unwrap();
    let (signal, quote) = entry_observations(NOW);
    rt.review_entry(&signal, &quote, NOW, None, capital, false, false)
        .unwrap();
    for index in 0..4 {
        let now = NOW + index * 300_000;
        if index > 0 {
            let bar = strategies::Candle {
                open_time: now - 300_000,
                close_time: now,
                open: 115.,
                high: 121.,
                low: 114.,
                close: 115.,
                volume: None,
            };
            entry.push(bar);
            if index == 3 {
                trend.push(strategies::Candle {
                    open_time: now - 900_000,
                    ..bar
                });
            }
        }
        let c = entry.last().unwrap();
        let dec = |v: f64| v.to_string().parse::<Decimal>().unwrap();
        rec.exchange_candle(
            &Candle {
                symbol: Symbol::from("BTC"),
                timeframe: Timeframe("5m".into()),
                open_time: Timestamp(c.open_time as u64),
                close_time: Timestamp(now as u64 - 1),
                open: dec(c.open),
                high: dec(c.high),
                low: dec(c.low),
                close: dec(c.close),
                volume: Decimal::ZERO,
                source: domain::trace::PriceSource("exchange".into()),
                observed_at: Timestamp(now as u64),
            },
            now as u64,
        );
        evaluate_ema_atr(&strategy, settings, &trend, &entry, now, &store, &mut cache)
            .await
            .unwrap();
        cache.shutdown(&store).await.unwrap();
    }
    rec.shutdown().await;
    let rows = read(&dir);
    fs::remove_dir_all(dir).unwrap();
    let operational: Vec<_> = rows
        .iter()
        .enumerate()
        .filter_map(|(i, r)| match &r.event {
            AuditEvent::StrategyEvaluated(s)
                if s.evaluation_kind == ::audit::EvaluationKind::Operational =>
            {
                Some((i, s))
            }
            _ => None,
        })
        .collect();
    let retained = store.load(&operational[0].1.activation).await.unwrap();
    assert_eq!(
        retained.len(),
        domain::strategy::STRATEGY_CHECKPOINT_RETENTION
    );
    assert!(retained
        .iter()
        .all(|c| c.candle_id != operational[0].1.candle_id));
    rows
}

#[tokio::test]
async fn daily_replay_survives_checkpoint_rotation_and_attributes_divergences() {
    let rows = archived_day().await;
    let key = rows.first().unwrap().envelope.scope.clone();
    let report = |rows| replay_report(rows, NOW, NOW + 900_001);
    let clean = report(rows.clone());
    for id in ["C01", "C02", "C03"] {
        assert_eq!(replay_state(&clean, id), "pass", "{}", clean["conformance"]);
    }
    assert_eq!(clean["conformance"]["status"], "pass");
    let index = rows.iter().enumerate().filter(|(_,r)| matches!(&r.event,AuditEvent::StrategyEvaluated(s) if s.evaluation_kind==::audit::EvaluationKind::Operational)).nth(1).unwrap().0;
    let mut changed = rows.clone();
    let AuditEvent::StrategyEvaluated(step) = &mut changed[index].event else {
        panic!()
    };
    step.parameters["execution"]["stop_atr_multiple"] = json!(9.5);
    let divergence = report(changed);
    assert_eq!(replay_state(&divergence, "C02"), "fail");
    let issue = &divergence["conformance"]["strategy"]["details"][0];
    assert_eq!(issue["record_id"], rows[index].envelope.record_id);
    assert_eq!(issue["reason"], "parameter_hash");
    let mut unavailable = rows.clone();
    let AuditEvent::StrategyEvaluated(s) = &mut unavailable[index].event else {
        panic!()
    };
    s.engine_version = "unsupported".into();
    let unknown = report(unavailable);
    assert_eq!(replay_state(&unknown, "C02"), "not_evaluable");
    assert_eq!(
        unknown["conformance"]["strategy"]["details"][0]["reason"],
        "unsupported_strategy_version"
    );
    let mut altered = rows.clone();
    let AuditEvent::StrategyEvaluated(s) = &mut altered[index].event else {
        panic!()
    };
    s.decision.diagnostics.reason_codes.push("altered".into());
    let mismatch = report(altered);
    assert_eq!(mismatch["conformance"]["strategy"]["divergent"], 1);
    assert_eq!(mismatch["conformance"]["strategy"]["unavailable"], 0);
    let mut incomplete = rows.clone();
    incomplete.remove(index);
    let gap = report(incomplete);
    assert_eq!(replay_state(&gap, "C02"), "not_evaluable");
    assert!(
        gap["conformance"]["strategy"]["unavailable"]
            .as_u64()
            .unwrap()
            > 0
    );
    let mut duplicate = rows.clone();
    let mut extra = rows[index].clone();
    extra.envelope.seq = rows.last().unwrap().envelope.seq + 1;
    extra.envelope.record_id = "another-evaluation".into();
    duplicate.push(extra);
    assert_eq!(replay_state(&report(duplicate), "C01"), "fail");
    let mut reduced = rows.clone();
    reduced.push(AuditRecord::new(
        key,
        rows.last().unwrap().envelope.seq + 1,
        NOW + 900_000,
        NOW + 900_000,
        rows.last().unwrap().envelope.fencing_epoch,
        AuditEvent::HoldSummary {
            from_ms: NOW,
            to_ms: NOW + 900_000,
            total: 5,
            retained: 0,
        },
    ));
    let partial = report(reduced);
    assert_eq!(replay_state(&partial, "C03"), "not_evaluable");
    assert_eq!(partial["conformance"]["risk"]["omitted"], 5);
    assert_eq!(partial["conformance"]["risk"]["coverage"], "partial");
}

#[tokio::test]
#[ignore = "requires an isolated local MongoDB replica set"]
async fn subday_replay_recovers_archive_before_left_boundary() {
    let rows = archived_day().await;
    let key = rows.first().unwrap().envelope.scope.clone();
    let store = MongoStore::connect(&std::env::var("MONGODB_URI").unwrap())
        .await
        .unwrap();
    let audit = store.audit_store().await.unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    let id = AuditStore::lease_id(&key).unwrap();
    let lease = store
        .acquire_lease(&id, "replay", 60000, now)
        .await
        .unwrap();
    audit.begin_session(&key, &lease, now).await.unwrap();
    let mut seq = 0;
    for row in rows {
        if let AuditEvent::StrategyEvaluated(s) = row.event {
            seq += 1;
            let at = s.step_input.candle.close_time.0 as i64;
            let record = AuditRecord::new(
                key.clone(),
                seq,
                at,
                at,
                lease.epoch,
                AuditEvent::StrategyEvaluated(s),
            );
            audit.append(&lease, &record).await.unwrap();
        }
    }
    let from = NOW + 600_000;
    let docs = store
        .load_audit_documents(&key.bot, from, from + 1)
        .await
        .unwrap();
    let input = roboperp_bot::audit::build_input(
        &docs,
        &key.bot,
        None,
        None,
        "sample",
        from,
        from + 1,
        now,
    )
    .unwrap();
    let report = roboperp_bot::audit::build_bundle(&input).unwrap();
    assert_eq!(
        replay_state(&report, "C02"),
        "pass",
        "{}",
        report["conformance"]
    );
    assert_eq!(report["conformance"]["strategy"]["matching"], 1);
    store
        .release_lease(
            &id,
            "replay",
            lease.epoch,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .unwrap();
}
