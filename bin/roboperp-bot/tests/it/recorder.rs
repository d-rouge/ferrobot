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
    assert_eq!(rows.len(), 4);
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
        matches!(&rows[2].event,AuditEvent::ConfigChanged(c) if c.changes.len()==1 && c.changes[0].field=="/risk/leverage" && c.previous_hash.as_ref()!=Some(&c.config_hash))
    );
    assert!(
        matches!(&rows[3].event,AuditEvent::OperatorCommand(c) if c.reason.as_deref()==Some("redacted"))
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
        assert_eq!(read(&dir).len(), capacity.min(2));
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
        assert!(
            matches!(&records[1].event,AuditEvent::OperatorCommand(c) if c.reason.as_deref()==Some("maintenance"))
        );
        fs::remove_dir_all(dir).unwrap();
    }
}
