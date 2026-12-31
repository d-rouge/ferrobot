//! Supervision with real processes and a real database.
use crate::{settings, supervisor};
use roboperp_controller::store::{migrate, Store};
use roboperp_controller::supervisor::{Refusal, Start, Supervisor};
use serde_json::{json, Value};
use sqlx::{Connection, Executor, PgConnection};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub(crate) const OWNER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(crate) const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub(crate) const FIRST: &str = "11111111111111111111111111111111";
pub(crate) const SECOND: &str = "22222222222222222222222222222222";

/// Restoring launches every saved bot, so each test needs its own database.
pub(crate) async fn database() -> String {
    let uri = std::env::var("ROBOPER_TEST_DATABASE_URL").expect("isolated PostgreSQL URI");
    let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    let name = format!("controller_{}_{nanos}", std::process::id());
    let mut admin = PgConnection::connect(&uri).await.unwrap();
    admin
        .execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .await
        .unwrap();
    let uri = format!("{}/{name}", uri.rsplit_once('/').unwrap().0);
    migrate(&uri).await.unwrap();
    uri
}

/// Create the roles of `deploy/`, with the schema of the bots.
pub(crate) async fn roles(uri: &str) {
    telemetry::migrate(uri).await.unwrap();
    let mut connection = PgConnection::connect(uri).await.unwrap();
    // The tests share the roles of the server, and run at the same time.
    for role in ["roboperp_bot", "roboperp_auditor", "roboperp_controller"] {
        let create = format!(
            "DO $$ BEGIN CREATE ROLE {role} NOLOGIN;
             EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$"
        );
        connection
            .execute(sqlx::AssertSqlSafe(create))
            .await
            .unwrap();
    }
    for grants in [
        include_str!("../../../../deploy/postgres-roles.sql"),
        include_str!("../../../../deploy/postgres-controller-role.sql"),
    ] {
        connection.execute(grants).await.unwrap();
    }
}

fn start(revision: i64, settings: &Value) -> Start {
    serde_json::from_value(json!({"revision": revision, "settings": settings})).unwrap()
}

async fn view(bots: &Supervisor, id: &str) -> Value {
    serde_json::to_value(bots.get(OWNER, id).await.unwrap()).unwrap()
}

async fn until(bots: &Supervisor, id: &str, state: &str) -> Value {
    for _ in 0..400 {
        let view = view(bots, id).await;
        if view["state"] == state {
            return view;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{id} never became {state}: {}", view(bots, id).await);
}

/// How many times the stub wrote this line.
pub(crate) fn count(dir: &Path, id: &str, line: &str) -> usize {
    let journal = std::fs::read_to_string(dir.join(id).join("journal")).unwrap_or_default();
    journal.lines().filter(|l| l.starts_with(line)).count()
}

pub(crate) async fn relaunched(dir: &Path, id: &str, times: usize) {
    for _ in 0..400 {
        if count(dir, id, "start") == times {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{id} was not launched {times} times");
}

fn refused(result: Result<impl std::fmt::Debug, Refusal>) -> &'static str {
    match result.unwrap_err() {
        Refusal::Conflict(code, _) => code,
        Refusal::NotFound => "not_found",
        Refusal::Invalid(_) => "invalid",
        other => panic!("{other:?}"),
    }
}

async fn launch(bots: &Arc<Supervisor>, id: &str) {
    bots.start(OWNER, id, start(1, &settings())).await.unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn bots_recover_alone_and_return_with_the_controller() {
    let store = Store::new(&database().await).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let bots = supervisor(store.clone(), dir, 5);
    launch(&bots, FIRST).await;
    launch(&bots, SECOND).await;
    assert_eq!(until(&bots, FIRST, "running").await["entriesAllowed"], true);
    until(&bots, SECOND, "running").await;

    // A stuck process still answers. Only its loop stops.
    std::fs::write(dir.join(FIRST).join("hang"), "").unwrap();
    relaunched(dir, FIRST, 2).await;
    let recovered = until(&bots, FIRST, "running").await;
    assert_eq!(recovered["restarts"], 1);
    assert!(recovered["lastError"].as_str().unwrap().contains("stuck"));

    // A pause outlives the process that received it.
    bots.set_paused(OWNER, SECOND, true).await.unwrap();
    until(&bots, SECOND, "paused").await;
    assert_eq!(count(dir, SECOND, "start"), 1);
    std::fs::write(dir.join(SECOND).join("die"), "").unwrap();
    relaunched(dir, SECOND, 2).await;
    let paused = until(&bots, SECOND, "paused").await;
    assert_eq!(paused["entriesAllowed"], false);

    // Stopping the controller ends the processes cleanly and keeps the plan.
    bots.shutdown().await;
    for id in [FIRST, SECOND] {
        assert_eq!(count(dir, id, "clean exit"), 1);
    }
    let bots = supervisor(store.clone(), dir, 5);
    assert_eq!(bots.restore().await.unwrap(), 2);
    until(&bots, FIRST, "running").await;
    until(&bots, SECOND, "paused").await;
    bots.set_paused(OWNER, SECOND, false).await.unwrap();
    until(&bots, SECOND, "running").await;

    bots.stop(OWNER, FIRST).await.unwrap();
    until(&bots, FIRST, "stopped").await;
    bots.shutdown().await;
    let bots = supervisor(store, dir, 5);
    assert_eq!(bots.restore().await.unwrap(), 1);
    bots.shutdown().await;

    // Nothing of the controller's environment reaches a bot.
    assert!(std::env::vars().any(|(name, _)| name == "ROBOPER_TEST_DATABASE_URL"));
    assert_eq!(count(dir, FIRST, "env ROBOPER"), 0);
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn a_bot_that_keeps_failing_stays_down_until_the_user_acts() {
    let store = Store::new(&database().await).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let crash = dir.join(FIRST).join("crash");
    std::fs::create_dir_all(dir.join(FIRST)).unwrap();
    std::fs::write(&crash, "").unwrap();
    let bots = supervisor(store.clone(), dir, 1);
    launch(&bots, FIRST).await;
    let failed = until(&bots, FIRST, "failed").await;
    assert!(failed["lastError"].as_str().unwrap().contains("stub crash"));
    assert_eq!(count(dir, FIRST, "start"), 3);
    // A failed bot leaves its connection to another one.
    launch(&bots, SECOND).await;
    until(&bots, SECOND, "running").await;
    bots.stop(OWNER, SECOND).await.unwrap();
    until(&bots, SECOND, "stopped").await;
    bots.shutdown().await;

    let bots = supervisor(store, dir, 1);
    assert_eq!(bots.restore().await.unwrap(), 0);
    assert_eq!(view(&bots, FIRST).await["state"], "failed");
    std::fs::remove_file(crash).unwrap();
    launch(&bots, FIRST).await;
    until(&bots, FIRST, "running").await;
    bots.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn commands_respect_owner_limit_and_saved_ledger() {
    let store = Store::new(&database().await).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let bots = supervisor(store, dir.path(), 1);
    launch(&bots, FIRST).await;
    until(&bots, FIRST, "running").await;

    assert_eq!(refused(bots.get(OTHER, FIRST).await), "not_found");
    assert_eq!(refused(bots.stop(OTHER, FIRST).await), "not_found");
    let results = |owner| {
        let bots = &bots;
        async move {
            bots.ledger(owner, FIRST)
                .await
                .map(|ledger| ledger.results())
        }
    };
    assert_eq!(refused(results(OTHER).await), "not_found");
    results(OWNER).await.unwrap().unwrap();
    assert_eq!(
        refused(bots.set_paused(OTHER, FIRST, true).await),
        "not_found"
    );
    let steal = bots.start(OTHER, FIRST, start(2, &settings())).await;
    assert_eq!(refused(steal), "not_found");
    assert!(bots.list(OTHER).await.unwrap().is_empty());
    assert_eq!(bots.list(OWNER).await.unwrap().len(), 1);

    // Repeating the same start changes nothing.
    launch(&bots, FIRST).await;
    assert_eq!(count(dir.path(), FIRST, "start"), 1);
    let second = bots.start(OWNER, SECOND, start(1, &settings())).await;
    assert_eq!(refused(second), "connection_limit");
    // The venue sets the maximum leverage, 50 in the test catalogue.
    let mut excessive = settings();
    excessive["risk"]["leverage"] = json!(51);
    bots.stop(OWNER, FIRST).await.unwrap();
    until(&bots, FIRST, "stopped").await;
    let excessive = bots.start(OWNER, FIRST, start(1, &excessive)).await;
    assert!(matches!(excessive, Err(Refusal::Leverage(50))));
    launch(&bots, FIRST).await;
    let mut changed = settings();
    changed["risk"]["leverage"] = json!(1);
    let live = bots.start(OWNER, FIRST, start(2, &changed)).await;
    assert_eq!(refused(live), "bot_active");

    bots.stop(OWNER, FIRST).await.unwrap();
    until(&bots, FIRST, "stopped").await;
    assert_eq!(
        refused(bots.set_paused(OWNER, FIRST, true).await),
        "bot_stopped"
    );
    bots.start(OWNER, FIRST, start(2, &changed)).await.unwrap();
    until(&bots, FIRST, "running").await;
    bots.stop(OWNER, FIRST).await.unwrap();
    until(&bots, FIRST, "stopped").await;

    let stale = bots.start(OWNER, FIRST, start(1, &settings())).await;
    assert_eq!(refused(stale), "stale_revision");
    changed["capitalUsd"] = json!("2000");
    let capital = bots.start(OWNER, FIRST, start(3, &changed)).await;
    assert_eq!(refused(capital), "ledger_conflict");
    changed["market"] = json!("NONE");
    let unknown = bots.start(OWNER, SECOND, start(1, &changed)).await;
    assert_eq!(refused(unknown), "invalid");
    bots.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn the_bots_role_cannot_read_the_controller_schema() {
    let uri = database().await;
    roles(&uri).await;
    let mut connection = PgConnection::connect(&uri).await.unwrap();
    let read = "SELECT count(*) FROM controller.exchange_keys";
    connection
        .execute("SET ROLE roboperp_controller")
        .await
        .unwrap();
    connection.execute(read).await.unwrap();
    connection.execute("RESET ROLE").await.unwrap();
    connection.execute("SET ROLE roboperp_bot").await.unwrap();
    let error = connection.execute(read).await.unwrap_err();
    assert!(error.to_string().contains("permission denied"), "{error}");
}
