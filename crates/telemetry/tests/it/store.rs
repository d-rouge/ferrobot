//! Guarantees that depend on PostgreSQL locking and JSON behaviour.
use crate::{migrated, unique, uri};
use serde_json::json;
use sqlx::{Connection, PgConnection};
use std::future::Future;
use std::time::Duration;
use telemetry::{AuditAppend, AuditStore, BotExecutionScope, PgStore};

const NOW: i64 = 1_800_000_000_000;

/// Run one attempt per bot process, each with its own connections.
async fn race<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
    attempt: impl Fn(PgStore, usize) -> F,
) -> Vec<T> {
    let mut tasks = Vec::new();
    for index in 0..12 {
        let store = PgStore::connect(&uri()).await.unwrap();
        tasks.push(tokio::spawn(attempt(store, index)));
    }
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    results
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn concurrent_claims_have_one_winner() {
    let store = migrated().await;
    let id = unique("claim");
    let won = |results: Vec<bool>| results.into_iter().filter(|won| *won).count();

    let lease = id.clone();
    let claim = move |now: i64| {
        let lease = lease.clone();
        move |store: PgStore, index: usize| {
            let lease = lease.clone();
            async move {
                store
                    .acquire_lease(&lease, &format!("{now}-{index}"), 1_000, now)
                    .await
                    .is_ok()
            }
        }
    };
    assert_eq!(won(race(claim(NOW)).await), 1);
    // The same holds when an expired lease is taken over.
    assert_eq!(won(race(claim(NOW + 1_000)).await), 1);

    let account = id.clone();
    let mutex = race(move |store, _| {
        let account = account.clone();
        async move {
            store
                .acquire_account_risk_lock(&account, 1_000, NOW)
                .await
                .unwrap()
                .is_some()
        }
    });
    assert_eq!(won(mutex.await), 1);

    let bot = id.clone();
    let first = race(move |store, index| {
        let bot = bot.clone();
        async move {
            let scope = BotExecutionScope {
                scope_id: format!("scope-{index}"),
                owner: "owner".into(),
                epoch: 1,
                expires_at_ms: NOW,
            };
            store
                .save_bot_execution_scope(&bot, None, &scope)
                .await
                .unwrap()
        }
    });
    assert_eq!(won(first.await), 1);

    let scope = id.clone();
    let owner = store
        .acquire_lease(&scope, "owner", 60_000, NOW + 10_000)
        .await
        .unwrap();
    let revisions = race(move |store, index| {
        let scope = scope.clone();
        async move {
            store
                .save_exchange_checkpoint(
                    &scope,
                    "owner",
                    owner.epoch,
                    0,
                    &json!({"writer": index}),
                    NOW + 10_000,
                )
                .await
                .is_ok()
        }
    });
    assert_eq!(won(revisions.await), 1);
}

/// A takeover that commits while a stale owner waits on the row must make the
/// stale write fail, not let it through on the version it first saw.
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn takeover_during_a_waiting_write_fences_the_old_owner() {
    let store = migrated().await;
    let id = unique("takeover");
    let old = store.acquire_lease(&id, "old", 1_000, NOW).await.unwrap();
    let lock = store
        .acquire_account_risk_lock(&id, 1_000, NOW)
        .await
        .unwrap()
        .unwrap();
    let mut other = PgConnection::connect(&uri()).await.unwrap();
    let mut takeover = other.begin().await.unwrap();
    for statement in [
        "UPDATE bot.execution_leases SET owner = 'new', epoch = epoch + 1 WHERE lease_id = $1",
        "UPDATE bot.account_risk_mutex SET token = 'new' WHERE account_key = $1",
    ] {
        sqlx::query(statement)
            .bind(&id)
            .execute(&mut *takeover)
            .await
            .unwrap();
    }
    let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *takeover)
        .await
        .unwrap();
    let mut observer = PgConnection::connect(&uri()).await.unwrap();
    let state = json!({});
    let checkpoint = store.save_exchange_checkpoint(&id, "old", old.epoch, 0, &state, NOW);
    let reservation = store.insert_account_reservation(&lock, "s", "r", 1.0, 1.0, NOW + 1_000, NOW);
    let (checkpoint, reservation, ()) = tokio::join!(checkpoint, reservation, async {
        let both_wait = async {
            while sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(blocker)
            .fetch_one(&mut observer)
            .await
            .unwrap()
                < 2
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), both_wait)
            .await
            .expect("both writers wait on the locked rows");
        takeover.commit().await.unwrap();
    });
    assert!(checkpoint.unwrap_err().0.contains("ownership lease"));
    assert!(reservation.unwrap_err().0.contains("lock expired"));
    let reservations = store.list_account_reservations(&id, NOW).await.unwrap();
    assert!(reservations.is_empty());
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn settings_keep_their_text_and_ignore_representation_in_the_guard() {
    let store = migrated().await;
    let bot = unique("settings");
    // Key order and number form feed the configuration hash.
    let settings = json!({"zeta": 1, "alpha": {"b": 1.0, "a": 1e-7}, "id": u64::MAX});
    assert!(store
        .register_bot_settings(&bot, &settings, NOW)
        .await
        .unwrap());
    assert!(!store
        .register_bot_settings(&bot, &json!({}), NOW)
        .await
        .unwrap());
    let read = async || {
        let record = store.load_bot_document(&bot).await.unwrap().unwrap();
        record["settings"].clone()
    };
    assert_eq!(read().await.to_string(), settings.to_string());
    let reordered = json!({"alpha": {"a": 1e-7, "b": 1}, "id": u64::MAX, "zeta": 1});
    let next = json!({"zeta": 2, "execution": {"slippage": 1, "mode": "paper"}, "alpha": 1});
    assert!(store
        .update_bot_settings_guarded(&bot, &reordered, &next, NOW)
        .await
        .unwrap());
    assert!(!store
        .update_bot_settings_guarded(&bot, &settings, &json!({}), NOW)
        .await
        .unwrap());
    assert_eq!(read().await, next);

    // Publishing changes the mode in place and nothing else.
    let mut published = next;
    for mode in ["paper", "exchange"] {
        store
            .publish_bot_state(&bot, "testnet", mode, "BTC", &json!({}), &json!({}), NOW)
            .await
            .unwrap();
        published["execution"]["mode"] = json!(mode);
        assert_eq!(read().await.to_string(), published.to_string());
    }
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn runtime_fields_merge_and_accept_hostile_text() {
    let store = migrated().await;
    let bot = unique("runtime");
    store
        .publish_portfolio_state(&bot, &json!({"decision": "allowed"}))
        .await
        .unwrap();
    let status = json!({
        "health": {"reason": "bad\0text"},
        "a.b": 1,
        "$set": 2,
        "connectionHealth": {"reconnects": 3},
    });
    store
        .publish_runtime_state(&bot, &status, NOW)
        .await
        .unwrap();
    let record = store.load_bot_document(&bot).await.unwrap().unwrap();
    assert_eq!(record["runtime"]["portfolio"]["decision"], "allowed");
    assert_eq!(record["runtime"]["health"]["reason"], "bad\u{fffd}text");
    assert_eq!(record["connectionHealth"]["reconnects"], 3);
    assert!(record["runtime"].get("connectionHealth").is_none());
    // Without new health evidence the previous value stays.
    store
        .publish_runtime_state(&bot, &json!({}), NOW + 1)
        .await
        .unwrap();
    let record = store.load_bot_document(&bot).await.unwrap().unwrap();
    assert_eq!(record["connectionHealth"]["reconnects"], 3);
    assert_eq!(record["lastSeenAt"], NOW + 1);
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn audit_reads_only_the_named_bot() {
    let store = migrated().await;
    let bot = unique("prefix");
    for scope in [format!("{bot}:testnet"), format!("{bot}-2:testnet")] {
        store
            .save_risk_state(&scope, &json!({"scope": scope}), NOW)
            .await
            .unwrap();
    }
    let documents = store
        .load_audit_documents(&bot, NOW, NOW + 1)
        .await
        .unwrap();
    let ids: Vec<_> = documents
        .risk_states
        .iter()
        .map(|row| &row["_id"])
        .collect();
    assert_eq!(ids, [&json!(format!("{bot}:testnet"))]);
}

/// The role in `deploy/postgres-roles.sql` can run a bot but cannot rewrite
/// audit evidence.
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn bot_role_runs_without_rewriting_evidence() {
    migrated().await;
    let mut admin = PgConnection::connect(&uri()).await.unwrap();
    sqlx::raw_sql(include_str!("../../../../deploy/postgres-roles.sql"))
        .execute(&mut admin)
        .await
        .unwrap();
    let separator = if uri().contains('?') { '&' } else { '?' };
    let limited = format!("{}{separator}options=-c%20role%3Droboperp_bot", uri());
    let store = PgStore::connect(&limited).await.unwrap();
    let audit = store.audit_store().await.unwrap();
    let scope = audit::AuditScope {
        bot: unique("role"),
        account_ref: "opaque".into(),
        network: "testnet".into(),
        mode: domain::trace::Mode::Paper,
        market: "BTC".into(),
    };
    let id = AuditStore::lease_id(&scope).unwrap();
    let lease = store
        .acquire_lease(&id, "owner", 60_000, crate::now())
        .await
        .unwrap();
    audit
        .begin_session(&scope, &lease, crate::now())
        .await
        .unwrap();
    let record = audit::AuditRecord::new(
        scope,
        1,
        NOW,
        NOW,
        lease.epoch,
        audit::AuditEvent::Startup(audit::StartupRecord {
            binary_version: "test".into(),
            config_hash: "hash".into(),
            policy_version: None,
        }),
    );
    assert_eq!(
        audit.append(&lease, &record).await.unwrap(),
        AuditAppend::Committed
    );
    let lock = store
        .acquire_account_risk_lock(&id, 1_000, NOW)
        .await
        .unwrap()
        .unwrap();
    assert!(store
        .insert_account_reservation(&lock, "s", "r", 1.0, 1.0, NOW + 1_000, NOW)
        .await
        .unwrap());
    let mut bot = PgConnection::connect(&limited).await.unwrap();
    for forbidden in [
        "UPDATE bot.audit_log SET record = ''",
        "DELETE FROM bot.audit_log",
        "UPDATE bot.audit_candles SET close = 0",
        "UPDATE bot.account_risk_daily SET starting_equity_usd = 1",
        "CREATE TABLE bot.other (id int)",
    ] {
        let denied = sqlx::query(forbidden).execute(&mut bot).await.unwrap_err();
        assert!(denied.to_string().contains("permission denied"), "{denied}");
    }
}
