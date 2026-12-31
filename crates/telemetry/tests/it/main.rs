#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use audit::{AuditEvent, AuditRecord, AuditScope, StartupRecord};
use domain::trace::Mode;
use market_data::dataset::CandleRecord;
use sqlx::{PgPool, Row};
use telemetry::{AuditAppend, AuditStore, PgStore};

mod store;

fn uri() -> String {
    std::env::var("ROBOPER_TEST_DATABASE_URL").expect("isolated PostgreSQL URI")
}

async fn migrated() -> PgStore {
    telemetry::migrate(&uri()).await.unwrap();
    PgStore::connect(&uri()).await.unwrap()
}

/// Unique across tests that share one database.
fn unique(name: &str) -> String {
    let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    format!("{name}-{}-{nanos}", std::process::id())
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn audit_is_immutable_and_fenced_across_restart() {
    let store = migrated().await;
    let audit = store.audit_store().await.unwrap();
    let mut candle: CandleRecord = serde_json::from_str(
        include_str!("../../../market-data/tests/fixtures/audit_candles.ndjson")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let bot = unique("audit");
    candle.stream.source = bot.clone();
    let scope = AuditScope {
        bot: bot.clone(),
        network: candle.stream.network.clone(),
        market: candle.stream.market.clone(),
        account_ref: "opaque".into(),
        mode: Mode::Paper,
    };
    let id = AuditStore::lease_id(&scope).unwrap();
    let first = store
        .acquire_lease(&id, "first", 60000, now())
        .await
        .unwrap();
    let make = |seq, epoch| {
        AuditRecord::new(
            scope.clone(),
            seq,
            100,
            90,
            epoch,
            AuditEvent::Startup(StartupRecord {
                binary_version: "test".into(),
                config_hash: "hash".into(),
                policy_version: None,
            }),
        )
    };
    assert_eq!(audit.cursor(&scope).await.unwrap(), 0);
    let record = make(1, first.epoch);
    audit.append(&first, &record).await.unwrap();
    let restarted = PgStore::connect(&uri()).await.unwrap();
    let audit = restarted.audit_store().await.unwrap();
    assert_eq!(
        audit.append(&first, &record).await.unwrap(),
        AuditAppend::Committed
    );
    let mut conflict = record.clone();
    conflict.envelope.observed_at_ms += 1;
    assert!(audit
        .append(&first, &conflict)
        .await
        .unwrap_err()
        .0
        .contains("record_id"));
    let duplicate = record.clone().with_record_id(format!("{bot}-duplicate"));
    let err = audit.append(&first, &duplicate).await.unwrap_err();
    assert!(err.0.contains("sequence"), "{err}");
    assert!(audit.append(&first, &make(3, first.epoch)).await.is_err());
    assert_eq!(audit.cursor(&scope).await.unwrap(), 1);

    audit.append_candle(&scope, &first, &candle).await.unwrap();
    audit.append_candle(&scope, &first, &candle).await.unwrap();
    let mut changed = candle.clone();
    changed.volume += domain::Decimal::ONE;
    assert!(audit.append_candle(&scope, &first, &changed).await.is_err());

    let pending = make(2, first.epoch).with_record_id(format!("{bot}-pending"));
    store
        .release_lease(&id, "first", first.epoch, now())
        .await
        .unwrap();
    assert!(audit.append(&first, &pending).await.is_err());
    let second = store
        .acquire_lease(&id, "second", 60000, now())
        .await
        .unwrap();
    assert!(audit.append(&first, &pending).await.is_err());
    let mut stale_epoch = second.clone();
    stale_epoch.epoch = first.epoch;
    assert!(audit.append(&stale_epoch, &pending).await.is_err());
    assert!(audit.append_candle(&scope, &first, &candle).await.is_err());
    assert_eq!(
        audit.append(&second, &record).await.unwrap(),
        AuditAppend::Committed
    );
    for _ in 0..2 {
        assert_eq!(
            audit.append(&second, &pending).await.unwrap(),
            AuditAppend::Late
        );
    }
    assert_eq!(audit.cursor(&scope).await.unwrap(), 1);
    audit.append(&second, &make(2, second.epoch)).await.unwrap();
    assert_eq!(audit.cursor(&scope).await.unwrap(), 2);

    let db = PgPool::connect(&uri()).await.unwrap();
    let (open, observed_at): (domain::Decimal, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as("SELECT open, observed_at FROM bot.audit_candles WHERE source = $1")
            .bind(&bot)
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(open.to_string(), candle.open.to_string());
    assert_eq!(observed_at.timestamp_millis() as u64, candle.observed_at.0);
    let saved: String = sqlx::query_scalar("SELECT record FROM bot.audit_log WHERE record_id = $1")
        .bind(&record.envelope.record_id)
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(AuditRecord::from_json_line(&saved).unwrap(), record);
    let mut operational = make(3, second.epoch).correlate(
        Some("signal"),
        Some("intent"),
        Some("trade"),
        Some("client"),
    );
    operational.event = AuditEvent::OrderOutcome(audit::OrderOutcomeRecord {
        client_order_id: "client".into(),
        outcome: audit::OrderOutcomeKind::Filled,
        exchange_order_id: Some(u64::MAX),
        filled_quantity: Some(domain::Decimal::ONE),
        filled_price: Some(domain::Decimal::from(100)),
        fee: Some(domain::Decimal::ZERO),
        error_class: None,
        settled_at_ms: 90,
    });
    let logged = async |event: &str| {
        sqlx::query("SELECT at, payload FROM bot.bot_events WHERE bot_id = $1 AND event = $2")
            .bind(&bot)
            .bind(event)
            .fetch_all(&db)
            .await
            .unwrap()
    };
    assert!(audit.append(&first, &operational).await.is_err());
    assert!(logged("order_outcome").await.is_empty());
    for _ in 0..2 {
        audit.append(&second, &operational).await.unwrap();
    }
    let rows = logged("order_outcome").await;
    let [row] = rows.as_slice() else {
        panic!("a retry must leave one projection")
    };
    let at: chrono::DateTime<chrono::Utc> = row.get("at");
    assert_eq!(at.timestamp_millis(), 90);
    let payload: serde_json::Value = row.get("payload");
    assert_eq!(
        payload["record_id"],
        operational.envelope.record_id.as_str()
    );
    assert_eq!(payload["trade_id"], "trade");
    assert_eq!(payload["exchange_order_id"], u64::MAX.to_string());
    let mut boundary = make(4, second.epoch);
    boundary.envelope.recorded_at_ms = 200;
    boundary.event = AuditEvent::ConnectionObserved {
        snapshot: Some(Box::new(domain::model::ConnectionSnapshot {
            as_of_ms: 200,
            reconnects: 5,
            ..Default::default()
        })),
        reconnects: 1,
        http_fallbacks: 0,
        skew_ms: None,
        max_clock_skew_ms: 500,
        skew_alarms: 0,
    };
    for _ in 0..2 {
        audit.append(&second, &boundary).await.unwrap();
    }
    let rows = logged("connection_observed").await;
    assert_eq!(rows.len(), 1);
    let payload: serde_json::Value = rows[0].get("payload");
    assert_eq!(payload["snapshot"]["reconnects"], 5);
    assert_eq!(payload["reconnects"], 1);
    use domain::model::{
        FundingCharge, ReconciliationFill, Timestamp, VenueBoundary, VenueHistory,
    };
    use domain::Decimal;
    let history = VenueHistory {
        scope: format!("{bot}:opaque"),
        start: VenueBoundary {
            at_ms: 99,
            size: Decimal::ZERO,
        },
        end: VenueBoundary {
            at_ms: 200,
            size: Decimal::ONE,
        },
        received_ms: 201,
        fill_pages: 1,
        funding_pages: 1,
        funding_from_ms: 0,
        fills: vec![ReconciliationFill {
            tid: 1,
            oid: 2,
            at_ms: 100,
            signed_size: Decimal::ONE,
            fee: Decimal::new(1, 3),
            price: Decimal::from(100),
        }],
        funding: vec![FundingCharge {
            charge_time: Timestamp(150),
            amount: Decimal::new(-1, 4),
        }],
    };
    store.save_venue_history(&history).await.unwrap();
    assert!(store.save_venue_history(&history).await.is_err());
    let reader = PgStore::connect(&uri()).await.unwrap();
    assert_eq!(
        reader.latest_venue_boundary(&history.scope).await.unwrap(),
        Some(history.end.clone())
    );
    let docs = reader.load_audit_documents(&bot, 100, 200).await.unwrap();
    let saved = docs.venue_history.first().unwrap();
    assert_eq!(saved.fills, history.fills);
    assert_eq!(saved.funding, history.funding);
    assert_eq!(docs.audit_log.last(), Some(&boundary));
    assert_eq!(docs.audit_late, vec![pending]);
    let next = store.load_audit_documents(&bot, 200, 300).await.unwrap();
    assert!(next.audit_late.is_empty());
    assert_eq!(next.audit_log.first(), Some(&record));
    assert!(next.audit_log.contains(&operational));
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn candle_archive_and_log_commit_together_even_on_reobservation() {
    use domain::trace::{CandleSnapshot, MarketId, PriceSource, Timeframe, TimestampMs};
    let store = migrated().await;
    let audit = store.audit_store().await.unwrap();
    let fixture: CandleRecord = serde_json::from_str(
        include_str!("../../../market-data/tests/fixtures/audit_candles.ndjson")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let bot = unique("audit");
    let scope = AuditScope {
        bot: bot.clone(),
        market: fixture.stream.market.clone(),
        network: fixture.stream.network.clone(),
        account_ref: "opaque".into(),
        mode: Mode::Exchange,
    };
    let lease = store
        .acquire_lease(
            &AuditStore::lease_id(&scope).unwrap(),
            "observer",
            60000,
            now(),
        )
        .await
        .unwrap();
    let make = |seq, volume| {
        let observed_at = fixture.observed_at.0 + seq;
        AuditRecord::new(
            scope.clone(),
            seq,
            observed_at as i64,
            observed_at as i64,
            lease.epoch,
            AuditEvent::CandleObserved(CandleSnapshot {
                market: MarketId(scope.market.clone()),
                timeframe: Timeframe(fixture.stream.timeframe.clone()),
                source: PriceSource(bot.clone()),
                open_time: TimestampMs(fixture.open_time.0),
                close_time: TimestampMs(fixture.close_time.0),
                observed_at: TimestampMs(observed_at),
                open: fixture.open,
                high: fixture.high,
                low: fixture.low,
                close: fixture.close,
                volume,
            }),
        )
    };
    audit
        .append(&lease, &make(1, fixture.volume))
        .await
        .unwrap();
    audit
        .append(&lease, &make(2, fixture.volume))
        .await
        .unwrap();
    assert!(audit
        .append(&lease, &make(3, fixture.volume + domain::Decimal::ONE))
        .await
        .is_err());
    assert_eq!(audit.cursor(&scope).await.unwrap(), 2);
    let db = PgPool::connect(&uri()).await.unwrap();
    let rows: Vec<(domain::Decimal, chrono::DateTime<chrono::Utc>)> =
        sqlx::query_as("SELECT open, observed_at FROM bot.audit_candles WHERE source = $1")
            .bind(&bot)
            .fetch_all(&db)
            .await
            .unwrap();
    // The archive keeps the first observation.
    let [(open, observed_at)] = rows.as_slice() else {
        panic!("one archived candle expected")
    };
    assert_eq!(*open, fixture.open);
    assert_eq!(
        observed_at.timestamp_millis(),
        fixture.observed_at.0 as i64 + 1
    );
}
