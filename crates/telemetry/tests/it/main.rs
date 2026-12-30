#![allow(clippy::unwrap_used, clippy::expect_used)]

use audit::{AuditEvent, AuditRecord, AuditScope, StartupRecord};
use domain::trace::Mode;
use futures::TryStreamExt;
use market_data::dataset::CandleRecord;
use mongodb::bson::{doc, oid::ObjectId, DateTime, Document};
use telemetry::{AuditAppend, AuditStore, MongoStore};

#[tokio::test]
#[ignore = "requires an isolated MongoDB replica set via MONGODB_URI"]
async fn audit_is_immutable_and_fenced_across_restart() {
    let uri = std::env::var("MONGODB_URI").expect("isolated MongoDB URI");
    let store = MongoStore::connect(&uri).await.unwrap();
    let audit = store.audit_store().await.unwrap();
    let mut candle: CandleRecord = serde_json::from_str(
        include_str!("../../../market-data/tests/fixtures/audit_candles.ndjson")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let bot = ObjectId::new().to_hex();
    candle.stream.source = bot.clone();
    let scope = AuditScope {
        bot: bot.clone(),
        network: candle.stream.network.clone(),
        market: candle.stream.market.clone(),
        account_ref: "opaque".into(),
        mode: Mode::Paper,
    };
    let id = AuditStore::lease_id(&scope).unwrap();
    let now = || DateTime::now().timestamp_millis();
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
    let restarted = MongoStore::connect(&uri).await.unwrap();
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

    let db = mongodb::Client::with_uri_str(&uri)
        .await
        .unwrap()
        .default_database()
        .unwrap();
    for (name, keys) in [
        ("audit_log", doc! {"scope": 1, "seq": 1}),
        ("audit_candles", doc! {"stream": 1, "open_time": 1}),
    ] {
        let indexes: Vec<_> = db
            .collection::<Document>(name)
            .list_indexes()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(indexes
            .iter()
            .any(|i| i.keys == keys && i.options.as_ref().and_then(|o| o.unique) == Some(true)));
        assert!(indexes
            .iter()
            .all(|i| i.options.as_ref().and_then(|o| o.expire_after).is_none()));
    }
    let saved = db
        .collection::<Document>("audit_candles")
        .find_one(doc! {"stream.source": &bot})
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.get_str("open").unwrap(), candle.open.to_string());
    assert_eq!(
        saved.get_i64("observed_at").unwrap() as u64,
        candle.observed_at.0
    );
    let saved = db
        .collection::<Document>("audit_log")
        .find_one(doc! {"_id": &record.envelope.record_id})
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        AuditRecord::from_json_line(saved.get_str("record").unwrap()).unwrap(),
        record
    );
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
    let logs = db.collection::<Document>("bot_events");
    let filter = doc! {"botName":&bot,"event":"order_outcome"};
    assert!(audit.append(&first, &operational).await.is_err());
    assert_eq!(logs.count_documents(filter.clone()).await.unwrap(), 0);
    for _ in 0..2 {
        audit.append(&second, &operational).await.unwrap();
    }
    assert_eq!(logs.count_documents(filter.clone()).await.unwrap(), 1);
    let logged = logs.find_one(filter).await.unwrap().unwrap();
    assert_eq!(
        logged.get_datetime("timestamp").unwrap().timestamp_millis(),
        90
    );
    let payload = logged.get_document("payload").unwrap();
    assert_eq!(
        payload.get_str("record_id").unwrap(),
        operational.envelope.record_id
    );
    assert_eq!(payload.get_str("trade_id").unwrap(), "trade");
    assert_eq!(
        payload.get_str("exchange_order_id").unwrap(),
        u64::MAX.to_string()
    );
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
    let filter = doc! {"botName":&bot,"event":"connection_observed","payload.snapshot.reconnects":5,"payload.reconnects":1};
    assert_eq!(logs.count_documents(filter).await.unwrap(), 1);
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
    let reader = MongoStore::connect(&uri).await.unwrap();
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
#[ignore = "requires an isolated local MongoDB replica set"]
async fn candle_archive_and_log_commit_together_even_on_reobservation() {
    use domain::trace::{CandleSnapshot, MarketId, PriceSource, Timeframe, TimestampMs};
    let uri = std::env::var("MONGODB_URI").unwrap();
    let store = MongoStore::connect(&uri).await.unwrap();
    let audit = store.audit_store().await.unwrap();
    let fixture: CandleRecord = serde_json::from_str(
        include_str!("../../../market-data/tests/fixtures/audit_candles.ndjson")
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let bot = ObjectId::new().to_hex();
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
            DateTime::now().timestamp_millis(),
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
    let db = mongodb::Client::with_uri_str(&uri)
        .await
        .unwrap()
        .default_database()
        .unwrap();
    let candles = db.collection::<Document>("audit_candles");
    let filter = doc! {"stream.source":&bot};
    assert_eq!(candles.count_documents(filter.clone()).await.unwrap(), 1);
    let row = candles.find_one(filter).await.unwrap().unwrap();
    assert_eq!(row.get_str("open").unwrap(), fixture.open.to_string());
    assert_eq!(
        row.get_i64("close_time").unwrap(),
        fixture.close_time.0 as i64
    );
    assert_eq!(
        row.get_i64("observed_at").unwrap(),
        fixture.observed_at.0 as i64 + 1
    );
}
