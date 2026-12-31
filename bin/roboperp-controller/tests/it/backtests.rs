//! The queue with real processes and a real database. The stub never completes
//! a backtest: the tests of roboperp-bot cover the results.
use crate::supervision::{database, FIRST, OTHER, OWNER, SECOND};
use crate::{markets, settings};
use chrono::{NaiveDate, TimeDelta, Utc};
use lighter::Perpetual;
use market_data::dataset::{CandleRecord, FundingManifest, FundingRate, StreamId};
use roboperp_controller::backtests::{runner::Runner, Backtests};
use roboperp_controller::launch::{Catalog, Source};
use roboperp_controller::settings::BacktestSettings;
use roboperp_controller::store::Store;
use roboperp_controller::supervisor::Refusal;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const THIRD: &str = "33333333333333333333333333333333";

fn last_day() -> NaiveDate {
    Utc::now().date_naive() - TimeDelta::days(2)
}

fn request(market: &str) -> BacktestSettings {
    let mut settings = settings();
    let fields = settings.as_object_mut().unwrap();
    fields.remove("mode");
    fields.insert("market".into(), json!(market));
    fields.insert("from".into(), json!(last_day()));
    fields.insert("to".into(), json!(last_day()));
    fields.insert(
        "strategy".into(),
        json!({"kind": "regimeRouter", "stopScale": 1.0}),
    );
    serde_json::from_value(settings).unwrap()
}

fn catalog() -> Vec<Perpetual> {
    let named = |name: &str| {
        let mut market = markets().remove(0);
        market.pair.base = name.into();
        market.pair.symbol.market = format!("{name}-PERP");
        market
    };
    vec![named("SLOW"), named("GREEDY"), named("BROKEN")]
}

/// Flat prices for every day a job needs, so that nothing is downloaded.
fn history(data: &Path) {
    for market in catalog() {
        let market = market.pair.symbol.market;
        let root = data.join("lighter").join(&market);
        std::fs::create_dir_all(&root).unwrap();
        let stream = |timeframe: &str| StreamId {
            network: "mainnet".into(),
            product: "perp".into(),
            market: market.clone(),
            source: "lighter".into(),
            timeframe: timeframe.into(),
        };
        for age in 0..4 {
            let day = last_day() - TimeDelta::days(age);
            let midnight = day.and_hms_opt(0, 0, 0).unwrap().and_utc();
            let at = |minutes: i64| {
                domain::Timestamp((midnight.timestamp_millis() + minutes * 60_000) as u64)
            };
            for minutes in [5, 15] {
                let id = stream(&format!("{minutes}m"));
                let mut bytes = Vec::new();
                for index in 0..24 * 60 / minutes {
                    let price = domain::Decimal::from(100);
                    let candle = CandleRecord {
                        stream: id.clone(),
                        open_time: at(index * minutes),
                        close_time: at((index + 1) * minutes),
                        observed_at: at((index + 1) * minutes),
                        open: price,
                        high: price,
                        low: price,
                        close: price,
                        volume: price,
                    };
                    serde_json::to_writer(&mut bytes, &candle).unwrap();
                    bytes.push(b'\n');
                }
                std::fs::write(root.join(id.filename(day).unwrap()), bytes).unwrap();
            }
            let rates: Vec<_> = (0..24)
                .map(|hour| FundingRate {
                    time: at(hour * 60),
                    rate: domain::Decimal::ZERO,
                })
                .collect();
            let name = FundingManifest::filename(&stream("1h"), day).unwrap();
            let mut bytes = Vec::new();
            FundingManifest::write_day(&mut bytes, &rates).unwrap();
            std::fs::write(root.join(name), bytes).unwrap();
        }
    }
}

struct Worker(watch::Sender<bool>, JoinHandle<()>);

impl Worker {
    fn start(backtests: &Arc<Backtests>, data: &Path) -> Self {
        let runner = Runner::new(env!("CARGO_BIN_EXE_stub-bot").into(), data, 256);
        let (stop, stopped) = watch::channel(false);
        let idle = Duration::from_millis(50);
        let work = backtests.clone().work(Arc::new(runner), idle, stopped);
        Self(stop, tokio::spawn(work))
    }

    async fn stop(self) {
        self.0.send_replace(true);
        self.1.await.unwrap();
    }
}

async fn view(backtests: &Backtests, id: &str) -> Value {
    serde_json::to_value(backtests.get(OWNER, id).await.unwrap()).unwrap()
}

async fn until(backtests: &Backtests, id: &str, state: &str) -> Value {
    for _ in 0..400 {
        let view = view(backtests, id).await;
        if view["state"] == state {
            return view;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("never {state}: {}", view(backtests, id).await);
}

async fn setup(data: &Path) -> (Arc<Backtests>, String) {
    history(data);
    let uri = database().await;
    let store = Store::new(&uri).unwrap();
    let catalog = Catalog::new(Source::Fixed(catalog()));
    (Backtests::new(store, catalog), uri)
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn jobs_run_in_order_and_a_failure_stays_failed() {
    let dir = tempfile::tempdir().unwrap();
    let (backtests, _) = setup(dir.path()).await;
    backtests
        .create(OWNER, FIRST, request("GREEDY"))
        .await
        .unwrap();
    backtests
        .create(OWNER, SECOND, request("BROKEN"))
        .await
        .unwrap();
    assert_eq!(view(&backtests, FIRST).await["state"], "queued");
    let worker = Worker::start(&backtests, dir.path());
    // A process over its memory cap ends alone, and the queue goes on.
    let greedy = until(&backtests, FIRST, "failed").await;
    assert_eq!(greedy["error"]["code"], "out_of_memory", "{greedy}");
    let broken = until(&backtests, SECOND, "failed").await;
    assert_eq!(broken["error"]["code"], "engine_failed");
    assert!(broken["error"]["message"]
        .as_str()
        .unwrap()
        .contains("stub failure"));
    assert!(broken["startedAt"].as_str() >= greedy["finishedAt"].as_str());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(view(&backtests, FIRST).await, greedy);
    worker.stop().await;
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn cancelling_and_stopping_end_the_process() {
    let dir = tempfile::tempdir().unwrap();
    let (backtests, uri) = setup(dir.path()).await;
    let running = |id: &'static str| {
        // Only this process has the study in its arguments.
        let study = dir.path().join("studies").join(OWNER).join(id);
        std::fs::read_dir("/proc").unwrap().flatten().any(|entry| {
            let line = std::fs::read(entry.path().join("cmdline")).unwrap_or_default();
            String::from_utf8_lossy(&line).contains(study.to_str().unwrap())
        })
    };
    for id in [FIRST, SECOND, THIRD] {
        backtests.create(OWNER, id, request("SLOW")).await.unwrap();
    }
    // A waiting job is dropped before it starts.
    backtests.cancel(OWNER, SECOND).await.unwrap();
    let worker = Worker::start(&backtests, dir.path());
    let first = until(&backtests, FIRST, "running").await;
    assert!(first["progress"].is_number());
    assert!(running(FIRST));
    backtests.cancel(OWNER, FIRST).await.unwrap();
    until(&backtests, THIRD, "running").await;
    assert!(!running(FIRST));
    for id in [FIRST, SECOND] {
        assert_eq!(view(&backtests, id).await["state"], "cancelled");
        backtests.cancel(OWNER, id).await.unwrap();
    }
    // Stopping the worker returns its job to the queue for the next one.
    worker.stop().await;
    assert_eq!(view(&backtests, THIRD).await["state"], "queued");
    assert!(!running(THIRD));

    // A worker that vanished is replaced once its heartbeat is old.
    let worker = Worker::start(&backtests, dir.path());
    until(&backtests, THIRD, "running").await;
    worker.1.abort();
    let mut admin = <sqlx::PgConnection as sqlx::Connection>::connect(&uri)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE controller.backtests SET heartbeat_at = now() - interval '1 hour', attempts = 3",
    )
    .execute(&mut admin)
    .await
    .unwrap();
    let worker = Worker::start(&backtests, dir.path());
    let lost = until(&backtests, THIRD, "failed").await;
    assert_eq!(lost["error"]["code"], "worker_lost");
    worker.stop().await;
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn requests_are_checked_and_belong_to_one_owner() {
    let dir = tempfile::tempdir().unwrap();
    let (backtests, _) = setup(dir.path()).await;
    let code = |result: Result<_, Refusal>| match result.map(|_| ()).unwrap_err() {
        Refusal::Conflict(code, _) => code,
        Refusal::NotFound => "not_found",
        Refusal::Invalid(_) => "invalid",
        Refusal::Leverage(_) => "leverage",
        other => panic!("{other:?}"),
    };
    let mut wrong = request("SLOW");
    wrong.to = Utc::now().date_naive();
    assert_eq!(code(backtests.create(OWNER, FIRST, wrong).await), "invalid");
    let mut wrong = request("SLOW");
    wrong.risk.leverage = 1000;
    assert_eq!(
        code(backtests.create(OWNER, FIRST, wrong).await),
        "leverage"
    );
    let unknown = request("NOPE");
    assert_eq!(
        code(backtests.create(OWNER, FIRST, unknown).await),
        "invalid"
    );

    for _ in 0..2 {
        backtests
            .create(OWNER, FIRST, request("SLOW"))
            .await
            .unwrap();
    }
    assert_eq!(
        code(backtests.create(OWNER, FIRST, request("BROKEN")).await),
        "backtest_exists"
    );
    assert_eq!(
        code(backtests.create(OTHER, FIRST, request("SLOW")).await),
        "not_found"
    );
    assert_eq!(code(backtests.get(OTHER, FIRST).await), "not_found");
    assert_eq!(code(backtests.cancel(OTHER, FIRST).await), "not_found");
    assert_eq!(view(&backtests, FIRST).await["state"], "queued");
    for index in 1..20 {
        let id = format!("{index:032x}");
        backtests.create(OWNER, &id, request("SLOW")).await.unwrap();
    }
    assert_eq!(
        code(backtests.create(OWNER, SECOND, request("SLOW")).await),
        "queue_full"
    );
    backtests
        .create(OTHER, SECOND, request("SLOW"))
        .await
        .unwrap();
}
