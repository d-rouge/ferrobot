use super::*;
use chrono::DateTime;
use market_data::dataset::{CandleRecord, Manifest, Observation, Range, Stream, StreamId};
use roboperp_bot::paper_session::{DatasetWindow, EventClock, PaperSession, QuoteSettings};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

pub(super) struct Dataset(pub(super) PathBuf);
impl Dataset {
    pub(super) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "paper-feed-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn build(&self, changed: bool, delay: i64) -> (Range, String) {
        let midnight = boundary();
        let start = midnight - 50 * ENTRY_INTERVAL;
        let end = midnight + ENTRY_INTERVAL;
        self.build_range(start, end, changed, delay)
    }
    pub(super) fn three_days(&self) -> (Range, String) {
        let start = boundary();
        self.build_range(
            start,
            start + chrono::Duration::days(3).num_milliseconds(),
            false,
            0,
        )
    }
    fn build_range(&self, start: i64, end: i64, changed: bool, delay: i64) -> (Range, String) {
        let midnight = boundary();
        let range = Range {
            start: Timestamp(start as u64),
            end: Timestamp(end as u64),
        };
        let (trend, entry) = strategy_runtime::ema_history();
        let mut streams = vec![];
        for (frame, interval, history) in [
            ("5m", PROTECTION_INTERVAL, entry),
            ("15m", ENTRY_INTERVAL, trend),
        ] {
            let id = StreamId {
                market: "BTC".into(),
                network: "testnet".into(),
                product: "perp".into(),
                source: "sample".into(),
                timeframe: frame.into(),
            };
            let mut days = BTreeMap::<_, String>::new();
            for at in (start..end).step_by(interval as usize) {
                let time = Timestamp(at as u64);
                let close = Timestamp((at + interval) as u64);
                let mut row = CandleRecord {
                    stream: id.clone(),
                    open_time: time,
                    close_time: close,
                    observed_at: close,
                    open: 114.into(),
                    high: 115.into(),
                    low: 113.into(),
                    close: 114.into(),
                    volume: 1.into(),
                };
                if let Some(b) = history.iter().find(|b| b.open_time - NOW == at - midnight) {
                    row.open = Decimal::try_from(b.open).unwrap();
                    row.high = Decimal::try_from(b.high).unwrap();
                    row.low = Decimal::try_from(b.low).unwrap();
                    row.close = Decimal::try_from(b.close).unwrap();
                }
                if frame == "5m" && at + interval == midnight {
                    row.observed_at = Timestamp((midnight + delay) as u64);
                }
                if changed && at == midnight {
                    row.high = 900.into();
                    row.low = 1.into();
                    row.close = 20.into();
                    row.volume = 9000.into();
                }
                let day = DateTime::from_timestamp_millis(at).unwrap().date_naive();
                let text = days.entry(day).or_default();
                text.push_str(&serde_json::to_string(&row).unwrap());
                text.push('\n');
            }
            for (day, text) in &days {
                fs::write(self.0.join(id.filename(*day).unwrap()), text).unwrap();
            }
            streams.push(Stream {
                id,
                observation: Observation::Simulated,
                range,
                days: days.into_keys().collect(),
            });
        }
        let m = Manifest::build(&self.0, streams).unwrap();
        fs::write(self.0.join("manifest.json"), m.canonical_bytes().unwrap()).unwrap();
        (range, m.identity().unwrap())
    }
}
impl Drop for Dataset {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn boundary() -> i64 {
    DateTime::from_timestamp_millis(NOW)
        .unwrap()
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis()
}

async fn run(ask_size: Decimal, changed: bool, delay: i64) -> (Vec<Value>, Vec<JournalEvent>) {
    let data = Dataset::new();
    let (range, hash) = data.build(changed, delay);
    let window = DatasetWindow {
        root: &data.0,
        identity: &hash,
        source: "sample",
        range,
    };
    let mut config = paper_runtime_config();
    config.entry_interval_ms = PROTECTION_INTERVAL;
    let mut clock = EventClock::default();
    let strategy = strategies::EmaAtrPullback::new(strategies::EMA_ATR_DEFAULTS, "BTC").unwrap();
    let session = PaperSession::new(
        Arc::new(PaperRuntime::new(config).unwrap()),
        Some((strategy, strategy_runtime::SETTINGS)),
        &mut clock,
    );
    let settings = QuoteSettings {
        spread_bps: 10.into(),
        bid_size: 10.into(),
        ask_size,
    };
    let mut trace = vec![];
    let result = session
        .replay_dataset(window, settings, &mut clock, |at, v| {
            if at <= boundary() {
                trace.push(v)
            }
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(result.model.settings, settings);
    let fills = session
        .runtime()
        .journal_events()
        .into_iter()
        .filter(|e| e.timestamp.0 <= boundary() as u64)
        .collect();
    (trace, fills)
}

#[tokio::test]
async fn generated_books_are_reproducible_and_respect_depth_across_utc_files() {
    let thin = Decimal::new(2, 1);
    let (trace, fills) = run(thin, false, 0).await;
    assert_eq!(fills.len(), 1, "{:?}", trace.last());
    let quote = &trace.last().unwrap()["quote"];
    assert_eq!(fills[0].timestamp, Timestamp(boundary() as u64));
    assert_eq!(
        fills[0].price,
        serde_json::from_value::<Decimal>(quote["ask"].clone()).unwrap()
    );
    let bid: Decimal = serde_json::from_value(quote["bid"].clone()).unwrap();
    let ask: Decimal = serde_json::from_value(quote["ask"].clone()).unwrap();
    let tick = Decimal::try_from(paper_runtime_config().paper.tick_size).unwrap();
    assert_eq!(ask % tick, Decimal::ZERO);
    assert_eq!(bid % tick, Decimal::ZERO);
    let mid = Decimal::from(114);
    let spread = mid * Decimal::from(10) / Decimal::from(10000);
    assert!(bid < mid && mid < ask && ask - bid >= spread && ask - bid < spread + tick + tick);
    assert_eq!(quote["ask_levels"][0]["price"], quote["ask"]);
    assert_eq!(quote["ask_levels"][0]["size"], quote["ask_size"]);
    assert!(fills[0].quantity <= thin);
    let repeated = run(thin, false, 0).await;
    assert_eq!(trace, repeated.0);
    assert_eq!(fills, repeated.1);
    let (changed, changed_fills) = run(thin, true, 0).await;
    assert_eq!(changed, trace);
    assert_eq!(changed_fills, fills);
    let (_, deep) = run(10.into(), false, 0).await;
    assert!(deep[0].quantity > fills[0].quantity);
}

#[tokio::test]
async fn delayed_primary_cannot_use_an_already_observed_open() {
    let (trace, fills) = run(10.into(), false, 1).await;
    assert!(trace.last().unwrap().get("quote").is_some());
    assert!(fills.is_empty());
}

#[tokio::test]
async fn invalid_settings_or_unpinned_dataset_cannot_advance_clock() {
    use roboperp_bot::paper_session::PaperClock;
    let data = Dataset::new();
    let (range, hash) = data.build(false, 0);
    let mut clock = EventClock::default();
    let session = PaperSession::new(
        Arc::new(PaperRuntime::new(paper_runtime_config()).unwrap()),
        None,
        &mut clock,
    );
    let settings = QuoteSettings {
        spread_bps: 10.into(),
        bid_size: 1.into(),
        ask_size: 1.into(),
    };
    for (identity, model) in [
        (
            hash.as_str(),
            QuoteSettings {
                ask_size: Decimal::new(1, 6),
                ..settings
            },
        ),
        (
            hash.as_str(),
            QuoteSettings {
                spread_bps: Decimal::ZERO,
                ..settings
            },
        ),
        ("different", settings),
    ] {
        let window = DatasetWindow {
            root: &data.0,
            identity,
            source: "sample",
            range,
        };
        assert!(session
            .replay_dataset(window, model, &mut clock, |_, _| panic!(
                "unexpected transition"
            ))
            .await
            .is_err());
        assert_eq!(clock.now(), None);
    }
}
