#![allow(clippy::unwrap_used)]

use domain::Timestamp;
use market_data::dataset::{CandleRecord, Manifest, Observation, Range, Requirement, Stream};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

const FIXTURE: &str = include_str!("../fixtures/audit_candles.ndjson");
const MIDNIGHT: u64 = 1704067200000;
const STEP: u64 = 300000;

fn bar() -> CandleRecord {
    serde_json::from_str(FIXTURE).unwrap()
}

struct Dataset(PathBuf);
impl Dataset {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "dataset-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn write(&self, s: &Stream, text: &str) {
        let name = s.id.filename(*s.days.first().unwrap()).unwrap();
        fs::write(self.0.join(name), text).unwrap();
    }
    fn save(&self, m: &Manifest) -> String {
        fs::write(self.0.join("manifest.json"), m.canonical_bytes().unwrap()).unwrap();
        m.identity().unwrap()
    }
    fn paper(&self, s: &Stream, id: &str) -> std::io::Result<Manifest> {
        Manifest::verify_paper(
            &self.0,
            id,
            &[Requirement {
                id: s.id.clone(),
                range: s.range,
            }],
        )
    }
}
impl Drop for Dataset {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn stream() -> Stream {
    let b = bar();
    Stream {
        id: b.stream,
        observation: Observation::Measured,
        range: Range {
            start: b.open_time,
            end: b.close_time,
        },
        days: vec!["2023-12-31".parse().unwrap()],
    }
}

#[test]
fn shared_audit_candle_round_trip_and_pinned_identity() {
    assert_eq!(serde_json::to_string(&bar()).unwrap(), FIXTURE.trim_end());
    let d = Dataset::new();
    let s = stream();
    d.write(&s, FIXTURE);
    let mut m = Manifest::build(&d.0, vec![s.clone()]).unwrap();
    let id = d.save(&m);
    assert_eq!(d.paper(&s, &id).unwrap(), m);
    let verified = m.streams.first().unwrap();
    let day = *s.days.first().unwrap();
    assert_eq!(verified.read_day(&d.0, day).unwrap(), [bar()]);
    d.write(&s, &FIXTURE.replace("101", "100"));
    assert!(verified.read_day(&d.0, day).is_err());
    assert!(Manifest::verify(&d.0, &id).is_err());
    d.write(&s, FIXTURE);
    m.streams.first_mut().unwrap().stream.observation = Observation::Simulated;
    assert_ne!(d.save(&m), id);
    assert!(Manifest::verify(&d.0, &id).is_err());
    m.streams.first_mut().unwrap().files.clear();
    assert!(Manifest::verify(&d.0, &d.save(&m)).is_err());
}

#[test]
fn rejects_bad_rows_even_when_building_a_new_manifest() {
    let d = Dataset::new();
    let s = stream();
    for text in [
        FIXTURE.repeat(2),
        FIXTURE.replace("102", "100"),
        FIXTURE.replace("99", "0"),
        FIXTURE.replace("100.10", "NaN"),
        FIXTURE.replace("\"0\"", "\"-1\""),
        FIXTURE.replace("1704066900000", "1704066900001"),
        FIXTURE.replace("1704067200123", "1704067199999"),
        FIXTURE.replace("BTC", "ETH"),
        FIXTURE.replace("100.10", "0.00000000000000000000000000001"),
        String::new(),
    ] {
        d.write(&s, &text);
        assert!(Manifest::build(&d.0, vec![s.clone()]).is_err(), "{text}");
    }
}

#[test]
fn utc_boundary_gap_is_reported_and_blocks_replay() {
    let d = Dataset::new();
    let mut s = stream();
    d.write(&s, FIXTURE);
    let day = "2024-01-01".parse().unwrap();
    s.days.push(day);
    s.range.end = Timestamp(MIDNIGHT + 2 * STEP);
    let path = d.0.join(s.id.filename(day).unwrap());
    let mut second = bar();
    second.open_time = Timestamp(MIDNIGHT + STEP);
    second.close_time = s.range.end;
    second.observed_at = s.range.end;
    let last = serde_json::to_string(&second).unwrap();
    fs::write(&path, &last).unwrap();
    let m = Manifest::build(&d.0, vec![s.clone()]).unwrap();
    assert_eq!(
        m.streams.first().unwrap().gaps,
        [Range {
            start: Timestamp(MIDNIGHT),
            end: second.open_time
        }]
    );
    assert!(d.paper(&s, &d.save(&m)).is_err());
    second.close_time = second.open_time;
    second.open_time = Timestamp(MIDNIGHT);
    fs::write(
        path,
        format!("{}\n{last}", serde_json::to_string(&second).unwrap()),
    )
    .unwrap();
    let full = Manifest::build(&d.0, vec![s.clone()]).unwrap();
    assert!(d.paper(&s, &d.save(&full)).is_ok());
}

#[test]
fn paper_requires_settlement_and_checks_its_coverage() {
    let d = Dataset::new();
    let mut primary = stream();
    primary.id.timeframe = "15m".into();
    primary.range.start = Timestamp(MIDNIGHT - 3 * STEP);
    d.write(
        &primary,
        &FIXTURE
            .replace("5m", "15m")
            .replace("1704066900000", "1704066300000"),
    );
    let m = Manifest::build(&d.0, vec![primary.clone()]).unwrap();
    assert!(d.paper(&primary, &d.save(&m)).is_err());
    let settlement = stream();
    d.write(&settlement, FIXTURE);
    let both = Manifest::build(&d.0, vec![primary.clone(), settlement.clone()]).unwrap();
    assert_eq!(
        both,
        Manifest::build(&d.0, vec![settlement, primary.clone()]).unwrap()
    );
    assert!(d.paper(&primary, &d.save(&both)).is_err());
}
