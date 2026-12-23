#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]
//! Convert the Binance USD-M BTCUSDT one-minute CSV on stdin to a new lab project.
use chrono::{DateTime, TimeDelta};
use domain::{Decimal, Timestamp};
use market_data::dataset::{CandleRecord, Manifest, Observation, Range, Stream, StreamId};
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    io::{self, BufRead},
    path::PathBuf,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
fn main() -> Result<()> {
    let root = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .ok_or("expected new output directory")?,
    );
    let mut minutes = vec![];
    let mut input = io::stdin().lock().lines();
    if !input
        .next()
        .ok_or("empty input")??
        .starts_with("open_time,open,high,low,close,volume,close_time,")
    {
        return Err("unexpected CSV header".into());
    }
    let minute = TimeDelta::minutes(1).num_milliseconds() as u64;
    let id = StreamId {
        market: "BTCUSDT".into(),
        network: "historical".into(),
        product: "perp".into(),
        source: "binance".into(),
        timeframe: "1m".into(),
    };
    let mut expected = None;
    for line in input {
        let text = line?;
        let mut fields = text.split(',');
        let mut read = || fields.next().ok_or("missing field");
        let open_time = Timestamp(read()?.parse()?);
        let close_time = Timestamp(open_time.0.checked_add(minute).ok_or("time overflow")?);
        let row = CandleRecord {
            stream: id.clone(),
            open_time,
            close_time,
            observed_at: close_time,
            open: Decimal::from_str_exact(read()?)?,
            high: Decimal::from_str_exact(read()?)?,
            low: Decimal::from_str_exact(read()?)?,
            close: Decimal::from_str_exact(read()?)?,
            volume: Decimal::from_str_exact(read()?)?,
        };
        if expected.is_some_and(|at| at != open_time)
            || read()?.parse::<u64>()? != close_time.0 - 1
            || row.volume < Decimal::ZERO
            || row.low <= Decimal::ZERO
            || row.low > row.open.min(row.close)
            || row.high < row.open.max(row.close)
        {
            return Err("invalid or discontinuous 1m data".into());
        }
        expected = Some(close_time);
        minutes.push(row);
    }
    let range = Range {
        start: minutes.first().ok_or("no candles")?.open_time,
        end: expected.ok_or("no close")?,
    };
    if !minutes.len().is_multiple_of(15) || !range.start.0.is_multiple_of(15 * minute) {
        return Err("incomplete 15m interval".into());
    }
    fs::create_dir(&root)?;
    let mut streams = vec![];
    for count in [5, 15] {
        let id = StreamId {
            timeframe: format!("{count}m"),
            ..id.clone()
        };
        let mut files = BTreeMap::<_, Vec<u8>>::new();
        for chunk in minutes.chunks_exact(count) {
            let mut row = chunk.first().ok_or("empty group")?.clone();
            row.stream = id.clone();
            for next in chunk.iter().skip(1) {
                row.high = row.high.max(next.high);
                row.low = row.low.min(next.low);
                row.close = next.close;
                row.close_time = next.close_time;
                row.observed_at = next.close_time;
                row.volume = row
                    .volume
                    .checked_add(next.volume)
                    .ok_or("volume overflow")?;
            }
            let day = DateTime::from_timestamp_millis(i64::try_from(row.open_time.0)?)
                .ok_or("invalid UTC day")?
                .date_naive();
            let bytes = files.entry(day).or_default();
            serde_json::to_writer(&mut *bytes, &row)?;
            bytes.push(b'\n');
        }
        for (&day, bytes) in &files {
            fs::write(root.join(id.filename(day)?), bytes)?;
        }
        streams.push(Stream {
            id,
            observation: Observation::Simulated,
            range,
            days: files.into_keys().collect(),
        });
    }
    let manifest = Manifest::build(&root, streams)?;
    fs::write(root.join("manifest.json"), manifest.canonical_bytes()?)?;
    println!("{}", manifest.identity()?);
    Ok(())
}
