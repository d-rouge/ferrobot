//! Candles and funding rates of Lighter, stored once by UTC day and shared by
//! every backtest. They are public data and belong to no user.
use super::runner::{Failure, Progress};
use crate::launch::Gate;
use crate::settings::SOURCE;
use chrono::{DateTime, NaiveDate};
use domain::model::{Candle, Timeframe, Timestamp};
use exchange_port::ExchangeError;
use lighter::{interval_ms, Perpetual, MAX_SETTLEMENTS};
use market_data::dataset::{
    CandleRecord, FundingManifest, FundingRate, Manifest, Observation, Range, Stream, StreamId,
};
use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::sleep;

const DAY_MS: u64 = 86_400_000;
const HOUR_MS: u64 = 3_600_000;
/// The venue answers with no more candles than this.
const PAGE: u64 = 500;
/// Bots share the 60 requests a minute that Lighter allows from one address.
/// This leaves them two thirds.
const REQUEST_GAP: Duration = Duration::from_secs(3);
const RETRIES: usize = 5;
const RETRY_AFTER: Duration = Duration::from_secs(30);
const TIMEFRAMES: [&str; 7] = ["1m", "5m", "15m", "30m", "1h", "4h", "1d"];

pub(super) struct Archive {
    root: PathBuf,
    gate: Gate,
}

/// What a job needs: whole UTC days of one market.
pub(super) struct Need {
    pub(super) range: Range,
    /// Candle durations in milliseconds, in addition to 5m.
    pub(super) intervals: Vec<u64>,
}

/// Consecutive days, `[start, end)` in milliseconds.
type Span = (u64, u64);

fn day(ms: u64) -> Result<NaiveDate, Failure> {
    i64::try_from(ms)
        .ok()
        .and_then(DateTime::from_timestamp_millis)
        .map(|time| time.date_naive())
        .ok_or_else(|| Failure::new("data_unusable", format!("invalid time {ms}")))
}

fn unusable(error: impl std::fmt::Display) -> Failure {
    Failure::new("data_unusable", error.to_string())
}

/// Replace the file at once, so a cut-off write never looks like a whole day.
fn save(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let partial = path.with_extension(format!("partial-{}", std::process::id()));
    let mut file = fs::File::create(&partial)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(partial, path)
}

fn record(bar: Candle) -> Result<CandleRecord, Failure> {
    // The adapter closes a candle one millisecond before the next one opens.
    let close_time = Timestamp(bar.close_time.0 + 1);
    let candle = CandleRecord {
        stream: StreamId {
            network: bar.symbol.network,
            product: "perp".into(),
            market: bar.symbol.market,
            source: SOURCE.into(),
            timeframe: bar.timeframe.0,
        },
        open_time: bar.open_time,
        close_time,
        observed_at: close_time,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume,
    };
    candle.validate().map_err(unusable)?;
    Ok(candle)
}

impl Archive {
    pub(super) fn new(root: PathBuf) -> Self {
        Self {
            root,
            gate: Gate::default(),
        }
    }

    /// Fetch what is missing, then describe the exact files of this job in
    /// `study`. Returns the identity of that dataset.
    pub(super) async fn prepare(
        &self,
        venue: &Perpetual,
        need: &Need,
        study: &Path,
        progress: &Progress,
    ) -> Result<String, Failure> {
        let symbol = &venue.pair.symbol;
        let root = self.root.join(&symbol.market);
        fs::create_dir_all(&root).map_err(unusable)?;
        let stream = |timeframe: &str| StreamId {
            network: symbol.network.clone(),
            product: "perp".into(),
            market: symbol.market.clone(),
            source: SOURCE.into(),
            timeframe: timeframe.into(),
        };
        let mut candles = Vec::new();
        for timeframe in TIMEFRAMES {
            let interval = interval_ms(&Timeframe(timeframe.into())).map_err(unusable)?;
            if timeframe == "5m" || need.intervals.contains(&interval) {
                candles.push((stream(timeframe), interval));
            }
        }
        let hourly = stream("1h");
        let mut days = Vec::new();
        let mut at = need.range.start.0;
        while at < need.range.end.0 {
            days.push(day(at)?);
            at += DAY_MS;
        }

        let mut missing = Vec::new();
        for (id, interval) in &candles {
            let spans = absent(&root, need.range, |day| id.filename(day))?;
            missing.push((id, *interval, spans));
        }
        let rates = absent(&root, need.range, |day| {
            FundingManifest::filename(&hourly, day)
        })?;
        let requests = |spans: &[Span], row_ms: u64, page: u64| -> u64 {
            let rows = |(start, end): &Span| ((end - start) / row_ms).div_ceil(page);
            spans.iter().map(rows).sum()
        };
        let total = missing
            .iter()
            .map(|(_, interval, spans)| requests(spans, *interval, PAGE))
            .sum::<u64>()
            + requests(&rates, HOUR_MS, MAX_SETTLEMENTS)
            + 1;
        let mut done = 0;
        let mut step = || {
            done += 1;
            progress.prepared(done as f64 / total as f64);
        };
        for (id, interval, spans) in missing {
            for span in spans {
                self.candles(venue, &root, id, interval, span, &mut step)
                    .await?;
            }
        }
        for span in rates {
            self.rates(venue, &root, &hourly, span, &mut step).await?;
        }
        let study = study.to_owned();
        let range = need.range;
        tokio::task::spawn_blocking(move || describe(&root, &study, candles, &hourly, &days, range))
            .await
            .map_err(unusable)?
            .map_err(unusable)
    }

    async fn candles(
        &self,
        venue: &Perpetual,
        root: &Path,
        id: &StreamId,
        interval: u64,
        (start, end): Span,
        step: &mut impl FnMut(),
    ) -> Result<(), Failure> {
        let mut at = start;
        let mut open = start;
        let mut rows = Vec::new();
        while at < end {
            let count = ((end - at) / interval).min(PAGE);
            let until = at + count * interval;
            let timeframe = Timeframe(id.timeframe.clone());
            let page = self
                .fetch(|| venue.history(timeframe.clone(), count as usize, Timestamp(until)))
                .await?;
            for bar in page {
                rows.push(record(bar)?);
            }
            at = until;
            step();
            while open + DAY_MS <= at {
                let next = open + DAY_MS;
                let split = rows.partition_point(|row| row.open_time.0 < next);
                let mut bytes = Vec::new();
                for row in rows.drain(..split) {
                    serde_json::to_writer(&mut bytes, &row).map_err(unusable)?;
                    bytes.push(b'\n');
                }
                store(root.join(id.filename(day(open)?).map_err(unusable)?), bytes).await?;
                open = next;
            }
        }
        Ok(())
    }

    async fn rates(
        &self,
        venue: &Perpetual,
        root: &Path,
        id: &StreamId,
        (start, end): Span,
        step: &mut impl FnMut(),
    ) -> Result<(), Failure> {
        // From one hour before, because the venue call excludes its start.
        let mut at = start - HOUR_MS;
        let last = end - HOUR_MS;
        let mut rows = Vec::new();
        while at < last {
            let until = last.min(at + MAX_SETTLEMENTS * HOUR_MS);
            let page = self
                .fetch(|| venue.settlements(Timestamp(at), Timestamp(until)))
                .await?;
            rows.extend(
                page.into_iter()
                    .map(|(time, rate)| FundingRate { time, rate }),
            );
            at = until;
            step();
        }
        if rows.len() as u64 != (end - start) / HOUR_MS {
            return Err(Failure::new(
                "no_history",
                format!(
                    "Lighter does not have every funding rate from {} to {}",
                    day(start)?,
                    day(last)?
                ),
            ));
        }
        for rows in rows.chunks((DAY_MS / HOUR_MS) as usize) {
            let Some(first) = rows.first() else { continue };
            let path =
                root.join(FundingManifest::filename(id, day(first.time.0)?).map_err(unusable)?);
            let mut bytes = Vec::new();
            FundingManifest::write_day(&mut bytes, rows).map_err(unusable)?;
            store(path, bytes).await?;
        }
        Ok(())
    }

    /// Wait for a turn, and try again when the venue is busy or unreachable.
    async fn fetch<T, F>(&self, request: impl Fn() -> F) -> Result<T, Failure>
    where
        F: std::future::Future<Output = Result<T, ExchangeError>>,
    {
        let mut attempt = 0;
        loop {
            self.gate.turn(REQUEST_GAP).await;
            let error = match request().await {
                Ok(page) => return Ok(page),
                Err(error) => error,
            };
            match error {
                // The venue answered, but without all the rows asked for.
                ExchangeError::Protocol { .. } => {
                    return Err(Failure::new(
                        "no_history",
                        format!(
                            "Lighter does not have the whole period: {}",
                            error.message()
                        ),
                    ))
                }
                _ if attempt < RETRIES => attempt += 1,
                _ => return Err(Failure::new("venue_unavailable", error.message())),
            }
            sleep(RETRY_AFTER).await;
        }
    }
}

/// The days of the range without a file, joined when they follow each other.
fn absent(
    root: &Path,
    range: Range,
    name: impl Fn(NaiveDate) -> std::io::Result<String>,
) -> Result<Vec<Span>, Failure> {
    let mut spans: Vec<Span> = Vec::new();
    let mut at = range.start.0;
    while at < range.end.0 {
        let next = at + DAY_MS;
        if !root.join(name(day(at)?).map_err(unusable)?).is_file() {
            match spans.last_mut() {
                Some((_, end)) if *end == at => *end = next,
                _ => spans.push((at, next)),
            }
        }
        at = next;
    }
    Ok(spans)
}

async fn store(path: PathBuf, bytes: Vec<u8>) -> Result<(), Failure> {
    tokio::task::spawn_blocking(move || save(&path, &bytes))
        .await
        .map_err(unusable)?
        .map_err(unusable)
}

/// Give the study its own view of the shared files. They are never changed
/// after they are written, so a link is as good as a copy.
fn describe(
    root: &Path,
    study: &Path,
    candles: Vec<(StreamId, u64)>,
    hourly: &StreamId,
    days: &[NaiveDate],
    range: Range,
) -> std::io::Result<String> {
    let link = |name: String| {
        let (from, to) = (root.join(&name), study.join(name));
        match fs::hard_link(&from, &to) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(()),
            // Another file system, or one without links.
            Err(_) => fs::copy(from, to).map(|_| ()),
            Ok(()) => Ok(()),
        }
    };
    let mut streams = Vec::new();
    for (id, _) in candles {
        for &day in days {
            link(id.filename(day)?)?;
        }
        streams.push(Stream {
            id,
            observation: Observation::Simulated,
            range,
            days: days.to_vec(),
        });
    }
    for &day in days {
        link(FundingManifest::filename(hourly, day)?)?;
    }
    let mut manifest = Manifest::build(study, streams)?;
    manifest.funding = Some(FundingManifest::build(
        study,
        hourly.clone(),
        Observation::Simulated,
        days.iter().copied(),
    )?);
    fs::write(study.join("manifest.json"), manifest.canonical_bytes()?)?;
    manifest.identity()
}
