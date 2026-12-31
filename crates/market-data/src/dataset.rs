//! Immutable candle datasets for the lab and audit D6. All ranges are [start, end).
mod funding;
mod hyperliquid;
pub use funding::{FundingManifest, FundingRate};
pub use hyperliquid::{HyperliquidManifest, ObservationValue, Settlement};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::path::Path;

use chrono::{DateTime, DurationRound, NaiveDate, TimeDelta};
use domain::{Decimal, Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamId {
    pub network: String,
    pub product: String,
    pub market: String,
    pub source: String,
    pub timeframe: String,
}

/// Audit key = (stream, open_time). Observation time records actual or
/// simulated availability independently of the exclusive close boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandleRecord {
    pub stream: StreamId,
    pub open_time: Timestamp,
    pub close_time: Timestamp,
    pub observed_at: Timestamp,
    #[serde(deserialize_with = "decimal")]
    pub open: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub high: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub low: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub close: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub volume: Decimal,
}

// Reject rounding and non-string numbers at the wire boundary.
fn decimal<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    Decimal::from_str_exact(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    Measured,
    Simulated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Range {
    pub start: Timestamp,
    pub end: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stream {
    pub id: StreamId,
    pub observation: Observation,
    pub range: Range,
    /// UTC open dates, in increasing order.
    pub days: Vec<NaiveDate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyFile {
    pub path: String,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamManifest {
    pub stream: Stream,
    pub schema: String,
    pub time_unit: String,
    pub available_at: String,
    pub files: Vec<DailyFile>,
    pub gaps: Vec<Range>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hyperliquid: Option<HyperliquidManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funding: Option<FundingManifest>,
    pub validator: String,
    pub streams: Vec<StreamManifest>,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn utc(time: Timestamp) -> io::Result<NaiveDate> {
    i64::try_from(time.0)
        .ok()
        .and_then(DateTime::from_timestamp_millis)
        .map(|t| t.date_naive())
        .ok_or_else(|| invalid("invalid UTC timestamp"))
}

impl StreamId {
    fn duration(&self) -> io::Result<u64> {
        for field in [
            &self.network,
            &self.product,
            &self.market,
            &self.source,
            &self.timeframe,
        ] {
            if field.is_empty()
                || field.len() > 40
                || !field
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(invalid("invalid stream identifier"));
            }
        }
        let bad = || invalid("invalid timeframe");
        let (number, unit) = self
            .timeframe
            .split_at_checked(self.timeframe.len().saturating_sub(1))
            .ok_or_else(bad)?;
        let n = number.parse::<i64>().map_err(|_| bad())?;
        if n <= 0 || number.starts_with('0') {
            return Err(bad());
        }
        let delta = match unit {
            "m" => TimeDelta::try_minutes(n),
            "h" => TimeDelta::try_hours(n),
            "d" => TimeDelta::try_days(n),
            _ => None,
        }
        .ok_or_else(bad)?;
        Ok(delta.num_milliseconds() as u64)
    }

    pub fn filename(&self, day: NaiveDate) -> io::Result<String> {
        self.duration()?;
        Ok(format!(
            "{}.{}.{}.{}.{}.{day}.ndjson",
            self.network, self.product, self.market, self.source, self.timeframe
        ))
    }
}

impl CandleRecord {
    /// Map an exclusive-close observation onto the shared perpetual dataset.
    pub fn from_perp_snapshot(network: &str, c: &domain::trace::CandleSnapshot) -> Self {
        Self {
            stream: StreamId {
                network: network.to_owned(),
                product: "perp".into(),
                market: c.market.0.clone(),
                source: c.source.0.clone(),
                timeframe: c.timeframe.0.clone(),
            },
            open_time: Timestamp(c.open_time.0),
            close_time: Timestamp(c.close_time.0),
            observed_at: Timestamp(c.observed_at.0),
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
            volume: c.volume,
        }
    }

    pub fn validate(&self) -> io::Result<()> {
        let duration = self.stream.duration()?;
        utc(self.observed_at)?;
        if !self.open_time.0.is_multiple_of(duration)
            || self.open_time.0.checked_add(duration) != Some(self.close_time.0)
            || self.observed_at < self.close_time
        {
            return Err(invalid("invalid candle grid, close or observation"));
        }
        if self.low <= Decimal::ZERO
            || self.low > self.open.min(self.close)
            || self.high < self.open.max(self.close)
            || self.volume < Decimal::ZERO
        {
            return Err(invalid("invalid OHLCV"));
        }
        Ok(())
    }
}

fn open_file(path: &Path) -> io::Result<BufReader<File>> {
    if !path.symlink_metadata()?.is_file() {
        return Err(invalid("expected regular dataset file"));
    }
    Ok(BufReader::new(File::open(path)?))
}

/// Read one UTC day of hourly rows and the SHA-256 of its bytes.
fn hourly_file<T: serde::de::DeserializeOwned>(
    path: &Path,
    day: NaiveDate,
    time: impl Fn(&T) -> Timestamp,
) -> io::Result<(Vec<T>, String)> {
    // At most 24 rows per UTC day.
    const MAX: u64 = 64 * 1024;
    let mut bytes = Vec::new();
    open_file(path)?.take(MAX + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() as u64 > MAX {
        return Err(invalid("empty or oversized hourly file"));
    }
    let mut previous = None;
    let mut rows = Vec::new();
    for line in std::str::from_utf8(&bytes)
        .map_err(|_| invalid("invalid hourly file encoding"))?
        .lines()
    {
        let row: T =
            serde_json::from_str(line).map_err(|_| invalid("malformed hourly settlement"))?;
        let at = time(&row);
        if utc(at)? != day || at.0 == 0 || previous.is_some_and(|last| at <= last) {
            return Err(invalid("duplicate, misplaced or unordered settlement"));
        }
        let instant = i64::try_from(at.0)
            .ok()
            .and_then(DateTime::from_timestamp_millis)
            .ok_or_else(|| invalid("invalid settlement time"))?;
        if instant.duration_trunc(TimeDelta::hours(1)).ok() != Some(instant) {
            return Err(invalid("settlement off the hour"));
        }
        previous = Some(at);
        rows.push(row);
    }
    Ok((rows, format!("{:x}", Sha256::digest(&bytes))))
}

// Both the initial scan and replay hash the exact bytes being decoded.
fn visit_file(
    root: &Path,
    stream: &StreamId,
    day: NaiveDate,
    mut visit: impl FnMut(CandleRecord) -> io::Result<()>,
) -> io::Result<DailyFile> {
    let path = stream.filename(day)?;
    let mut previous = None;
    let mut reader = open_file(&root.join(&path))?;
    let mut hash = Sha256::new();
    let mut line = Vec::new();
    let mut count = 0_u64;
    loop {
        line.clear();
        const LIMIT: u64 = 16 * 1024;
        let size = reader
            .by_ref()
            .take(LIMIT + 1)
            .read_until(b'\n', &mut line)?;
        if size == 0 {
            break;
        }
        if size as u64 > LIMIT {
            return Err(invalid("oversized candle"));
        }
        hash.update(&line);
        count += 1;
        let bar: CandleRecord = serde_json::from_slice(&line)
            .map_err(|_| invalid(format!("{path}:{count}: malformed candle")))?;
        bar.validate()
            .map_err(|e| invalid(format!("{path}:{count}: {e}")))?;
        if &bar.stream != stream
            || utc(bar.open_time)? != day
            || previous.is_some_and(|end| end > bar.open_time)
        {
            return Err(invalid(format!(
                "{path}:{count}: duplicate, unordered or misplaced candle"
            )));
        }
        previous = Some(bar.close_time);
        visit(bar)?;
    }
    if count == 0 {
        return Err(invalid(format!("empty file {path}")));
    }
    Ok(DailyFile {
        path,
        sha256: format!("{:x}", hash.finalize()),
    })
}

impl StreamManifest {
    /// Buffer one UTC file until its digest matches the verified manifest.
    /// Derive the path from the stream key, never from an input path.
    pub fn read_day(&self, root: &Path, day: NaiveDate) -> io::Result<Vec<CandleRecord>> {
        let file = self
            .stream
            .days
            .binary_search(&day)
            .ok()
            .and_then(|index| self.files.get(index))
            .ok_or_else(|| invalid("missing dataset day"))?;
        let mut rows = Vec::new();
        let actual = visit_file(root, &self.stream.id, day, |bar| {
            rows.push(bar);
            Ok(())
        })?;
        if &actual != file {
            return Err(invalid("dataset changed after verification"));
        }
        Ok(rows)
    }
}

fn scan(root: &Path, stream: Stream) -> io::Result<StreamManifest> {
    let duration = stream.id.duration()?;
    let Range { start, end } = stream.range;
    utc(end)?;
    if start >= end
        || !start.0.is_multiple_of(duration)
        || !end.0.is_multiple_of(duration)
        || stream.days.is_empty()
        || !stream.days.is_sorted_by(|a, b| a < b)
    {
        return Err(invalid("invalid stream range or UTC days"));
    }
    let mut files = Vec::new();
    let mut gaps = Vec::new();
    let mut next = start;
    for &day in &stream.days {
        let file = visit_file(root, &stream.id, day, |bar| {
            if bar.open_time < next || bar.close_time > end {
                return Err(invalid(format!("{day}: candle outside stream range")));
            }
            if next < bar.open_time {
                gaps.push(Range {
                    start: next,
                    end: bar.open_time,
                });
            }
            next = bar.close_time;
            Ok(())
        })?;
        files.push(file);
    }
    if next < end {
        gaps.push(Range { start: next, end });
    }
    Ok(StreamManifest {
        stream,
        schema: "candle/v1".into(),
        time_unit: "ms".into(),
        available_at: "observed_at".into(),
        files,
        gaps,
    })
}

/// Supplied independently by the run, including its warmup.
pub struct Requirement {
    pub id: StreamId,
    pub range: Range,
}

impl Manifest {
    /// Build a diagnostic manifest even when bars are missing.
    pub fn build(root: &Path, mut streams: Vec<Stream>) -> io::Result<Self> {
        streams.sort_by(|a, b| a.id.cmp(&b.id));
        if streams.is_empty() || !streams.is_sorted_by(|a, b| a.id < b.id) {
            return Err(invalid("empty dataset or duplicate stream"));
        }
        Ok(Self {
            hyperliquid: None,
            funding: None,
            validator: "dataset/v1".into(),
            streams: streams
                .into_iter()
                .map(|s| scan(root, s))
                .collect::<io::Result<_>>()?,
        })
    }

    pub fn canonical_bytes(&self) -> io::Result<Vec<u8>> {
        Ok(serde_json_canonicalizer::to_vec(self)?)
    }

    pub fn identity(&self) -> io::Result<String> {
        Ok(format!("{:x}", Sha256::digest(self.canonical_bytes()?)))
    }

    /// Check the pinned identity before opening any declared data files.
    /// Recompute all derived metadata, including cross-day gaps.
    pub fn verify(root: &Path, expected: &str) -> io::Result<Self> {
        let reader = open_file(&root.join("manifest.json"))?;
        let manifest: Self = serde_json::from_reader(reader)?;
        if manifest.identity()? != expected {
            return Err(invalid("dataset identity mismatch"));
        }
        let specs = manifest.streams.iter().map(|s| s.stream.clone()).collect();
        let mut verified = Self::build(root, specs)?;
        if let Some(inputs) = &manifest.hyperliquid {
            inputs.settlements(root)?;
            verified.hyperliquid = Some(inputs.clone());
        }
        if let Some(funding) = &manifest.funding {
            funding.rates(root)?;
            verified.funding = Some(funding.clone());
        }
        if verified != manifest {
            return Err(invalid("dataset content mismatch"));
        }
        Ok(manifest)
    }

    /// Require continuous coverage of each requested interval. Paper runs
    /// also need the same market's 5m settlement stream for that interval.
    pub fn verify_paper(root: &Path, expected: &str, required: &[Requirement]) -> io::Result<Self> {
        if required.is_empty() {
            return Err(invalid("missing run requirements"));
        }
        let manifest = Self::verify(root, expected)?;
        for Requirement { id, range } in required {
            let settlement = StreamId {
                timeframe: "5m".into(),
                ..id.clone()
            };
            for key in [id, &settlement] {
                let entry = manifest
                    .streams
                    .iter()
                    .find(|s| &s.stream.id == key)
                    .ok_or_else(|| invalid(format!("missing stream {key:?}")))?;
                let covered = entry.stream.range;
                if range.start >= range.end
                    || range.start < covered.start
                    || range.end > covered.end
                    || entry
                        .gaps
                        .iter()
                        .any(|g| g.start < range.end && range.start < g.end)
                {
                    return Err(invalid(format!("incomplete coverage for {key:?}")));
                }
            }
        }
        Ok(manifest)
    }
}
