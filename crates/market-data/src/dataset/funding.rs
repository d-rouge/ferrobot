//! Settled hourly funding rates published by the venue, without an oracle
//! price. The simulator applies them to the last observed 5m close.
use super::{decimal, hourly_file, invalid, Observation, Range, StreamId};
use chrono::{NaiveDate, TimeDelta};
use domain::{Decimal, Timestamp};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::Path,
};

const SCHEMA: &str = "funding-rate/v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingManifest {
    pub schema: String,
    /// The market the rates belong to, with timeframe `1h`.
    pub stream: StreamId,
    pub time_unit: String,
    pub observation: Observation,
    /// SHA-256 by UTC settlement day.
    pub files: BTreeMap<NaiveDate, String>,
}

/// A signed fraction of the notional. Longs pay a positive rate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingRate {
    pub time: Timestamp,
    #[serde(deserialize_with = "decimal")]
    pub rate: Decimal,
}

impl FundingManifest {
    pub fn filename(stream: &StreamId, day: NaiveDate) -> io::Result<String> {
        stream.duration()?;
        Ok(format!(
            "{}.{}.{}.{}.rates.{day}.ndjson",
            stream.network, stream.product, stream.market, stream.source
        ))
    }

    /// Describe the files of these days, which must already be in `root`.
    pub fn build(
        root: &Path,
        stream: StreamId,
        observation: Observation,
        days: impl IntoIterator<Item = NaiveDate>,
    ) -> io::Result<Self> {
        let mut files = BTreeMap::new();
        for day in days {
            let (_, hash) = read(root, &stream, day)?;
            files.insert(day, hash);
        }
        Ok(Self {
            schema: SCHEMA.into(),
            stream,
            time_unit: "ms".into(),
            observation,
            files,
        })
    }

    pub fn write_day(out: &mut impl Write, rows: &[FundingRate]) -> io::Result<()> {
        for row in rows {
            serde_json::to_writer(&mut *out, row)?;
            out.write_all(b"\n")?;
        }
        Ok(())
    }

    pub fn rates(&self, root: &Path) -> io::Result<BTreeMap<Timestamp, Decimal>> {
        if self.schema != SCHEMA
            || self.time_unit != "ms"
            || self.stream.product != "perp"
            || self.stream.timeframe != "1h"
        {
            return Err(invalid("invalid funding rate declarations"));
        }
        let mut rates = BTreeMap::new();
        for (&day, expected) in &self.files {
            let (rows, hash) = read(root, &self.stream, day)?;
            if &hash != expected {
                return Err(invalid("funding file SHA-256 mismatch"));
            }
            rates.extend(rows.into_iter().map(|row| (row.time, row.rate)));
        }
        Ok(rates)
    }

    /// Every settlement after `range.start`, up to and including `range.end`.
    pub fn complete(&self, root: &Path, range: Range) -> io::Result<BTreeMap<Timestamp, Decimal>> {
        let mut rates = self.rates(root)?;
        rates.retain(|time, _| *time > range.start && *time <= range.end);
        let hour = TimeDelta::hours(1).num_milliseconds() as u64;
        let mut next = range.start.0 - range.start.0 % hour + hour;
        while next <= range.end.0 {
            if !rates.contains_key(&Timestamp(next)) {
                return Err(invalid(format!("missing funding rate at {next}")));
            }
            next += hour;
        }
        Ok(rates)
    }
}

fn read(root: &Path, stream: &StreamId, day: NaiveDate) -> io::Result<(Vec<FundingRate>, String)> {
    let path = root.join(FundingManifest::filename(stream, day)?);
    hourly_file(&path, day, |row: &FundingRate| row.time)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const HOUR: u64 = 3_600_000;

    #[test]
    fn a_missing_hour_or_a_changed_file_is_refused() {
        let root = std::env::temp_dir().join(format!("funding-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let stream = StreamId {
            network: "mainnet".into(),
            product: "perp".into(),
            market: "BTC-PERP".into(),
            source: "lighter".into(),
            timeframe: "1h".into(),
        };
        let day = NaiveDate::from_ymd_opt(1970, 1, 2).unwrap();
        let path = root.join(FundingManifest::filename(&stream, day).unwrap());
        let save = |hours: &[u64]| {
            let rows: Vec<_> = hours
                .iter()
                .map(|hour| FundingRate {
                    time: Timestamp(hour * HOUR),
                    rate: Decimal::new(-12, 6),
                })
                .collect();
            let mut bytes = Vec::new();
            FundingManifest::write_day(&mut bytes, &rows).unwrap();
            std::fs::write(&path, bytes).unwrap();
            FundingManifest::build(&root, stream.clone(), Observation::Simulated, [day])
        };
        let range = |start: u64, end: u64| Range {
            start: Timestamp(start * HOUR),
            end: Timestamp(end * HOUR),
        };
        let complete = save(&[24, 25, 26, 27]).unwrap();
        assert_eq!(complete.complete(&root, range(24, 27)).unwrap().len(), 3);
        for missing in [range(22, 27), range(24, 28)] {
            assert!(complete.complete(&root, missing).is_err());
        }
        assert!(save(&[24, 25, 25]).is_err());
        let gap = save(&[24, 25, 27]).unwrap();
        assert!(gap.complete(&root, range(24, 27)).is_err());
        assert!(complete.rates(&root).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
