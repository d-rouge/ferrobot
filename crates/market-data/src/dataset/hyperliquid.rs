//! Pinned perpetual instrument, fee tier and observed hourly settlements.
use super::{decimal, invalid, open_file, utc, Observation, StreamId};
use chrono::{DateTime, DurationRound, NaiveDate, TimeDelta};
use domain::{Decimal, Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{self, Read},
    path::Path,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HyperliquidManifest {
    pub schema: String,
    pub stream: StreamId,
    pub time_unit: String,
    pub observation: Observation,
    pub available_at: String,
    pub fee_tier: String,
    #[serde(deserialize_with = "decimal")]
    pub taker_fee_bps: Decimal,
    pub size_decimals: u8,
    #[serde(deserialize_with = "decimal")]
    pub min_order_value_usd: Decimal,
    #[serde(deserialize_with = "decimal")]
    pub max_order_size: Decimal,
    pub max_leverage: u32,
    /// SHA-256 by UTC settlement day.
    pub files: BTreeMap<NaiveDate, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationValue {
    #[serde(deserialize_with = "decimal")]
    pub value: Decimal,
    pub observed_at: Timestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settlement {
    pub time: Timestamp,
    pub rate: Option<ObservationValue>,
    pub oracle: Option<ObservationValue>,
}

impl HyperliquidManifest {
    pub fn filename(&self, day: NaiveDate) -> io::Result<String> {
        self.stream.duration()?;
        let id = &self.stream;
        Ok(format!(
            "{}.{}.{}.{}.funding.{day}.ndjson",
            id.network, id.product, id.market, id.source
        ))
    }

    pub fn settlements(&self, root: &Path) -> io::Result<BTreeMap<Timestamp, Settlement>> {
        if self.schema != "hyperliquid-funding/v1"
            || self.time_unit != "ms"
            || self.available_at != "max_observed_at"
            || self.stream.product != "perp"
            || self.stream.timeframe != "1h"
            || self.fee_tier.trim().is_empty()
            || self.size_decimals > 6
            || self.max_leverage == 0
            || self.taker_fee_bps < Decimal::ZERO
            || self.taker_fee_bps >= Decimal::from(10000)
            || self.min_order_value_usd <= Decimal::ZERO
            || self.max_order_size <= Decimal::ZERO
            || self
                .max_order_size
                .trunc_with_scale(self.size_decimals.into())
                != self.max_order_size
        {
            return Err(invalid(
                "invalid Hyperliquid instrument or funding declarations",
            ));
        }
        self.stream.duration()?;
        let mut rows = BTreeMap::new();
        for (&day, hash) in &self.files {
            let path = root.join(self.filename(day)?);
            // At most 24 hourly observations per UTC day.
            let mut bytes = Vec::new();
            const MAX: u64 = 64 * 1024;
            open_file(&path)?.take(MAX + 1).read_to_end(&mut bytes)?;
            if bytes.is_empty()
                || bytes.len() as u64 > MAX
                || format!("{:x}", Sha256::digest(&bytes)) != *hash
            {
                return Err(invalid("invalid funding file or SHA-256 mismatch"));
            }
            let mut previous = None;
            for line in std::str::from_utf8(&bytes)
                .map_err(|_| invalid("invalid funding file encoding"))?
                .lines()
            {
                let row: Settlement = serde_json::from_str(line)
                    .map_err(|_| invalid("malformed funding settlement"))?;
                if utc(row.time)? != day
                    || row.time.0 == 0
                    || previous.is_some_and(|t| row.time <= t)
                {
                    return Err(invalid("duplicate, misplaced or unordered settlement"));
                }
                let time = DateTime::from_timestamp_millis(row.time.0 as i64)
                    .ok_or_else(|| invalid("invalid settlement time"))?;
                if time.duration_trunc(TimeDelta::hours(1)).ok() != Some(time)
                    || row
                        .oracle
                        .as_ref()
                        .is_some_and(|p| p.value <= Decimal::ZERO)
                {
                    return Err(invalid("invalid hourly settlement or oracle price"));
                }
                for value in row.rate.iter().chain(row.oracle.iter()) {
                    utc(value.observed_at)?;
                    if value.observed_at < row.time {
                        return Err(invalid("settled evidence observed before settlement"));
                    }
                }
                previous = Some(row.time);
                rows.insert(row.time, row);
            }
        }
        Ok(rows)
    }
}
