//! Pinned perpetual instrument, fee tier and observed hourly settlements.
use super::{decimal, hourly_file, invalid, utc, Observation, StreamId};
use chrono::NaiveDate;
use domain::{Decimal, Timestamp};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io, path::Path};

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
            let (day_rows, actual) = hourly_file(&path, day, |row: &Settlement| row.time)?;
            if &actual != hash {
                return Err(invalid("funding file SHA-256 mismatch"));
            }
            for row in day_rows {
                if row
                    .oracle
                    .as_ref()
                    .is_some_and(|p| p.value <= Decimal::ZERO)
                {
                    return Err(invalid("invalid oracle price"));
                }
                for value in row.rate.iter().chain(row.oracle.iter()) {
                    utc(value.observed_at)?;
                    if value.observed_at < row.time {
                        return Err(invalid("settled evidence observed before settlement"));
                    }
                }
                rows.insert(row.time, row);
            }
        }
        Ok(rows)
    }
}
