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

//! Append-only capital allocation history.
//!
//! Ported from `sampleBot/src/capital`. Each allocation is an immutable,
//! versioned epoch keyed by bot, network, market and execution mode. Historical
//! replay is anchored to these records: changing the process seed after the
//! first allocation never rewrites old trades (`ARCHITECTURE.md` §6.3).

use core::fmt;

use domain::model::Timestamp;
use domain::trace::Mode;
use domain::Decimal;

/// The reason an allocation epoch exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapitalEpochKind {
    /// The initial seed from `PAPER_CAPITAL_USD`.
    Seed,
    /// An explicit deposit.
    Deposit,
    /// An explicit withdrawal.
    Withdrawal,
}

impl CapitalEpochKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Seed => "initial",
            Self::Deposit => "deposit",
            Self::Withdrawal => "withdrawal",
        }
    }
}

/// An immutable, append-only capital allocation record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapitalAllocationRecord {
    /// `{botName}:{network}:{market}:{mode}:{version}`.
    pub id: String,
    pub bot_name: String,
    pub network: String,
    pub market: String,
    pub mode: Mode,
    pub version: u64,
    pub starting_balance_usd: Decimal,
    pub adjustment_usd: Decimal,
    pub reason: CapitalEpochKind,
    pub effective_from: Timestamp,
    pub created_at: Timestamp,
    pub created_by: String,
    pub note: Option<String>,
}

/// A balance anchor consumed by journal replay, sorted by effective time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllocationEpoch {
    pub effective_from: Timestamp,
    pub starting_balance_usd: Decimal,
}

/// A capital-allocation validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapitalError(pub String);

impl fmt::Display for CapitalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CapitalError {}

/// A positive, finite allocation upper-bounded by the same safe ceiling the
/// reference uses (`<= Number.MAX_SAFE_INTEGER / 100`).
fn valid_balance(value: Decimal) -> bool {
    value > Decimal::ZERO && value <= Decimal::from(9_007_199_254_740_991_u64) / Decimal::from(100)
}

/// Derive the next immutable epoch version for an append-only chain.
pub fn next_version(latest: Option<u64>) -> u64 {
    latest.map(|version| version + 1).unwrap_or(1)
}

/// Validate that an append-only chain is well formed: versions strictly
/// increment from 1 and starting balances are positive and finite.
pub fn validate_chain(records: &[CapitalAllocationRecord]) -> Result<(), CapitalError> {
    for (index, record) in records.iter().enumerate() {
        let version = index as u64 + 1;
        if record.version != version {
            return Err(CapitalError(format!(
                "Capital allocation versions must increment from 1 (got {})",
                record.version
            )));
        }
        if !valid_balance(record.starting_balance_usd) {
            return Err(CapitalError(
                "Capital allocation starting balance must be positive".to_string(),
            ));
        }
    }
    Ok(())
}

/// Replay epochs sorted by effective time, then by version — not creation order.
pub fn epochs(records: &[CapitalAllocationRecord]) -> Vec<AllocationEpoch> {
    let mut sorted: Vec<&CapitalAllocationRecord> = records.iter().collect();
    sorted.sort_by(|left, right| {
        left.effective_from
            .0
            .cmp(&right.effective_from.0)
            .then_with(|| left.version.cmp(&right.version))
    });
    sorted
        .into_iter()
        .map(|record| AllocationEpoch {
            effective_from: record.effective_from,
            starting_balance_usd: record.starting_balance_usd,
        })
        .collect()
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;

    fn record(version: u64, starting: Decimal, effective_from: u64) -> CapitalAllocationRecord {
        CapitalAllocationRecord {
            id: format!("bot:testnet:BTC-PERP:paper:{version}"),
            bot_name: "bot".to_string(),
            network: "testnet".to_string(),
            market: "BTC-PERP".to_string(),
            mode: Mode::Paper,
            version,
            starting_balance_usd: starting,
            adjustment_usd: starting,
            reason: CapitalEpochKind::Seed,
            effective_from: Timestamp(effective_from),
            created_at: Timestamp(0),
            created_by: "bot_startup".to_string(),
            note: None,
        }
    }

    #[test]
    fn epochs_sort_by_effective_time_not_creation_order() {
        let records = vec![
            record(2, Decimal::from(2000), 1000),
            record(1, Decimal::from(1000), 0),
        ];
        let epochs = epochs(&records);
        assert_eq!(epochs[0].effective_from, Timestamp(0));
        assert_eq!(epochs[1].effective_from, Timestamp(1000));
        assert_eq!(epochs[0].starting_balance_usd, Decimal::from(1000));
    }

    #[test]
    fn validates_append_only_versions() {
        let records = vec![record(1, Decimal::from(1000), 0)];
        assert!(validate_chain(&records).is_ok());

        let bad = vec![record(3, Decimal::from(1000), 0)];
        assert!(validate_chain(&bad).is_err());
    }

    #[test]
    fn rejects_non_positive_balance() {
        let bad = vec![record(1, Decimal::from(0), 0)];
        assert!(validate_chain(&bad).is_err());
    }

    #[test]
    fn next_version_increments() {
        assert_eq!(next_version(None), 1);
        assert_eq!(next_version(Some(1)), 2);
    }
}
