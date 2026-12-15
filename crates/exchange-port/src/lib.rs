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

//! Broker boundary traits, shared error taxonomy, and the contract test suite.
//!
//! This crate is the L1 layer: it defines the interface every broker adapter
//! implements ([`ExecutionClient`], [`MarketDataStream`]), the shared
//! [`ExchangeError`] taxonomy (retryable vs fatal), and the reusable contract
//! test suite ([`contract_tests`]) that validates an adapter in-memory or on
//! testnet (`ARCHITECTURE.md` §3, §11.1).

pub mod contract_tests;
mod error;
mod provider;
mod traits;

/// Default tolerance (milliseconds) for venue-sourced timestamps that lead
/// the local clock. A single configured value is shared by the adapter and
/// risk engine so a small clock offset does not discard valid evidence.
pub const DEFAULT_MAX_CLOCK_SKEW_MS: i64 = 1_000;

/// Largest accepted clock-skew tolerance (milliseconds). A larger value would
/// effectively disable the future-timestamp check on venue evidence.
pub const MAX_CLOCK_SKEW_LIMIT_MS: i64 = 10_000;

/// Whether `max_clock_skew_ms` is a usable tolerance: `0..=MAX_CLOCK_SKEW_LIMIT_MS`.
pub fn valid_clock_skew_ms(max_clock_skew_ms: i64) -> bool {
    (0..=MAX_CLOCK_SKEW_LIMIT_MS).contains(&max_clock_skew_ms)
}

pub use contract_tests::{run_all_execution_tests, run_provider_tests, ContractTestError};
pub use error::ExchangeError;
pub use provider::*;
pub use traits::{ExecutionClient, MarketDataStream};
