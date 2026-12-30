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
//! Implement [`Provider`] and [`MarketDataStream`] for each session.
//! Return a simulator via [`PaperExecution`] in paper mode or a native
//! [`ExecutionClient`] in execution mode. Map venue failures to [`ExchangeError`].
//!
//! Start with [`run_session_tests`] for every mode. [`run_provider_tests`]
//! adds the dual-product fixture. [`run_execution_contract`] accepts separate
//! execution and stream implementations and **submits and cancels orders**.
//! [`run_write_fault_tests`] is mandatory for adapters that submit orders and
//! runs against a simulated venue only.
//! See `ARCHITECTURE.md` §14 for responsibilities, methods and qualification.

pub mod contract_tests;
mod error;
pub mod fault_tests;
mod provider;
pub mod reconciliation;
mod traits;
mod write;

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

pub use contract_tests::{
    run_all_execution_tests, run_execution_contract, run_provider_tests, run_session_tests,
    ContractTestError,
};
pub use error::ExchangeError;
pub use fault_tests::{run_write_fault_tests, FaultVenue, WriteFault};
pub use provider::*;
pub use traits::{ExecutionClient, MarketDataStream};
pub use write::WriteError;
