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

//! Reusable execution-plane runtime modules and the `roboperp-bot` binary.

pub mod account_guard;
pub mod audit;
pub mod cadence;
pub mod control;
pub mod controller_http;
pub mod exchange_policy;
#[cfg(feature = "lighter-testnet")]
pub mod lighter_testnet;
pub mod paper_runtime;
pub mod paper_session;
pub mod protection_policy;
pub mod qualification;
pub mod recorder;
pub mod risk_runtime;
pub mod runtime_status;
pub mod strategy_runtime;
