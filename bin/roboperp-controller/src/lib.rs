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

//! Bot controller: keeps one `roboperp-bot` process running for each bot the
//! panel started, and is the only component that starts or stops them.

pub mod api;
pub mod backtests;
pub mod launch;
mod process;
pub mod results;
pub mod settings;
pub mod store;
pub mod supervisor;
