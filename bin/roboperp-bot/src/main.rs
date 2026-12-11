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

//! `roboperp-bot`: the execution-plane entrypoint.
//!
//! Reads configuration, instantiates the broker adapter selected at runtime,
//! and drives the engine. In `--mode replay` it emits a `trace/v1` stream for
//! the parity harness. Scaffolded but not yet implemented.

use std::process::ExitCode;

fn main() -> ExitCode {
    println!("roboperp-bot: scaffolded, not yet implemented");
    ExitCode::SUCCESS
}
