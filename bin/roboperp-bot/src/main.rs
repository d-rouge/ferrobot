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
//! Runs the parity replay or evaluates the shared perpetual risk contract
//! against supplied snapshots.

mod backtest;
mod exchange_cli;
mod paper_cli;
mod replay;
mod risk_review;

use std::env;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(String::as_str) == Some("audit") {
        return match roboperp_bot::audit::run(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("audit failed: {error}");
                ExitCode::FAILURE
            }
        };
    }
    let mode = flag_value(&args, "--mode").unwrap_or_else(|| "replay".to_string());
    let providers = args
        .iter()
        .filter(|arg| arg.as_str() == "--provider")
        .count();
    if args.iter().any(|arg| arg == "--auto") && providers == 0 {
        eprintln!("--auto requires --mode paper --provider lighter");
        return ExitCode::FAILURE;
    }
    if args.iter().any(|arg| arg.starts_with("--provider="))
        || (providers > 0
            && (providers != 1
                || mode != "paper"
                || flag_value(&args, "--provider").as_deref() != Some("lighter")))
    {
        eprintln!("--provider is supported only as --mode paper --provider lighter");
        return ExitCode::FAILURE;
    }
    match mode.as_str() {
        "replay" => match replay::run_replay() {
            Ok(_) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("replay failed: {error}");
                ExitCode::FAILURE
            }
        },
        "lab" => match backtest::lab::run(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("lab failed: {error}");
                ExitCode::FAILURE
            }
        },
        "backtest" => match backtest::run(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("backtest failed: {error}");
                ExitCode::FAILURE
            }
        },
        "paper" => match paper_cli::run(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("paper runtime failed: {error}");
                ExitCode::FAILURE
            }
        },
        "exchange" => match exchange_cli::run(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("exchange runtime failed: {error}");
                ExitCode::FAILURE
            }
        },
        "risk-contract" | "risk-review" => match risk_review::run(&mode) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("risk interface failed: {error}");
                ExitCode::FAILURE
            }
        },
        other => {
            eprintln!("error: unknown mode `{other}`");
            ExitCode::FAILURE
        }
    }
}

fn flag_value(args: &[String], flag: &str) -> Option<String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == flag {
            return iter.next().cloned();
        }
    }
    None
}
