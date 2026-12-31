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
mod providers;
mod replay;
mod risk_review;

use std::env;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(String::as_str) == Some("audit") {
        if args.iter().any(|arg| arg.starts_with("--mcp-demo-")) {
            eprintln!("MCP demo is supported only in offline paper mode");
            return ExitCode::FAILURE;
        }
        return match roboperp_bot::audit::run(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("audit failed: {error}");
                ExitCode::FAILURE
            }
        };
    }
    if args.get(1).map(String::as_str) == Some("migrate") {
        return match exchange_cli::migrate() {
            Ok(()) => {
                eprintln!("database schema is up to date");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("migration failed: {error}");
                ExitCode::FAILURE
            }
        };
    }
    let mode = flag_value(&args, "--mode").unwrap_or_else(|| "replay".to_string());
    match providers::select(&mode, &args) {
        Ok(providers::Route::Paper(source)) => {
            return match paper_cli::run(&args, source) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("paper runtime failed: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Ok(providers::Route::Hyperliquid) => {
            return match exchange_cli::run(&args) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("exchange runtime failed: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        #[cfg(feature = "lighter-testnet")]
        Ok(providers::Route::LighterTestnet) => {
            return match roboperp_bot::lighter_testnet::cli::run(&args) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("Lighter testnet failed: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Ok(providers::Route::Local) => {}
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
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
