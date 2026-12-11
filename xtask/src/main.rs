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

//! `xtask`: repository tooling. Run via `cargo xtask <command>`.

mod checks;
mod compare;

use std::collections::BTreeMap;
use std::env;
use std::process::{Command, ExitCode};

use compare::GapCounts;
use domain::trace::{Category, TraceEvent};

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let command = match args.get(1) {
        Some(command) => command.as_str(),
        None => {
            print_help();
            return ExitCode::SUCCESS;
        }
    };
    match command {
        "gap" => run_gap(&args),
        "roots" => finish(checks::run_roots()),
        "layers" => finish(checks::run_layers()),
        "corpus" => run_corpus(),
        "ci" => run_ci(),
        "help" => {
            print_help();
            ExitCode::SUCCESS
        }
        other => {
            eprintln!("error: unknown command `{other}`");
            print_help();
            ExitCode::FAILURE
        }
    }
}

fn finish(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn print_help() {
    println!("usage: cargo xtask <command>");
    println!("commands:");
    println!("  gap     Run the parity comparator (writes gap-report.json)");
    println!("  roots   Verify crate-root forbid/deny attributes");
    println!("  layers  Verify dependency layering");
    println!("  corpus  Hostile-input sweep corpus (not implemented)");
    println!("  ci      Run fmt, clippy, test, roots, layers");
    println!("  help    Show this help");
}

fn run_gap(args: &[String]) -> ExitCode {
    let fixture = flag_value(args, "--fixture").unwrap_or_else(|| "v1".to_string());
    match run_gap_inner(&fixture) {
        Ok(0) => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(msg) => {
            eprintln!("gap failed: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run_gap_inner(fixture: &str) -> Result<u64, String> {
    let oracle = load_trace(&format!("traces/{fixture}/samplebot.ndjson"))?;
    let engine = load_trace(&format!("traces/{fixture}/roboperp.ndjson"))?;

    let counts = compare::compare(&oracle, &engine);
    let (total_oracle, total_wrong) = totals(&counts);
    let report = build_report(fixture, &counts, total_oracle, total_wrong);
    let report_json =
        serde_json::to_string_pretty(&report).map_err(|e| format!("serialize report: {e}"))?;

    std::fs::write("gap-report.json", &report_json)
        .map_err(|e| format!("write gap-report.json: {e}"))?;
    println!("{report_json}");

    if total_wrong == 0 {
        println!("gap: 0 (all {total_oracle} oracle events matched)");
    } else {
        println!("gap: {total_wrong} wrong of {total_oracle} oracle events");
    }
    Ok(total_wrong)
}

fn run_corpus() -> ExitCode {
    eprintln!("corpus: not implemented (no hostile-input sweep corpus exists)");
    ExitCode::FAILURE
}

fn run_ci() -> ExitCode {
    let mut failed = false;

    let steps: Vec<(&str, Vec<&str>)> = vec![
        ("cargo fmt --all --check", vec!["fmt", "--all", "--check"]),
        (
            "cargo clippy --workspace --all-targets",
            vec!["clippy", "--workspace", "--all-targets"],
        ),
        ("cargo test --workspace", vec!["test", "--workspace"]),
    ];
    for (label, argv) in steps {
        println!("==> {label}");
        match Command::new("cargo").args(argv).status() {
            Ok(status) if status.success() => {}
            Ok(_) => {
                eprintln!("{label}: failed");
                failed = true;
            }
            Err(e) => {
                eprintln!("{label}: could not run: {e}");
                failed = true;
            }
        }
    }

    if let Err(msg) = checks::run_roots() {
        eprintln!("roots: {msg}");
        failed = true;
    }
    if let Err(msg) = checks::run_layers() {
        eprintln!("layers: {msg}");
        failed = true;
    }
    match run_gap_inner("v1") {
        Ok(0) => {}
        Ok(_) => {
            eprintln!("gap: non-zero gap");
            failed = true;
        }
        Err(msg) => {
            eprintln!("gap: {msg}");
            failed = true;
        }
    }

    if failed {
        eprintln!("ci: FAILED");
        ExitCode::FAILURE
    } else {
        println!("ci: OK");
        ExitCode::SUCCESS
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

fn load_trace(path: &str) -> Result<Vec<TraceEvent>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
    let mut events = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let event: TraceEvent =
            serde_json::from_str(line).map_err(|e| format!("{path}:{i}: parse: {e}"))?;
        event
            .validate()
            .map_err(|e| format!("{path}:{i}: validate: {e}"))?;
        events.push(event);
    }
    Ok(events)
}

fn totals(counts: &BTreeMap<Category, GapCounts>) -> (u64, u64) {
    let mut oracle = 0u64;
    let mut wrong = 0u64;
    for counts in counts.values() {
        oracle += counts.total_oracle();
        wrong += counts.wrong();
    }
    (oracle, wrong)
}

fn build_report(
    fixture: &str,
    counts: &BTreeMap<Category, GapCounts>,
    total_oracle: u64,
    total_wrong: u64,
) -> serde_json::Value {
    let mut categories = serde_json::Map::new();
    for (category, counts) in counts {
        categories.insert(
            category.as_str().to_string(),
            serde_json::json!({
                "matched": counts.matched,
                "mismatched": counts.mismatched,
                "missing": counts.missing,
                "extra": counts.extra,
            }),
        );
    }
    let gap = if total_oracle == 0 {
        0.0
    } else {
        total_wrong as f64 / total_oracle as f64
    };
    serde_json::json!({
        "schema": "gap-report/v1",
        "fixture": fixture,
        "total_oracle_events": total_oracle,
        "total_wrong": total_wrong,
        "gap": gap,
        "categories": categories,
    })
}
