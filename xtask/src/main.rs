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

mod adapters;
mod checks;
mod compare;
mod corpus;
#[cfg(target_os = "linux")]
mod mcp;

use std::collections::BTreeMap;
use std::env;
use std::process::{Command, ExitCode};

use compare::GapCounts;
use domain::trace::{Category, Engine, TraceEvent};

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
        "regen" => run_regen(),
        "roots" => finish(checks::run_roots()),
        "layers" => finish(checks::run_layers()),
        "adapters" => finish(adapters::run()),
        #[cfg(target_os = "linux")]
        "mcp" => finish(mcp::run()),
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
    println!("  regen   Regenerate the engine + oracle traces from source");
    println!("  roots   Verify crate-root forbid/deny attributes");
    println!("  adapters  Verify each adapter capability against named offline tests");
    println!("  layers  Verify dependency layering");
    println!("  corpus  Run the hostile-input sweep corpus");
    #[cfg(target_os = "linux")]
    println!(
        "  mcp     Check the MCP inventory and synthetic catalog (fails until production complete)"
    );
    println!("  ci      Run workspace checks, adapter contracts, corpus and parity");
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
    validate_fixture_manifest(std::path::Path::new("fixtures"), fixture)?;
    let oracle = load_trace_with_engine(
        &format!("traces/{fixture}/samplebot.ndjson"),
        Engine::Samplebot,
    )?;
    let engine = load_trace_with_engine(
        &format!("traces/{fixture}/roboperp.ndjson"),
        Engine::Roboperp,
    )?;
    // Regenerate the Rust trace from the build under test. A committed trace
    // that differs from the current build is stale and fails the gate.
    let regenerated = regenerate_engine_trace()?;
    if engine != regenerated {
        return Err(format!(
            "stale roboperp trace for fixture {fixture}: regenerate traces/v1/roboperp.ndjson from the build under test"
        ));
    }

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
    match run_corpus_inner() {
        Ok(count) => {
            println!("corpus: OK ({count} hostile-input cases, no panics)");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("corpus: FAILED: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run_corpus_inner() -> Result<usize, String> {
    corpus::run()
}

/// Regenerate the engine (`roboperp.ndjson`) and oracle (`samplebot.ndjson`)
/// traces from source. The oracle runs in the sibling `algo-trading` repo.
fn run_regen() -> ExitCode {
    let mut failed = false;

    let engine = Command::new("cargo")
        .args(["run", "-q", "-p", "roboperp-bot", "--", "--mode", "replay"])
        .output();
    match engine {
        Ok(output) if output.status.success() => {
            if let Err(e) = std::fs::write("traces/v1/roboperp.ndjson", &output.stdout) {
                eprintln!("regen: write roboperp.ndjson: {e}");
                failed = true;
            }
        }
        Ok(output) => {
            eprintln!(
                "regen: engine replay failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            failed = true;
        }
        Err(e) => {
            eprintln!("regen: could not run engine replay: {e}");
            failed = true;
        }
    }

    let oracle = Command::new("node")
        .arg("emit-replay-trace.mjs")
        .current_dir("../algo-trading/sampleBot")
        .output();
    match oracle {
        Ok(output) if output.status.success() => {
            if let Err(e) = std::fs::write("traces/v1/samplebot.ndjson", &output.stdout) {
                eprintln!("regen: write samplebot.ndjson: {e}");
                failed = true;
            }
        }
        Ok(output) => {
            eprintln!(
                "regen: oracle failed (is ../algo-trading/sampleBot built?): {}",
                String::from_utf8_lossy(&output.stderr)
            );
            failed = true;
        }
        Err(e) => {
            eprintln!("regen: could not run node oracle (is node installed?): {e}");
            failed = true;
        }
    }

    if failed {
        eprintln!("regen: FAILED");
        ExitCode::FAILURE
    } else {
        println!("regen: OK (traces/v1/roboperp.ndjson, traces/v1/samplebot.ndjson)");
        ExitCode::SUCCESS
    }
}

fn run_ci() -> ExitCode {
    let mut failed = false;

    let excluded = unsupported_packages(std::env::consts::OS);
    let mut steps = vec![
        vec!["fmt", "--all", "--check"],
        vec!["clippy", "--workspace", "--all-targets"],
        vec!["test", "--workspace"],
    ];
    for step in steps.iter_mut().skip(1) {
        for package in excluded {
            step.extend(["--exclude", package]);
        }
    }
    for argv in steps {
        let label = format!("cargo {}", argv.join(" "));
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
    match run_corpus_inner() {
        Ok(count) => println!("corpus: OK ({count} hostile-input cases, no panics)"),
        Err(message) => {
            eprintln!("corpus: FAILED: {message}");
            failed = true;
        }
    }
    if let Err(msg) = adapters::run() {
        eprintln!("adapters: {msg}");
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
    } else if excluded.is_empty() {
        println!("ci: OK");
        ExitCode::SUCCESS
    } else {
        println!(
            "ci: PARTIAL, every check that ran passed. NOT CHECKED on {}: {} (Linux only, run on Linux before merging)",
            std::env::consts::OS,
            excluded.join(", ")
        );
        ExitCode::SUCCESS
    }
}

/// Workspace packages that cannot be compiled on `os`. They are excluded from
/// a local run and reported as unchecked, never as passed.
fn unsupported_packages(os: &str) -> &'static [&'static str] {
    if os == "linux" {
        &[]
    } else {
        &["roboperp-mcp"]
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

fn load_trace_with_engine(path: &str, expected: Engine) -> Result<Vec<TraceEvent>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
    parse_trace(&text, path, expected)
}

fn parse_trace(text: &str, label: &str, expected: Engine) -> Result<Vec<TraceEvent>, String> {
    let mut events = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let event: TraceEvent =
            serde_json::from_str(line).map_err(|e| format!("{label}:{}: parse: {e}", i + 1))?;
        events.push(event);
    }
    compare::validate_trace(&events, expected, label)?;
    Ok(events)
}

fn regenerate_engine_trace() -> Result<Vec<TraceEvent>, String> {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map(|root| root.join("Cargo.toml"))
        .ok_or_else(|| "could not resolve repository root".to_string())?;
    let output = Command::new("cargo")
        .args([
            "run",
            "--quiet",
            "--manifest-path",
            manifest.to_str().unwrap_or("Cargo.toml"),
            "-p",
            "roboperp-bot",
            "--",
            "--mode",
            "replay",
        ])
        .output()
        .map_err(|e| format!("could not regenerate roboperp trace: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "roboperp replay failed while regenerating trace: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let text = String::from_utf8(output.stdout)
        .map_err(|e| format!("regenerated trace is not utf-8: {e}"))?;
    parse_trace(&text, "regenerated roboperp", Engine::Roboperp)
}

fn validate_fixture_manifest(root: &std::path::Path, fixture: &str) -> Result<(), String> {
    let dir = root.join(fixture);
    let manifest_path = ["manifest.sha256", "sha256", "MANIFEST.sha256"]
        .iter()
        .map(|name| dir.join(name))
        .find(|path| path.is_file())
        .ok_or_else(|| format!("fixtures/{fixture}: missing sha256 manifest"))?;
    validate_manifest_file(&dir, &manifest_path)
}

fn validate_manifest_file(
    dir: &std::path::Path,
    manifest_path: &std::path::Path,
) -> Result<(), String> {
    use sha2::{Digest, Sha256};
    let text = std::fs::read_to_string(manifest_path)
        .map_err(|e| format!("read {}: {e}", manifest_path.display()))?;
    let canonical_dir =
        std::fs::canonicalize(dir).map_err(|e| format!("canonicalize {}: {e}", dir.display()))?;
    let mut entries = 0usize;
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let expected = parts
            .next()
            .ok_or_else(|| format!("{}:{}: missing hash", manifest_path.display(), index + 1))?;
        let relative = parts
            .next()
            .ok_or_else(|| format!("{}:{}: missing path", manifest_path.display(), index + 1))?
            .trim_start_matches('*');
        if parts.next().is_some()
            || expected.len() != 64
            || !expected.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(format!(
                "{}:{}: malformed manifest entry",
                manifest_path.display(),
                index + 1
            ));
        }
        let target = dir.join(relative);
        let canonical_target = std::fs::canonicalize(&target).map_err(|e| {
            format!(
                "{}: missing fixture file {relative}: {e}",
                manifest_path.display()
            )
        })?;
        if !canonical_target.starts_with(&canonical_dir) {
            return Err(format!(
                "{}: fixture path escapes the fixture directory: {relative}",
                manifest_path.display()
            ));
        }
        let bytes = std::fs::read(&canonical_target)
            .map_err(|e| format!("read {}: {e}", target.display()))?;
        let digest = Sha256::digest(&bytes);
        let mut actual = String::new();
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(actual, "{byte:02x}");
        }
        if !actual.eq_ignore_ascii_case(expected) {
            return Err(format!(
                "{}: manifest mismatch for {relative} (expected {expected}, got {actual})",
                manifest_path.display()
            ));
        }
        entries += 1;
    }
    if entries == 0 {
        return Err(format!("{}: manifest is empty", manifest_path.display()));
    }
    Ok(())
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn only_linux_checks_the_whole_workspace() {
        assert!(unsupported_packages("linux").is_empty());
        assert_eq!(unsupported_packages("macos"), ["roboperp-mcp"]);
    }

    #[test]
    fn fixture_manifest_detects_valid_missing_and_corrupted_files() {
        use sha2::{Digest, Sha256};
        let dir =
            std::env::temp_dir().join(format!("roboperp-fixture-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        assert!(validate_fixture_manifest(&dir, "v1").is_err());
        let fixture_dir = dir.join("v1");
        std::fs::create_dir(&fixture_dir).unwrap();
        assert!(validate_fixture_manifest(&dir, "v1").is_err());
        let fixture_file = fixture_dir.join("fixture.json");
        std::fs::write(&fixture_file, b"{\"a\":1}").unwrap();
        let digest = Sha256::digest(b"{\"a\":1}");
        let mut hash = String::new();
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(hash, "{byte:02x}");
        }
        let manifest = fixture_dir.join("manifest.sha256");
        std::fs::write(&manifest, format!("{hash}  fixture.json\n")).unwrap();
        assert!(validate_fixture_manifest(&dir, "v1").is_ok());
        std::fs::write(&manifest, format!("{}  fixture.json\n", "0".repeat(64))).unwrap();
        assert!(validate_fixture_manifest(&dir, "v1").is_err());
        std::fs::write(&manifest, "deadbeef fixture.json\n").unwrap();
        assert!(validate_fixture_manifest(&dir, "v1").is_err());
        std::fs::write(&manifest, "").unwrap();
        assert!(validate_fixture_manifest(&dir, "v1").is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
