//! Crate-level checks: `roots` and `layers`.
//!
//! * `roots` verifies that every crate root carries the `forbid(unsafe_code)`
//!   attribute and the `clippy::unwrap_used`/`expect_used`/`panic` denies.
//! * `layers` verifies that each crate's internal (workspace) dependencies
//!   stay within its allowed set, so adapters only depend on `domain` and
//!   `exchange-port`, and nothing depends on a higher layer.

use std::fs;
use std::path::{Path, PathBuf};

const REQUIRED_ATTRIBUTES: &[&str] = &[
    "#![forbid(unsafe_code)]",
    "clippy::unwrap_used",
    "clippy::expect_used",
    "clippy::panic",
    "clippy::unreachable",
    "clippy::todo",
    "clippy::unimplemented",
    "clippy::indexing_slicing",
];

/// Names of every internal (workspace) crate, in dependency-key form.
const MEMBERS: &[&str] = &[
    "domain",
    "control-contract",
    "control-socket",
    "audit",
    "exchange-port",
    "market-data",
    "safety",
    "risk-engine",
    "journal",
    "capital",
    "paper-venue",
    "strategies",
    "telemetry",
    "hyperliquid",
    "lighter",
    "mock-exchange",
    "roboperp-bot",
    "roboperp-controller",
    "roboperp-mcp",
];

pub fn run_roots() -> Result<(), String> {
    let mut failed = false;
    for path in collect_roots()? {
        let text =
            fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
        for attribute in REQUIRED_ATTRIBUTES {
            if !text.contains(attribute) {
                eprintln!("{}: missing {attribute}", path.display());
                failed = true;
            }
        }
    }
    if failed {
        Err("one or more crate roots are missing required attributes".to_string())
    } else {
        Ok(())
    }
}

pub fn run_layers() -> Result<(), String> {
    let mut failed = false;
    for manifest in collect_manifests()? {
        let (name, internal) = parse_internal_deps(&manifest)?;
        if let Err(msg) = check_crate(&name, &internal) {
            eprintln!("{name}: {msg}");
            failed = true;
        }
    }
    if failed {
        Err("dependency layering violations".to_string())
    } else {
        Ok(())
    }
}

fn collect_roots() -> Result<Vec<PathBuf>, String> {
    let mut out = Vec::new();
    push_lib_roots(Path::new("crates"), &mut out)?;
    push_lib_roots(Path::new("crates/adapters"), &mut out)?;
    push_main_roots(Path::new("bin"), &mut out)?;
    push_lib_roots(Path::new("bin"), &mut out)?;
    push_main_roots(Path::new("xtask"), &mut out)?;
    Ok(out)
}

fn push_lib_roots(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    if !dir.is_dir() {
        return Ok(());
    }
    let entries = fs::read_dir(dir).map_err(|e| format!("read_dir {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("read_dir entry: {e}"))?;
        let lib = entry.path().join("src").join("lib.rs");
        if lib.is_file() {
            out.push(lib);
        }
    }
    Ok(())
}

fn push_main_roots(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    if !dir.is_dir() {
        return Ok(());
    }
    let entries = fs::read_dir(dir).map_err(|e| format!("read_dir {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("read_dir entry: {e}"))?;
        let main = entry.path().join("src").join("main.rs");
        if main.is_file() {
            out.push(main);
        }
    }
    Ok(())
}

fn collect_manifests() -> Result<Vec<PathBuf>, String> {
    let mut out = Vec::new();
    push_manifests(Path::new("crates"), &mut out)?;
    push_manifests(Path::new("crates/adapters"), &mut out)?;
    push_manifests(Path::new("bin"), &mut out)?;
    // `xtask` is tooling, not an execution-plane crate, and is excluded.
    Ok(out)
}

fn push_manifests(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    if !dir.is_dir() {
        return Ok(());
    }
    let entries = fs::read_dir(dir).map_err(|e| format!("read_dir {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("read_dir entry: {e}"))?;
        let manifest = entry.path().join("Cargo.toml");
        if manifest.is_file() {
            out.push(manifest);
        }
    }
    Ok(())
}

pub(super) fn parse_internal_deps(manifest: &Path) -> Result<(String, Vec<String>), String> {
    let text =
        fs::read_to_string(manifest).map_err(|e| format!("read {}: {e}", manifest.display()))?;
    let value: toml::Value =
        toml::from_str(&text).map_err(|e| format!("parse {}: {e}", manifest.display()))?;
    let name = value
        .get("package")
        .and_then(|package| package.get("name"))
        .and_then(|name| name.as_str())
        .ok_or_else(|| format!("{}: missing package.name", manifest.display()))?
        .to_string();

    let mut internal = Vec::new();
    if let Some(deps) = value.get("dependencies").and_then(|d| d.as_table()) {
        for key in deps.keys() {
            if MEMBERS.contains(&key.as_str()) {
                internal.push(key.clone());
            }
        }
    }
    Ok((name, internal))
}

fn allowed(name: &str) -> Option<&'static [&'static str]> {
    let list: &'static [&'static str] = match name {
        "domain" | "control-contract" | "control-socket" => [].as_slice(),
        "roboperp-mcp" => ["control-contract", "control-socket", "domain"].as_slice(),
        // It launches bots as processes and never links their code.
        "roboperp-controller" => [
            "domain",
            "exchange-port",
            "hyperliquid",
            "journal",
            "lighter",
            "market-data",
            "risk-engine",
            "strategies",
        ]
        .as_slice(),
        "audit" => ["domain"].as_slice(),
        "exchange-port" => ["domain"].as_slice(),
        "market-data" => ["domain"].as_slice(),
        "safety" => ["domain", "exchange-port"].as_slice(),
        "risk-engine" => ["domain", "exchange-port"].as_slice(),
        "journal" => ["domain"].as_slice(),
        "capital" => ["domain"].as_slice(),
        "paper-venue" => ["domain", "exchange-port", "journal", "market-data"].as_slice(),
        "strategies" => ["domain"].as_slice(),
        "telemetry" => ["domain", "journal", "capital", "audit", "market-data"].as_slice(),
        "hyperliquid" | "lighter" => ["domain", "exchange-port"].as_slice(),
        "mock-exchange" => ["domain", "exchange-port"].as_slice(),
        "roboperp-bot" => [
            "control-contract",
            "control-socket",
            "audit",
            "domain",
            "exchange-port",
            "market-data",
            "safety",
            "risk-engine",
            "journal",
            "capital",
            "paper-venue",
            "strategies",
            "telemetry",
            "hyperliquid",
            "lighter",
            "mock-exchange",
        ]
        .as_slice(),
        _ => return None,
    };
    Some(list)
}

fn check_crate(name: &str, internal: &[String]) -> Result<(), String> {
    let allowed = allowed(name).ok_or_else(|| format!("unknown crate `{name}`"))?;
    for dep in internal {
        if !allowed.contains(&dep.as_str()) {
            return Err(format!(
                "depends on `{dep}`, which is outside its allowed dependency set"
            ));
        }
    }
    Ok(())
}
