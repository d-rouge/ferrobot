//! Offline capability evidence. Matrix entries name tests, never shell commands.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    process::Command,
};

const CAPABILITIES: &[&str] = &[
    "session",
    "paper",
    "spot",
    "perpetual",
    "stream",
    "fills",
    "submission",
    "protection",
    "cancel",
    "execution",
    "recovery",
    "faults",
];
type Suites = BTreeMap<(String, Option<String>), BTreeSet<String>>;

fn matrix(name: &str, input: &str) -> Result<Suites, String> {
    let table = input.parse::<toml::Table>().map_err(|e| e.to_string())?;
    let mut suites = Suites::new();
    if let Some(key) = table.keys().find(|k| {
        !CAPABILITIES.contains(&k.as_str()) && !matches!(k.as_str(), "feature" | "bot_feature")
    }) {
        return Err(format!("unknown capability {key}"));
    }
    let enabled = |key: &str| table.get(key).is_some_and(|v| v.is_str());
    for &key in CAPABILITIES {
        let value = table.get(key).ok_or_else(|| format!("missing {key}"))?;
        if value.as_bool() == Some(false) {
            continue;
        }
        let (target, test) = value
            .as_str()
            .and_then(|v| v.split_once(':'))
            .ok_or_else(|| format!("{key} requires false or target:test"))?;
        if !matches!(target, "it" | "lib" | "bot" | "bot-lib")
            || test.is_empty()
            || !test
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b':'))
        {
            return Err(format!("invalid test for {key}"));
        }
        let feature = table
            .get(if target.starts_with("bot") {
                "bot_feature"
            } else {
                "feature"
            })
            .map(|v| {
                v.as_str()
                    .filter(|s| {
                        !s.is_empty()
                            && s.bytes()
                                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                    })
                    .map(str::to_owned)
                    .ok_or("invalid feature")
            })
            .transpose()?;
        suites
            .entry((target.to_owned(), feature))
            .or_default()
            .insert(test.to_owned());
    }
    if !enabled("stream")
        || (!enabled("perpetual") && !enabled("spot"))
        || (name != "mock-exchange" && !enabled("session"))
    {
        return Err("missing stream, product or provider session evidence".into());
    }
    if enabled("execution") && (!enabled("submission") || !enabled("fills") || !enabled("cancel")) {
        return Err("execution requires submission, fill and cancellation checks".into());
    }
    if enabled("submission")
        && name != "mock-exchange"
        && (!enabled("recovery") || !enabled("faults"))
    {
        return Err("submission requires recovery and write-fault evidence".into());
    }
    Ok(suites)
}

fn verify(tests: &BTreeSet<String>, stdout: &str) -> Result<(), String> {
    let passed: BTreeSet<_> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("test ")?.strip_suffix(" ... ok"))
        .collect();
    for test in tests {
        if !passed.contains(test.as_str()) {
            return Err(format!("test missing, ignored or unsuccessful: {test}"));
        }
    }
    Ok(())
}

fn run_suite(
    name: &str,
    target: &str,
    feature: Option<&str>,
    tests: &BTreeSet<String>,
) -> Result<(), String> {
    let mut cargo = Command::new("cargo");
    cargo.args(["test", "--locked", "-p"]);
    match target {
        "lib" => {
            cargo.args([name, "--lib"]);
        }
        "it" => {
            cargo.args([name, "--test", "it"]);
        }
        "bot" => {
            cargo.args(["roboperp-bot", "--bin", "roboperp-bot"]);
        }
        "bot-lib" => {
            cargo.args(["roboperp-bot", "--lib"]);
        }
        _ => return Err("unknown adapter test target".into()),
    }
    if let Some(feature) = feature {
        cargo.args(["--features", feature]);
    }
    println!("adapter {name} ({target}): {tests:?}");
    let out = cargo
        .args(["--", "--exact", "--format", "pretty", "--color", "never"])
        .args(tests)
        .stderr(std::process::Stdio::inherit())
        .output()
        .map_err(|e| e.to_string())?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        return Err(format!("{name}/{target} failed\n{stdout}"));
    }
    verify(tests, &stdout)
}

pub fn run() -> Result<(), String> {
    let mut adapters = BTreeMap::new();
    for entry in fs::read_dir("crates/adapters").map_err(|e| e.to_string())? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let manifest = path.join("Cargo.toml");
        if !manifest.is_file() {
            continue;
        }
        let (name, _) = crate::checks::parse_internal_deps(&manifest)?;
        let file = path.join("contracts.toml");
        let text = fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        let suites = matrix(&name, &text).map_err(|e| format!("{name}: {e}"))?;
        if adapters.insert(name, suites).is_some() {
            return Err("duplicate adapter package".into());
        }
    }
    if adapters.is_empty() {
        return Err("no adapters discovered".into());
    }
    for (name, suites) in adapters {
        for ((target, feature), tests) in suites {
            run_suite(&name, &target, feature.as_deref(), &tests)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_missing_or_inconsistent_evidence() {
        // This fixture must stay incomplete as real adapters acquire new capabilities.
        let input = r#"
            session = "bot:session"
            paper = "bot:paper"
            spot = false
            perpetual = "lib:funding"
            stream = "lib:stream"
            fills = "lib:fills"
            submission = "lib:submit"
            protection = false
            cancel = false
            execution = false
            recovery = "lib:reconcile"
            faults = "lib:write_faults"
        "#;
        assert!(matrix("fixture", input).is_ok());
        assert!(matrix("fixture", &input.replace("spot = false", "")).is_err());
        assert!(matrix(
            "fixture",
            &input.replace("execution = false", "execution = \"lib:ioc\"")
        )
        .is_err());
        assert!(matrix("fixture", &input.replace("bot:", "bad:")).is_err());
        assert!(matrix("fixture", &input.replace("\"lib:write_faults\"", "false")).is_err());
        let enabled = input
            .replace("execution = false", "execution = \"lib:ioc\"")
            .replace("cancel = false", "cancel = \"lib:cancel\"");
        assert!(matrix("fixture", &enabled).is_ok());
        assert!(matrix(
            "fixture",
            &enabled.replace("fills = \"lib:fills\"", "fills = false")
        )
        .is_err());
    }
    #[test]
    fn a_successful_exit_alone_cannot_pass_a_contract() {
        let tests = BTreeSet::from(["session".to_owned()]);
        assert!(verify(&tests, "running 0 tests").is_err());
        assert!(verify(
            &tests,
            "test session ... ignored\ntest other_session ... ok"
        )
        .is_err());
        assert!(verify(&tests, "test session ... ok").is_ok());
    }
}
