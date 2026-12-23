use super::{hl_dataset, hl_job, run_in};
use domain::Timestamp;
use market_data::dataset::Manifest;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Lab(PathBuf);
impl Drop for Lab {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

impl Lab {
    // Three isolated copies of the synthetic trade. The first two hit
    // target. The last can hit the stop to exercise a rejected finalist.
    fn new(loss: bool) -> (Self, Value) {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "lab-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        let lab = Self(path);
        let mut job = hl_job();
        let root = hl_dataset();
        let manifest = Manifest::verify(&root, job["dataset_sha256"].as_str().unwrap()).unwrap();
        let mut rules = manifest.hyperliquid.unwrap();
        let day = *rules.files.keys().next().unwrap();
        let offset = chrono::Duration::hours(2).num_milliseconds() as u64;
        let mut streams = vec![];
        let mut funding = String::new();
        let template = rules
            .settlements(&root)
            .unwrap()
            .into_values()
            .next()
            .unwrap();
        for n in 0..3 {
            let mut row = template.clone();
            row.time.0 += n * offset;
            row.oracle.as_mut().unwrap().observed_at.0 += n * offset;
            row.rate.as_mut().unwrap().observed_at.0 += n * offset;
            funding.push_str(&serde_json::to_string(&row).unwrap());
            funding.push('\n');
        }
        fs::write(lab.0.join(rules.filename(day).unwrap()), &funding).unwrap();
        rules
            .files
            .insert(day, format!("{:x}", Sha256::digest(funding.as_bytes())));
        for stream in manifest.streams {
            let rows = stream.read_day(&root, day).unwrap();
            let mut output = String::new();
            for n in 0..3 {
                for mut row in rows.clone() {
                    if row.close_time == template.time && (n < 2 || !loss) {
                        row.high = 120.into();
                        row.low = 104.into();
                    }
                    row.open_time.0 += n * offset;
                    row.close_time.0 += n * offset;
                    row.observed_at.0 += n * offset;
                    output.push_str(&serde_json::to_string(&row).unwrap());
                    output.push('\n');
                }
            }
            let mut stream = stream.stream;
            stream.range.end = Timestamp(stream.range.end.0 + 2 * offset);
            fs::write(lab.0.join(stream.id.filename(day).unwrap()), output).unwrap();
            streams.push(stream);
        }
        let mut manifest = Manifest::build(&lab.0, streams).unwrap();
        manifest.hyperliquid = Some(rules);
        fs::write(
            lab.0.join("manifest.json"),
            manifest.canonical_bytes().unwrap(),
        )
        .unwrap();
        job["dataset_sha256"] = json!(manifest.identity().unwrap());
        let window = |n: u64| {
            json!({"warmup_start":job["range"]["start"].as_u64().unwrap()+n*offset,
            "start":job["activation_open_ms"].as_u64().unwrap()+n*offset,"end":job["range"]["end"].as_u64().unwrap()+n*offset})
        };
        let plan = json!({"training":job,"validation":[window(1)],"holdout":window(2),
            "gates":{"min_duration_ms":300000,"min_closed_trades":1,"max_drawdown":"0.02","min_excess_return":"0","min_stress_return":"-0.01"},
            "stress":{"fee_bps":4,"spread_bps":"15","exit_slippage_bps":4,"depth":"1","lower_stop_atr":0.95,"upper_stop_atr":1.1}});
        (lab, plan)
    }

    fn call(&self, action: &str, id: &str) -> Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"));
        cmd.env_clear()
            .args(["--mode", "lab", "--dataset"])
            .arg(&self.0)
            .args(["--action", action]);
        if action == "lock" {
            cmd.arg("--config").arg(self.0.join("plan.json"));
        } else {
            cmd.args(["--id", id]);
        }
        cmd.output().unwrap()
    }
    fn lock(&self, plan: &Value) -> Output {
        fs::write(self.0.join("plan.json"), serde_json::to_vec(plan).unwrap()).unwrap();
        self.call("lock", "")
    }
    fn history(&self) -> Vec<Value> {
        fs::read_to_string(self.0.join(".roboperp-lab.ndjson"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }
}
fn ok(out: Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}
fn denied(out: Output, reason: &str) {
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(reason),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
fn id(out: Output) -> String {
    ok(out)["id"].as_str().unwrap().into()
}

#[test]
fn locks_before_scoring_and_consumes_only_one_holdout_across_revisions() {
    let (lab, mut plan) = Lab::new(false);
    let first = id(lab.lock(&plan));
    denied(lab.call("holdout", &first), "Locked");
    denied(lab.call("freeze", &first), "Locked");
    denied(run_in(&plan["training"], &lab.0), "managed dataset");
    plan["training"]["risk"]["max_daily_trades"] = json!(6);
    let sibling = id(lab.lock(&plan));
    assert_ne!(first, sibling);
    let scores = ok(lab.call("validate", &first));
    assert_eq!(scores["phase"], "validated", "{scores}");
    let windows = scores["data"]["windows"].as_array().unwrap();
    assert_eq!(windows.len(), 2);
    assert_eq!(windows[1]["stage"], "validation");
    assert_eq!(windows[1]["start"], plan["validation"][0]["start"]);
    assert_eq!(windows[1]["cases"].as_array().unwrap().len(), 7);
    assert!(
        super::decimal(&windows[1]["cases"][1]["net_return"])
            < super::decimal(&windows[1]["cases"][0]["net_return"])
    );
    denied(lab.call("holdout", &first), "Validated");
    ok(lab.call("freeze", &first));
    let runs = std::thread::scope(|scope| {
        let one = scope.spawn(|| lab.call("holdout", &first));
        let two = lab.call("holdout", &first);
        [one.join().unwrap(), two]
    });
    assert_eq!(runs.iter().filter(|o| o.status.success()).count(), 1);
    let result = ok(runs.into_iter().find(|o| o.status.success()).unwrap());
    assert_eq!(result["phase"], "qualified");
    assert_eq!(result["data"]["paper_qualified"], false);
    denied(lab.call("validate", &sibling), "already reserved");
    plan["training"]["risk"]["max_daily_trades"] = json!(7);
    denied(lab.lock(&plan), "already reserved");
    let status = ok(lab.call("status", &first));
    assert_eq!(status["attempts"], 2);
    assert_eq!(
        lab.history()
            .iter()
            .filter(|r| r["phase"] == "disclosed")
            .count(),
        1
    );
}

#[test]
fn bad_splits_and_insufficient_evidence_cannot_reach_the_holdout() {
    let (lab, mut plan) = Lab::new(false);
    let mut bad = plan.clone();
    bad["holdout"] = bad["validation"][0].clone();
    denied(lab.lock(&bad), "disjoint");
    plan["gates"]["min_closed_trades"] = json!(50);
    let key = id(lab.lock(&plan));
    let report = ok(lab.call("validate", &key));
    assert_eq!(report["phase"], "failed");
    assert!(report["data"]["windows"][1]["cases"][0]["failures"]
        .as_array()
        .unwrap()
        .contains(&json!("insufficient_trades")));
    denied(lab.call("freeze", &key), "Failed");
    denied(lab.call("holdout", &key), "Failed");
    let log = lab.history();
    assert_eq!(log[0]["data"]["denied"], true);
    assert!(log.iter().any(|r| r["phase"] == "failed"));
    assert!(!log.iter().any(|r| r["phase"] == "disclosed"));
}

#[test]
fn a_failed_finalist_spends_its_holdout() {
    let (lab, plan) = Lab::new(true);
    let key = id(lab.lock(&plan));
    ok(lab.call("validate", &key));
    ok(lab.call("freeze", &key));
    let result = ok(lab.call("holdout", &key));
    assert_eq!(result["phase"], "rejected");
    assert_eq!(result["data"]["lab_qualified"], false);
    denied(lab.call("holdout", &key), "Rejected");
    assert_eq!(ok(lab.call("status", &key))["holdout_disclosed"], true);
}

#[test]
fn failed_simulation_is_retained_and_broken_history_fails_closed() {
    let (lab, plan) = Lab::new(false);
    let key = id(lab.lock(&plan));
    fs::write(lab.0.join("manifest.json"), b"{}").unwrap();
    assert!(!lab.call("validate", &key).status.success());
    assert_eq!(ok(lab.call("status", &key))["phase"], "failed");
    assert!(lab
        .history()
        .iter()
        .any(|r| r["data"]["error"] == "simulation_failed"));
    let file = lab.0.join(".roboperp-lab.ndjson");
    let raw = fs::read_to_string(&file)
        .unwrap()
        .replace("simulation_failed", "rewritten");
    fs::write(file, raw).unwrap();
    denied(lab.call("status", &key), "history chain");
}

#[test]
fn no_funding_or_failed_stress_blocks_freezing_even_with_enough_trades() {
    let (lab, mut plan) = Lab::new(false);
    plan["gates"]["min_stress_return"] = json!("0.50");
    let key = id(lab.lock(&plan));
    let failed = ok(lab.call("validate", &key));
    let cases = &failed["data"]["windows"][1]["cases"];
    assert_eq!(cases[0]["failures"], json!([]));
    assert!(cases[1]["failures"]
        .as_array()
        .unwrap()
        .contains(&json!("net_return")));
    denied(lab.call("freeze", &key), "Failed");
    plan["gates"]["min_stress_return"] = json!("-0.01");
    plan["training"]["profile"] = json!("common");
    let key = id(lab.lock(&plan));
    let failed = ok(lab.call("validate", &key));
    assert!(failed["data"]["windows"][1]["cases"][0]["failures"]
        .as_array()
        .unwrap()
        .contains(&json!("incomplete_coverage")));
    denied(lab.call("freeze", &key), "Failed");
}

#[test]
fn protected_data_cannot_be_relabelled_as_validation() {
    let (lab, mut plan) = Lab::new(false);
    id(lab.lock(&plan));
    plan["validation"][0] = plan["holdout"].clone();
    for field in ["warmup_start", "start", "end"] {
        plan["holdout"][field] = json!(
            plan["holdout"][field].as_u64().unwrap()
                + chrono::Duration::hours(2).num_milliseconds() as u64
        );
    }
    denied(lab.lock(&plan), "overlaps a protected holdout");
}

#[test]
fn an_interrupted_disclosure_cannot_be_retried_or_used_for_warmup() {
    let (lab, mut plan) = Lab::new(false);
    let key = id(lab.lock(&plan));
    let end = plan["holdout"]["end"].as_u64().unwrap();
    plan["holdout"]["start"] = json!(end);
    plan["holdout"]["end"] = json!(end + 900000);
    denied(lab.lock(&plan), "warmup overlaps");
    ok(lab.call("validate", &key));
    ok(lab.call("freeze", &key));
    let manifest = lab.0.join("manifest.json");
    let bytes = fs::read(&manifest).unwrap();
    fs::write(&manifest, b"{}").unwrap();
    assert!(!lab.call("holdout", &key).status.success());
    fs::write(&manifest, bytes).unwrap();
    let history = lab.history();
    assert!(
        history
            .iter()
            .position(|v| v["phase"] == "disclosed")
            .unwrap()
            < history
                .iter()
                .position(|v| v["phase"] == "rejected")
                .unwrap()
    );
    denied(lab.call("holdout", &key), "Rejected");
}

impl Lab {
    fn view(&self, action: &str, flags: &[&str]) -> Value {
        ok(Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .args(["--mode", "lab", "--dataset"])
            .arg(&self.0)
            .args(["--action", action])
            .args(flags)
            .output()
            .unwrap())
    }
    fn stdin_lock(&self, plan: &Value) -> String {
        use std::{io::Write, process::Stdio};
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .args(["--mode", "lab", "--dataset"])
            .arg(&self.0)
            .args(["--action", "lock", "--config", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        cmd.stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(plan).unwrap())
            .unwrap();
        id(cmd.wait_with_output().unwrap())
    }
}

#[test]
fn controller_and_cli_share_identity_scores_and_disclosure_guards() {
    let (lab, mut plan) = Lab::new(false);
    let (other, _) = Lab::new(false);
    assert_eq!(lab.view("list", &[])["experiments"], json!([]));
    assert!(!lab.0.join(".roboperp-lab.ndjson").exists());
    let first = lab.stdin_lock(&plan);
    assert_eq!(id(other.lock(&plan)), first);
    let show = || lab.view("show", &["--id", &first]);
    assert!(show()["holdout"].is_null());
    let cli = ok(other.call("validate", &first));
    ok(lab.call("validate", &first));
    assert_eq!(show()["validation"], cli["data"]);
    plan["training"]["strategy"]["execution"]["stop_atr_multiple"] = json!(1.02);
    let second = id(lab.lock(&plan));
    let compare = || lab.view("compare", &["--id", &first, "--against", &second]);
    assert_eq!(compare()["compatible"], false);
    ok(lab.call("validate", &second));
    assert_eq!(compare()["compatible"], true);
    plan["training"]["risk"]["max_daily_trades"] = json!(7);
    let third = id(lab.lock(&plan));
    let mismatch = lab.view("compare", &["--id", &first, "--against", &third]);
    assert!(mismatch["differences"]
        .as_array()
        .unwrap()
        .contains(&json!("/plan/training/risk/max_daily_trades")));
    ok(lab.call("freeze", &first));
    let frozen = compare();
    assert!(frozen["right"]["experiment"]["next_action"].is_null());
    assert!(frozen["right"]["experiment"]["blocked_reason"].is_string());
    assert_eq!(show()["experiment"]["next_action"], "holdout");
    let result = ok(lab.call("holdout", &first));
    let before = lab.history();
    assert_eq!(show()["holdout"], result["data"]);
    let compared = compare();
    assert_eq!(compared["left"]["experiment"]["holdout_disclosed"], true);
    assert_eq!(
        compared["left"]["windows"],
        json!([cli["data"]["windows"][1]])
    );
    assert_eq!(
        lab.view("list", &[])["experiments"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(lab.history(), before);
}
