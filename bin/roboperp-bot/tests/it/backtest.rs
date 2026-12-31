use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

fn job() -> Value {
    serde_json::from_str(include_str!("../fixtures/common/job.json")).unwrap()
}

fn run(job: &Value) -> Output {
    run_in(
        job,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/common/dataset"),
    )
}

fn run_in(job: &Value, dataset: &Path) -> Output {
    with_flags(job, dataset, &[])
}
fn with_flags(job: &Value, dataset: &Path, flags: &[&str]) -> Output {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "backtest-{}-{}.json",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::write(&path, serde_json::to_vec(job).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
        .env_clear()
        .args(["--mode", "backtest", "--config"])
        .arg(&path)
        .arg("--dataset")
        .arg(dataset)
        .args(flags)
        .output()
        .unwrap();
    fs::remove_file(path).unwrap();
    output
}

fn replay(job: &Value) -> Vec<Value> {
    let output = run(job);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let repeat = run(job);
    assert!(repeat.status.success());
    assert_eq!(output.stdout, repeat.stdout);
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn offline_common_repeats_decisions_fills_and_state() {
    let config = job();
    let trace = replay(&config);
    let summary = trace.last().unwrap();
    assert_eq!(summary["event"], "backtest_result");
    assert_eq!(summary["dataset_sha256"], config["dataset_sha256"]);
    assert_eq!(
        summary["activation"]["activation_open"],
        config["activation_open_ms"]
    );
    assert_eq!(
        summary["activation"]["identity"]["strategy_id"],
        config["strategy_id"]
    );
    assert!(summary["state_hash"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert_eq!(
        summary["activation"]["identity"]["anchor"],
        config["anchor"]
    );
    assert_eq!(summary["net_results_complete"], false);
    let decisions: Vec<_> = trace
        .iter()
        .filter(|v| v["response"].get("decision").is_some())
        .collect();
    assert_eq!(summary["decisions"], decisions.len());
    let first = decisions.first().unwrap();
    assert_eq!(
        first["at_ms"].as_i64().unwrap(),
        config["activation_open_ms"].as_i64().unwrap()
            + config["entry_interval_ms"].as_i64().unwrap()
    );
    assert!(first["response"]["decision"]["signal"].is_object());
    let fill = &summary["journal"][0];
    assert_eq!(fill["timestamp"], first["at_ms"]);
    assert_eq!(fill["trade_id"], summary["open_position"]["trade_id"]);
    assert!(summary["open_position"].is_object());
    let account = &summary["report"]["account"];
    let samples = account["curve"].as_array().unwrap();
    assert_eq!(samples.first().unwrap()["at"], config["activation_open_ms"]);
    let last = samples.last().unwrap();
    assert_eq!(last["at"], config["range"]["end"]);
    let qty = decimal(&fill["quantity"]);
    let pnl = (decimal(&last["mark"]) - decimal(&fill["price"])) * qty;
    assert_eq!(decimal(&last["notional"]), decimal(&last["mark"]) * qty);
    assert_eq!(
        decimal(&account["final_equity"]),
        decimal(&fill["balance"]) + pnl
    );
    let trade = &summary["report"]["trades"][0];
    assert_eq!(decimal(&trade["net"]), pnl - decimal(&fill["fee"]));
    assert!(summary["report"]["statistics"]["win_rate"].is_null());
    assert!(decimal(&account["max_drawdown"]) > domain::Decimal::ZERO);
}

#[test]
fn crossover_exit_is_part_of_the_offline_experiment_and_requires_its_stream() {
    let base = replay(&job());
    let mut configured = job();
    configured["strategy_exit"] = json!({"fast_period":1,"slow_period":2,"interval_ms":300000});
    let with_exit = replay(&configured);
    let baseline = base.last().unwrap();
    let result = with_exit.last().unwrap();
    assert_eq!(
        result["experiment_spec"]["inputs"]["strategy_exit"],
        configured["strategy_exit"]
    );
    assert_eq!(
        result["experiment_spec"]["fill_model"],
        "paper/protected-ioc/ema-crossover-exit/v1"
    );
    assert_ne!(result["experiment_hash"], baseline["experiment_hash"]);
    configured["strategy_exit"]["interval_ms"] = json!(600000);
    let missing = run(&configured);
    assert!(!missing.status.success());
    assert!(!String::from_utf8_lossy(&missing.stdout).contains("backtest_result"));
}

#[test]
fn cutoff_at_the_signal_never_uses_the_next_open() {
    let mut config = job();
    config["range"]["end"] = json!(
        config["activation_open_ms"].as_i64().unwrap()
            + config["entry_interval_ms"].as_i64().unwrap()
    );
    let trace = replay(&config);
    let summary = trace.last().unwrap();
    assert!(summary["unfilled"].is_string());
    assert!(summary["journal"].as_array().unwrap().is_empty());
    assert!(summary["open_position"].is_null());
}

#[test]
fn rejects_unsupported_jobs_and_missing_history_without_a_success_record() {
    for (field, bad, message) in [
        (
            "anchor",
            json!({"primary":"BTC|5m|0","secondary":{}}),
            "anchor",
        ),
        ("profile", json!("hyperliquid"), "profile"),
        ("strategy_id", json!("unknown"), "strategy"),
        ("requires", json!(["exec.trailing"]), "capability"),
        ("requires", json!(["exec.post_only_limit"]), "capability"),
        ("requires", json!(["exec.partial_exit"]), "capability"),
        ("requires", json!(["data.funding"]), "capability"),
        ("dataset_sha256", json!("changed"), "identity"),
        (
            "activation_open_ms",
            job()["range"]["start"].clone(),
            "warmup",
        ),
        ("activation_open_ms", json!(1800002400001i64), "grid"),
    ] {
        let mut config = job();
        config[field] = bad;
        let output = run(&config);
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(message), "{field}: {error}");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("backtest_result"));
    }
}

fn hl_job() -> Value {
    serde_json::from_str(include_str!("../fixtures/hyperliquid/job.json")).unwrap()
}

fn hl_dataset() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hyperliquid/dataset")
}

fn records(output: Output) -> Vec<Value> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn decimal(value: &Value) -> domain::Decimal {
    serde_json::from_value(value.clone()).unwrap()
}

#[test]
fn hyperliquid_prices_fees_and_late_oracle_funding_match_the_historical_trade() {
    use domain::Decimal;
    let config = hl_job();
    let trace = records(run_in(&config, &hl_dataset()));
    let summary = trace.last().unwrap();
    let journal = summary["journal"].as_array().unwrap();
    assert_eq!(journal.len(), 2);
    let entry = &journal[0];
    let exit = &journal[1];
    let size = decimal(&entry["quantity"]);
    assert_eq!(size, decimal(&summary["hyperliquid"]["max_order_size"]));
    let rate = decimal(&summary["hyperliquid"]["taker_fee_bps"]) / Decimal::from(10000);
    for event in journal {
        let expected = decimal(&event["price"]) * size * rate;
        assert_eq!(decimal(&event["fee"]), expected);
    }
    let tick = Decimal::new(1, 2);
    assert_eq!(decimal(&exit["price"]) % tick, Decimal::ZERO);
    for field in ["bid", "ask", "stop", "target"] {
        assert_eq!(decimal(&entry[field]) % tick, Decimal::ZERO);
    }
    assert!(decimal(&entry["stop"]) < decimal(&entry["price"]));
    let publication = trace
        .iter()
        .find(|r| r["response"]["event"] == "funding_rate_accepted")
        .unwrap();
    assert!(publication["at_ms"].as_u64() > exit["timestamp"].as_u64());
    let payments = summary["funding_payments"].as_array().unwrap();
    assert_eq!(payments.len(), 1);
    let payment = &payments[0];
    assert_eq!(payment["settled_at"], exit["timestamp"]);
    assert_eq!(payment["trade_id"], entry["trade_id"]);
    assert_eq!(
        decimal(&payment["amount"]),
        size * Decimal::new(1035, 1) * Decimal::new(1, 3)
    );
    assert_eq!(summary["net_results_complete"], true);
    let report = &summary["report"];
    let trade = &report["trades"][0];
    let net = decimal(&exit["realized_pnl"]) - decimal(&payment["amount"]);
    assert_eq!(decimal(&trade["net"]), net);
    assert_eq!(decimal(&trade["r"]), net / decimal(&trade["initial_risk"]));
    assert_eq!(
        decimal(&trade["slippage"]),
        decimal(&exit["slippage"]) * size
    );
    assert_eq!(trade["exit_reason"], exit["reason"]);
    assert_eq!(
        decimal(&trade["mae_price"]),
        decimal(&entry["price"]) - decimal(&exit["price"])
    );
    assert_eq!(
        decimal(&report["statistics"]["expectancy_r"]),
        decimal(&trade["r"])
    );
    assert_eq!(
        decimal(&report["account"]["final_equity"]),
        decimal(&exit["balance"]) - decimal(&payment["amount"])
    );
}

#[test]
fn missing_rate_at_cutoff_requires_exploratory_mode_and_discloses_the_gap() {
    let mut config = hl_job();
    let hour = json!(1800003600000i64);
    config["range"]["end"] = hour.clone();
    let strict = run_in(&config, &hl_dataset());
    assert!(!strict.status.success());
    assert!(String::from_utf8_lossy(&strict.stderr).contains("missing funding evidence"));
    config["exploratory"] = json!(true);
    let rows = records(run_in(&config, &hl_dataset()));
    let summary = rows.last().unwrap();
    assert_eq!(summary["funding_gaps"][0]["settled_at"], hour);
    assert_eq!(summary["funding_gaps"][0]["missing_rate"], true);
    assert_eq!(summary["funding_gaps"][0]["missing_oracle"], false);
    assert_eq!(summary["net_results_complete"], false);
    assert_eq!(summary["funding_payments"], json!([]));
    assert_eq!(summary["journal"][1]["timestamp"], hour);
}

#[test]
fn hyperliquid_rejects_rule_drift_and_blocks_subminimum_orders() {
    let mut config = hl_job();
    config["risk"]["fee_bps"] = json!(3);
    let out = run_in(&config, &hl_dataset());
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
    let mut config = hl_job();
    config["quotes"]["ask_size"] = json!("0.01");
    let rows = records(run_in(&config, &hl_dataset()));
    assert_eq!(rows.last().unwrap()["journal"], json!([]));
    assert!(rows
        .iter()
        .any(|r| r["response"]["strategy_action"]["outcome"]["reason"] == "order_below_minimum"));
}

#[test]
fn missing_oracle_never_falls_back_to_the_trade_close_and_mutations_are_rejected() {
    use market_data::dataset::Manifest;
    use sha2::{Digest, Sha256};
    let root = std::env::temp_dir().join(format!("oracle-test-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    for entry in fs::read_dir(hl_dataset()).unwrap() {
        let file = entry.unwrap();
        fs::copy(file.path(), root.join(file.file_name())).unwrap();
    }
    let path = root.join("manifest.json");
    let mut manifest: Manifest = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let rules = manifest.hyperliquid.as_mut().unwrap();
    let day = *rules.files.keys().next().unwrap();
    let funding = root.join(rules.filename(day).unwrap());
    let mut row: Value = serde_json::from_slice(&fs::read(&funding).unwrap()).unwrap();
    row["oracle"] = Value::Null;
    let bytes = serde_json::to_vec(&row).unwrap();
    fs::write(&funding, &bytes).unwrap();
    let mut config = hl_job();
    config["exploratory"] = json!(true);
    let tampered = run_in(&config, &root);
    assert!(!tampered.status.success());
    assert!(tampered.stdout.is_empty());
    rules
        .files
        .insert(day, format!("{:x}", Sha256::digest(&bytes)));
    fs::write(&path, manifest.canonical_bytes().unwrap()).unwrap();
    config["dataset_sha256"] = json!(manifest.identity().unwrap());
    let rows = records(run_in(&config, &root));
    let summary = rows.last().unwrap();
    assert_eq!(summary["funding_gaps"][0]["missing_oracle"], true);
    assert_eq!(summary["funding_gaps"][0]["missing_rate"], false);
    assert_eq!(summary["funding_payments"], json!([]));
    assert_eq!(summary["net_results_complete"], false);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn assumptions_and_window_bind_results_even_when_fills_match() {
    let mut config = hl_job();
    let dataset = hl_dataset();
    let base = records(run_in(&config, &dataset)).pop().unwrap();
    config["requires"].as_array_mut().unwrap().reverse();
    let other = records(with_flags(&config, &dataset, &["--compare-engine", "old"]))
        .pop()
        .unwrap();
    assert_eq!(other["engine_version_mismatch"], true);
    assert_eq!(base["result_hash"], other["result_hash"]);
    config["risk"]["max_daily_trades"] = json!(7);
    let changed = records(run_in(&config, &dataset)).pop().unwrap();
    assert_eq!(base["journal"], changed["journal"]);
    assert_ne!(base["experiment_hash"], changed["experiment_hash"]);
    assert_ne!(base["result_hash"], changed["result_hash"]);
    config["range"]["end"] = json!(1800003800000i64);
    let shorter = records(run_in(&config, &dataset)).pop().unwrap();
    assert_ne!(shorter["window_hash"], changed["window_hash"]);
}

#[test]
fn benchmark_three_days() {
    let data = super::dataset_feed::Dataset::new();
    let (range, hash) = data.three_days();
    let mut config = job();
    config["range"] = json!(range);
    config["dataset_sha256"] = json!(hash);
    config["activation_open_ms"] = json!(range.start.0 + 2_400_000);
    config["anchor"] = Value::Null;
    let out = with_flags(&config, &data.0, &["--resources"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let metrics: Value = serde_json::from_slice(&out.stderr).unwrap();
    println!("{hash} {metrics}");
    assert_eq!(metrics["output_bytes"], out.stdout.len());
    let bytes: u64 = fs::read_dir(&data.0)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum();
    assert_eq!(
        metrics["input_bytes"],
        bytes + serde_json::to_vec(&config).unwrap().len() as u64
    );
    let result = records(out).pop().unwrap();
    assert_eq!(
        result["report"]["account"]["curve"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["at"],
        range.end.0
    );
    assert!(result.get("elapsed_us").is_none());
}

#[test]
fn report_hashes_are_reproducible_from_the_artifact() {
    use sha2::{Digest, Sha256};
    let root = hl_dataset();
    let output = with_flags(&hl_job(), &root, &["--resources"]);
    assert_eq!(output.stdout, run_in(&hl_job(), &root).stdout);
    let mut rows = output.stdout.split_inclusive(|b| *b == b'\n');
    let mut result: Value = serde_json::from_slice(rows.next_back().unwrap()).unwrap();
    let mut trace = Sha256::new();
    for row in rows {
        trace.update(row);
    }
    assert_eq!(result["trace_sha256"], format!("{:x}", trace.finalize()));
    let hash = |value: &Value| {
        format!(
            "{:x}",
            Sha256::digest(serde_json_canonicalizer::to_vec(value).unwrap())
        )
    };
    assert_eq!(result["experiment_hash"], hash(&result["experiment_spec"]));
    let expected = result
        .as_object_mut()
        .unwrap()
        .remove("result_hash")
        .unwrap();
    assert_eq!(expected, hash(&result));
}

#[cfg(target_os = "linux")]
#[test]
fn output_exhaustion_marks_run_incomplete() {
    let root = hl_dataset();
    let full = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
        .env_clear()
        .args(["--mode", "backtest", "--resources", "--config"])
        .arg(root.parent().unwrap().join("job.json"))
        .arg("--dataset")
        .arg(root)
        .stdout(full)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let line = output.stderr.split(|b| *b == b'\n').next().unwrap();
    let record: Value = serde_json::from_slice(line).unwrap();
    assert_eq!(record["complete"], false);
}

mod parity;

mod controller;

mod lab;

#[test]
fn router_requires_warmup_and_labels_synthetic_funding() {
    let data = super::dataset_feed::Dataset::new();
    let (range, hash) = data.three_days();
    let mut config = job();
    let start = range.start.0 + 172_800_000;
    config["range"] = json!({"start":range.start,"end":start+2_700_000});
    config["dataset_sha256"] = json!(hash);
    config["activation_open_ms"] = json!(start);
    config["anchor"] = Value::Null;
    config["profile"] = json!("common-zero-funding");
    config["entry_interval_ms"] = json!(900_000);
    config["strategy_id"] = json!("regime-router-15m");
    config["strategy"] = json!({"stop_scale":1});
    let trace = records(run_in(&config, &data.0));
    assert_eq!(trace, records(run_in(&config, &data.0)));
    let first = trace
        .iter()
        .find(|r| r["response"]["decision"].is_object())
        .unwrap();
    assert_eq!(first["at_ms"], start + 900_000);
    assert!(first["response"]["diagnostics"]["regime"].is_string());
    let summary = trace.last().unwrap();
    assert_eq!(summary["funding"], "assumed_zero");
    assert_eq!(summary["net_results_complete"], false);
    assert_eq!(
        summary["activation"]["identity"]["strategy_id"],
        config["strategy_id"]
    );
    assert_eq!(summary["report"]["breakdown"].as_array().unwrap().len(), 3);
    config["activation_open_ms"] = json!(start - 1_800_000);
    assert!(!run_in(&config, &data.0).status.success());
    config["activation_open_ms"] = json!(start);
    config["strategy"]["stop_scale"] = json!(0);
    assert!(!run_in(&config, &data.0).status.success());
}
