//! Behaves like an automatic paper bot towards the controller. Files in its
//! working directory choose how it fails.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use axum::{routing::get, routing::post, Json, Router};
use serde_json::{json, Value};
use std::io::{BufRead, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::time::Duration;

static LOOP: AtomicI64 = AtomicI64::new(0);
static PAUSED: AtomicBool = AtomicBool::new(false);

fn note(line: &str) {
    let mut file = std::fs::File::options()
        .create(true)
        .append(true)
        .open("journal")
        .unwrap();
    writeln!(file, "{line}").unwrap();
}

/// Consume a one-time request left by the test.
fn asked(name: &str) -> bool {
    std::fs::remove_file(name).is_ok()
}

/// The market of the job chooses how the run ends.
fn backtest(config: &str) {
    let job: Value = serde_json::from_slice(&std::fs::read(config).unwrap()).unwrap();
    let start = job["range"]["start"].as_u64().unwrap();
    let end = job["range"]["end"].as_u64().unwrap();
    println!(
        "{}",
        json!({"event": "backtest_event", "at_ms": (start + end) / 2, "response": {}})
    );
    match job["risk"]["market"].as_str().unwrap() {
        "SLOW-PERP" => std::thread::sleep(Duration::from_secs(60)),
        "GREEDY-PERP" => {
            let mut hoard = Vec::new();
            loop {
                hoard.push(vec![1_u8; 1 << 20]);
            }
        }
        _ => {}
    }
    eprintln!("stub failure");
    std::process::exit(1);
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let Some(config) = args.iter().position(|arg| arg == "--config") {
        return backtest(&args[config + 1]);
    }
    PAUSED.store(args.iter().any(|arg| arg == "--start-paused"), SeqCst);
    let mut start = String::new();
    std::io::stdin().lock().read_line(&mut start).unwrap();
    let start: Value = serde_json::from_str(&start).unwrap();
    note(&format!("start {}", start["bot_name"].as_str().unwrap()));
    for (name, _) in std::env::vars() {
        note(&format!("env {name}"));
    }
    if std::path::Path::new("crash").exists() {
        eprintln!("stub crash");
        std::process::exit(1);
    }
    std::thread::spawn(|| {
        std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
        note("clean exit");
        std::process::exit(0);
    });
    std::thread::spawn(|| loop {
        std::thread::sleep(Duration::from_millis(10));
        if asked("die") {
            std::process::exit(3);
        }
        if asked("hang") {
            return;
        }
        LOOP.fetch_add(1, SeqCst);
    });
    let health = || async {
        let paused = PAUSED.load(SeqCst);
        let reason = paused.then_some("controller_stop");
        Json(json!({"entriesAllowed": !paused, "pauseReason": reason}))
    };
    let app = Router::new()
        .route(
            "/live",
            get(|| async { Json(json!({"live": true, "lastLoopMs": LOOP.load(SeqCst)})) }),
        )
        .route("/health", get(health))
        .route("/start", post(|| async { PAUSED.store(false, SeqCst) }))
        .route("/stop", post(|| async { PAUSED.store(true, SeqCst) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    println!("{}", json!({"event": "started", "controller": url}));
    axum::serve(listener, app).await.unwrap();
}
