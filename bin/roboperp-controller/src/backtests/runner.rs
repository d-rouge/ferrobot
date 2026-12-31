//! One backtest from its job to its report, without the queue.
use super::history::{Archive, Need};
use super::report;
use crate::process::last_line;
use lighter::Perpetual;
use market_data::dataset::Range;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

pub use super::report::Outcome;

/// Why a job ended without a result. The code is for the panel.
#[derive(Clone, Debug)]
pub struct Failure {
    pub code: &'static str,
    pub message: String,
}

impl Failure {
    pub(super) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// Written while the job runs, read by the heartbeat. The values from 1 to 2
/// belong to the simulation, the ones before to the preparation.
#[derive(Default)]
pub struct Progress(AtomicU64);

impl Progress {
    fn set(&self, value: f64) {
        self.0.store(value.to_bits(), Relaxed);
    }

    pub(super) fn prepared(&self, fraction: f64) {
        self.set(fraction.clamp(0.0, 0.999));
    }

    fn simulated(&self, fraction: f64) {
        self.set(1.0 + fraction.clamp(0.0, 1.0));
    }

    pub(super) fn read(&self) -> (super::State, f64) {
        let value = f64::from_bits(self.0.load(Relaxed));
        if value < 1.0 {
            (super::State::Preparing, value)
        } else {
            (super::State::Running, value - 1.0)
        }
    }
}

pub struct Runner {
    /// The `roboperp-bot` executable.
    program: PathBuf,
    /// One directory per user and study.
    studies: PathBuf,
    /// Address space that one process may use, in bytes.
    memory: u64,
    archive: Archive,
}

/// The parts of the job that say which history it needs.
#[derive(Deserialize)]
struct Outline {
    range: Range,
    entry_interval_ms: u64,
    strategy: Trend,
}

#[derive(Deserialize)]
struct Trend {
    trend_interval_ms: Option<u64>,
}

/// A line of the bot's output. The event itself is not needed here.
#[derive(Deserialize)]
struct Line {
    event: String,
    at_ms: Option<u64>,
}

fn engine(error: impl std::fmt::Display) -> Failure {
    Failure::new("engine_failed", error.to_string())
}

impl Runner {
    /// `data` can be shared with other workers.
    pub fn new(program: PathBuf, data: &Path, memory_mib: u64) -> Self {
        Self {
            program,
            studies: data.join("studies"),
            memory: memory_mib.saturating_mul(1024 * 1024),
            archive: Archive::new(data.join("lighter")),
        }
    }

    /// The study keeps the job and its dataset, so the command line can repeat
    /// it: `roboperp-bot --mode backtest --config STUDY/job.json --dataset STUDY`.
    pub fn study(&self, owner: &str, id: &str) -> PathBuf {
        self.studies.join(owner).join(id)
    }

    pub async fn execute(
        &self,
        owner: &str,
        id: &str,
        mut job: Value,
        venue: &Perpetual,
        progress: &Progress,
    ) -> Result<Outcome, Failure> {
        let outline = Outline::deserialize(&job).map_err(engine)?;
        let study = self.study(owner, id);
        std::fs::create_dir_all(&study).map_err(engine)?;
        let need = Need {
            range: outline.range,
            intervals: std::iter::once(outline.entry_interval_ms)
                .chain(outline.strategy.trend_interval_ms)
                .collect(),
        };
        let identity = self.archive.prepare(venue, &need, &study, progress).await?;
        job.as_object_mut()
            .ok_or_else(|| engine("invalid job"))?
            .insert("dataset_sha256".into(), json!(identity));
        let config = study.join("job.json");
        std::fs::write(&config, job.to_string()).map_err(engine)?;
        progress.simulated(0.0);
        let record = self
            .simulate(id, &config, &study, outline.range, progress)
            .await?;
        // A year of 5m candles makes tens of megabytes.
        tokio::task::spawn_blocking(move || report::read(&record, &job))
            .await
            .map_err(engine)?
            .map_err(engine)
    }

    /// Run the process and return its final record.
    async fn simulate(
        &self,
        id: &str,
        config: &Path,
        dataset: &Path,
        range: Range,
        progress: &Progress,
    ) -> Result<String, Failure> {
        let mut child = Command::new(&self.program)
            .args(["--mode", "backtest", "--config"])
            .arg(config)
            .arg("--dataset")
            .arg(dataset)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| engine(format!("launch the backtest: {e}")))?;
        restrain(&child, self.memory).map_err(|e| engine(format!("limit the backtest: {e}")))?;
        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(engine("launch the backtest: missing pipes"));
        };
        let stderr = tokio::spawn(last_line(id.to_owned(), stderr));
        let Range { start, end } = range;
        let length = end.0.saturating_sub(start.0).max(1) as f64;
        let mut lines = BufReader::new(stdout).lines();
        let mut result = None;
        while let Some(text) = lines.next_line().await.map_err(engine)? {
            let line: Line = serde_json::from_str(&text).map_err(engine)?;
            match line.at_ms {
                Some(at) => progress.simulated(at.saturating_sub(start.0) as f64 / length),
                None if line.event == "backtest_result" => result = Some(text),
                None => {}
            }
        }
        let status = child.wait().await.map_err(engine)?;
        match result {
            Some(result) if status.success() => Ok(result),
            _ => {
                let reason = stderr.await.ok().flatten().unwrap_or_default();
                let code = if reason.starts_with("memory allocation of") {
                    "out_of_memory"
                } else {
                    "engine_failed"
                };
                Err(Failure::new(
                    code,
                    format!("the backtest exited ({status}): {reason}"),
                ))
            }
        }
    }
}

/// Bots come first: the lowest priority, and a cap on memory that ends the
/// backtest alone. Raising either again needs privileges the process lacks.
#[cfg(target_os = "linux")]
fn restrain(child: &Child, memory: u64) -> std::io::Result<()> {
    use rustix::process::{prlimit, setpriority_process, Pid, Resource, Rlimit};
    let pid = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw)
        .ok_or_else(|| std::io::Error::other("the process already ended"))?;
    setpriority_process(Some(pid), 19)?;
    let cap = Rlimit {
        current: Some(memory),
        maximum: Some(memory),
    };
    prlimit(Some(pid), Resource::As, cap)?;
    Ok(())
}

/// Other systems are for development only and have no equivalent.
#[cfg(not(target_os = "linux"))]
fn restrain(_: &Child, _: u64) -> std::io::Result<()> {
    crate::process::log("backtests", "no limits on this system");
    Ok(())
}
