//! Daily audit of the exchange bots. Shortly after midnight UTC the controller
//! runs `roboperp-bot audit daily` for each of them, one at a time.
use crate::launch::Config;
use crate::process::{command, log};
use crate::store::Store;
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use secrecy::{ExposeSecret, SecretString};
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::time::timeout;

/// Leaves time for the last events of the day to reach the database.
const MINUTES_AFTER_MIDNIGHT: u32 = 15;
const LIMIT: Duration = Duration::from_secs(30 * 60);
const MAX_ATTEMPTS: u32 = 3;
/// A summary is a page of text.
const MAX_SUMMARY_BYTES: usize = 64 * 1024;

/// The outcome of the last audited day, as written by the bot program.
#[derive(Debug, Serialize)]
pub struct Audit {
    day: NaiveDate,
    /// `conforme`, `conforme_con_rilievi`, `non_determinabile` or `non_conforme`.
    verdict: String,
    /// Markdown, in English.
    summary: String,
}

/// Failed attempts for each bot on the day being audited.
#[derive(Default)]
pub(crate) struct Attempts {
    day: Option<NaiveDate>,
    failed: HashMap<String, u32>,
}

/// The day that can be audited now, if any.
pub(crate) fn due(now: DateTime<Utc>) -> Option<NaiveDate> {
    let ready = NaiveTime::from_hms_opt(0, MINUTES_AFTER_MIDNIGHT, 0)?;
    (now.time() >= ready).then(|| now.date_naive().pred_opt())?
}

fn reports(config: &Config, id: &str) -> PathBuf {
    // `roboperp-bot audit daily` writes under its own directory.
    config
        .state_dir
        .join(id)
        .join("reports")
        .join("audit")
        .join(id)
}

/// Audit every bot that still lacks the report of `day`.
pub(crate) async fn run(
    config: &Config,
    store: &Store,
    database: &SecretString,
    day: NaiveDate,
    attempts: &mut Attempts,
) -> Result<(), sqlx::Error> {
    if attempts.day != Some(day) {
        *attempts = Attempts {
            day: Some(day),
            failed: HashMap::new(),
        };
    }
    for id in store.to_audit(day).await? {
        let report = reports(config, &id)
            .join(day.to_string())
            .join("bundle.json");
        let failed = attempts.failed.get(&id).copied().unwrap_or(0);
        if failed >= MAX_ATTEMPTS || report.is_file() {
            continue;
        }
        if let Err(error) = audit(config, &id, database).await {
            log(
                &id,
                &format!("audit of {day}, attempt {}: {error}", failed + 1),
            );
            attempts.failed.insert(id, failed + 1);
        }
    }
    Ok(())
}

async fn audit(config: &Config, id: &str, database: &SecretString) -> Result<(), String> {
    let dir = config.state_dir.join(id);
    std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
    let args = [
        "audit",
        "daily",
        "--network",
        "testnet",
        "--mode",
        "exchange",
    ];
    let child = command(config, &dir)
        .args(args)
        .args(["--bot", id])
        .env("ROBOPER_DATABASE_URL", database.expose_secret())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| error.to_string())?;
    let output = timeout(LIMIT, child.wait_with_output())
        .await
        .map_err(|_| "it took too long")?
        .map_err(|error| error.to_string())?;
    if output.status.success() {
        return Ok(());
    }
    let message = String::from_utf8_lossy(&output.stderr);
    let last = message.lines().last().unwrap_or_default();
    Err(format!("{}: {last}", output.status))
}

/// The most recent complete report.
pub(crate) fn last(config: &Config, id: &str) -> Result<Option<Audit>, String> {
    let root = reports(config, id);
    let entries = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let mut days: Vec<NaiveDate> = entries
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .collect();
    days.sort_unstable();
    for day in days.into_iter().rev() {
        if let Some(audit) = read(&root.join(day.to_string()), day)? {
            return Ok(Some(audit));
        }
    }
    Ok(None)
}

fn read(dir: &Path, day: NaiveDate) -> Result<Option<Audit>, String> {
    // The summary is written last, so both files are there or the day is not.
    let summary = match std::fs::read_to_string(dir.join("summary.md")) {
        Ok(summary) => summary,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let bundle = std::fs::read(dir.join("bundle.json")).map_err(|error| error.to_string())?;
    let bundle: Value = serde_json::from_slice(&bundle).map_err(|error| error.to_string())?;
    let verdict = bundle
        .pointer("/verdict/status")
        .and_then(Value::as_str)
        .ok_or("the audit has no verdict")?;
    Ok(Some(Audit {
        day,
        verdict: verdict.to_owned(),
        summary: summary
            .char_indices()
            .take_while(|(index, _)| *index < MAX_SUMMARY_BYTES)
            .map(|(_, char)| char)
            .collect(),
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_day_is_audited_once_it_has_closed_and_settled() {
        let at = |text: &str| due(text.parse().unwrap()).map(|day| day.to_string());
        assert_eq!(at("2028-03-01T00:14:59Z"), None);
        assert_eq!(at("2028-03-01T00:15:00Z").as_deref(), Some("2028-02-29"));
        assert_eq!(at("2027-01-01T23:59:59Z").as_deref(), Some("2026-12-31"));
    }
}
