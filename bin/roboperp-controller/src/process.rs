//! One running `roboperp-bot` process.
use crate::launch::Config;
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use std::ffi::OsString;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, Command};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// The only variables a bot inherits. The controller's own hold secrets.
const INHERITED: &[&str] = &[
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTPS_PROXY",
    "https_proxy",
    "NO_PROXY",
    "no_proxy",
];

/// How to launch a bot. No `Debug`: the input may hold a key.
pub(crate) struct Program {
    pub(crate) args: Vec<OsString>,
    pub(crate) envs: Vec<(&'static str, OsString)>,
    /// First line of its standard input.
    pub(crate) input: SecretString,
}

/// Only the public variables of the controller, for any child process.
pub(crate) fn command(config: &Config, dir: &Path) -> Command {
    let mut command = Command::new(&config.program);
    command
        .current_dir(dir)
        .env_clear()
        .envs(
            INHERITED
                .iter()
                .filter_map(|k| Some((k, std::env::var_os(k)?))),
        )
        .kill_on_drop(true);
    command
}

impl Program {
    pub(crate) fn paper(config: &Config, id: &str, launch: &Value) -> Self {
        let mut args: Vec<OsString> = [
            "--mode",
            "paper",
            "--provider",
            "lighter",
            "--auto",
            "--start-paused",
            "--stop-on-eof",
            "--state",
        ]
        .iter()
        .map(Into::into)
        .collect();
        args.push(config.state_file(id).into());
        Self {
            args,
            envs: Vec::new(),
            input: SecretString::new(format!("{launch}\n")),
        }
    }
}

pub(crate) struct Process {
    pub(crate) child: Child,
    /// Closing it asks the bot to save its state and exit.
    stdin: Option<ChildStdin>,
    address: Option<oneshot::Receiver<String>>,
    stderr: JoinHandle<Option<String>>,
    http: reqwest::Client,
    base: String,
}

pub(crate) struct Probe {
    pub(crate) last_loop_ms: Option<i64>,
    pub(crate) entries_allowed: Option<bool>,
    pub(crate) reason: Option<String>,
}

impl Process {
    pub(crate) async fn spawn(config: &Config, id: &str, program: Program) -> Result<Self, String> {
        let dir = config.state_dir.join(id);
        std::fs::create_dir_all(&dir).map_err(|e| format!("create the bot directory: {e}"))?;
        let mut child = command(config, &dir)
            .args(&program.args)
            .args(["--listen", "127.0.0.1:0"])
            .envs(program.envs)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("launch the bot: {e}"))?;
        let (Some(mut stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return Err("launch the bot: missing pipes".into());
        };
        // A bot that exits at once closes the pipe. Its own message explains why.
        let _ = stdin
            .write_all(program.input.expose_secret().as_bytes())
            .await;

        // Both outputs must be drained, or a full pipe would block the bot.
        let (send, address) = oneshot::channel();
        tokio::spawn(async move {
            let mut send = Some(send);
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if send.is_none() {
                    continue;
                }
                let event: Value = serde_json::from_str(&line).unwrap_or_default();
                if let Some(url) = event.get("controller").and_then(Value::as_str) {
                    if let Some(send) = send.take() {
                        let _ = send.send(url.to_owned());
                    }
                }
            }
        });
        let stderr = tokio::spawn(last_line(id.to_owned(), stderr));
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            child,
            stdin: Some(stdin),
            address: Some(address),
            stderr,
            http,
            base: String::new(),
        })
    }

    /// Wait until the bot has restored its state and reached the venue.
    pub(crate) async fn ready(&mut self, limit: Duration) -> Result<(), String> {
        let Some(address) = self.address.take() else {
            return Ok(());
        };
        match timeout(limit, address).await {
            Ok(Ok(url)) => {
                self.base = url;
                Ok(())
            }
            Ok(Err(_)) => Err(self.exit_reason().await),
            Err(_) => Err("the bot did not start in time".into()),
        }
    }

    /// Why the process ended, in its own words when it left any.
    pub(crate) async fn exit_reason(&mut self) -> String {
        let status = match timeout(REQUEST_TIMEOUT, self.child.wait()).await {
            Ok(Ok(status)) => status,
            _ => return "the bot closed its output without exiting".into(),
        };
        match timeout(REQUEST_TIMEOUT, &mut self.stderr).await {
            Ok(Ok(Some(line))) => format!("the bot exited ({status}): {line}"),
            _ => format!("the bot exited ({status})"),
        }
    }

    pub(crate) async fn set_paused(&self, paused: bool) -> Result<(), String> {
        let path = if paused { "stop" } else { "start" };
        self.http
            .post(format!("{}/{path}", self.base))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map(|_| ())
            .map_err(|e| format!("{path} command: {e}"))
    }

    pub(crate) async fn probe(&self) -> Result<Probe, String> {
        let live = self.get("live").await?;
        let health = self.get("health").await?;
        Ok(Probe {
            last_loop_ms: live.get("lastLoopMs").and_then(Value::as_i64),
            entries_allowed: health.get("entriesAllowed").and_then(Value::as_bool),
            reason: health
                .get("pauseReason")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }

    async fn get(&self, path: &str) -> Result<Value, String> {
        let request = self.http.get(format!("{}/{path}", self.base)).send();
        let response = request.await.map_err(|e| e.to_string())?;
        response.json().await.map_err(|e| e.to_string())
    }

    /// Ask for a clean exit, then kill the process if it does not obey. Every
    /// save replaces the state file at once, so killing it loses no more than
    /// the last step.
    pub(crate) async fn stop(mut self, limit: Duration) {
        drop(self.stdin.take());
        if timeout(limit, self.child.wait()).await.is_err() {
            let _ = self.child.kill().await;
        }
    }

    pub(crate) async fn kill(mut self) {
        let _ = self.child.kill().await;
    }
}

/// Log what a process writes on its standard error, and keep the last line as
/// the reason of a bad end.
pub(crate) async fn last_line(id: String, stderr: ChildStderr) -> Option<String> {
    let mut last = None;
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        log(&id, &line);
        // Rust ends a crash with a hint about backtraces.
        if !line.starts_with("note: ") {
            last = Some(line.chars().take(300).collect());
        }
    }
    last
}

/// Logging must not fail the controller when its standard error is closed.
pub(crate) fn log(id: &str, message: &str) {
    let _ = writeln!(std::io::stderr(), "[{id}] {message}");
}
