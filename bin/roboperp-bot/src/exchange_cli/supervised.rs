//! Launch by `roboperp-controller` (`--supervised`). The configuration and the
//! secrets arrive on the first line of standard input, so that no key is ever
//! in an argument, in the environment or on disk. The end of that input asks
//! the bot to stop, also when the controller is killed.

use super::{Settings, SystemClock};
use hyperliquid::{ConnectionConfig, Endpoints, HyperliquidAdapter};
use roboperp_bot::qualification::Clock;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use std::io::{BufRead, Read};
use std::path::PathBuf;
use telemetry::{Network, PgStore};
use tokio::sync::oneshot;

/// Far above a real launch line. It is also the first allocation, so the line
/// is not copied around while it grows.
const MAX_LAUNCH_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Launch {
    pub(super) config: Settings,
    pub(super) account: String,
    pub(super) secret: SecretString,
    pub(super) database_url: SecretString,
    /// Another address of the testnet API. Absent means the public one.
    #[serde(default)]
    api_url: Option<String>,
    /// Where the bots of this host keep count of their requests, together.
    request_budget: PathBuf,
}

pub(super) type Stopped = oneshot::Receiver<()>;

/// Read the launch line, then watch the input until it ends.
pub(super) fn read() -> Result<(Launch, Stopped), String> {
    let mut line = String::with_capacity(MAX_LAUNCH_BYTES);
    std::io::stdin()
        .lock()
        .take(MAX_LAUNCH_BYTES as u64)
        .read_line(&mut line)
        .map_err(|error| format!("read the launch line: {error}"))?;
    let launch = parse(&SecretString::new(line))?;
    let (ended, stopped) = oneshot::channel();
    // A thread, not a task: a pending read would keep the runtime from closing.
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        let _ = ended.send(());
    });
    Ok((launch, stopped))
}

fn parse(line: &SecretString) -> Result<Launch, String> {
    // A serde message can quote the input, so only its position is reported.
    let launch: Launch = serde_json::from_str(line.expose_secret())
        .map_err(|error| format!("invalid launch line at column {}", error.column()))?;
    if launch.config.network != Network::Testnet {
        return Err("a supervised bot trades on testnet only".into());
    }
    Ok(launch)
}

impl Launch {
    pub(super) fn adapter(&self) -> Result<HyperliquidAdapter, String> {
        let endpoints = match &self.api_url {
            Some(url) => Endpoints::at(url).map_err(|error| error.to_string())?,
            None => Endpoints::testnet(),
        };
        HyperliquidAdapter::testnet_at(
            &self.account,
            self.secret.clone(),
            &self.config.market,
            endpoints,
            ConnectionConfig::sharing_budget(self.request_budget.clone()),
        )
        .map_err(|error| error.to_string())
    }
}

/// The controller owns the settings of its bots, so those of this launch
/// replace the saved ones. The controller never changes market or capital.
pub(super) async fn adopt_settings(
    store: &PgStore,
    bot: &str,
    current: &serde_json::Value,
    configured: &serde_json::Value,
) -> Result<(), String> {
    for field in ["bot_name", "network", "market", "capital"] {
        if current.get(field) != configured.get(field) {
            return Err(format!("{field} cannot change after the first start"));
        }
    }
    let saved = store
        .update_bot_settings_guarded(bot, current, configured, SystemClock.now_ms())
        .await
        .map_err(|error| error.to_string())?;
    if saved {
        Ok(())
    } else {
        Err("exchange settings were updated during startup".into())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn line(change: impl FnOnce(&mut Value)) -> SecretString {
        let mut launch = json!({
            "config": serde_json::from_str::<Value>(include_str!(
                "../../../../deploy/exchange.example.json"
            ))
            .unwrap(),
            "account": "0x0000000000000000000000000000000000000001",
            "secret": "a-fake-key",
            "database_url": "postgres://nobody@127.0.0.1/none",
            "request_budget": "/nonexistent",
        });
        change(&mut launch);
        SecretString::new(launch.to_string())
    }

    #[test]
    fn a_launch_is_testnet_only_and_its_errors_reveal_nothing() {
        assert!(parse(&line(|_| {})).is_ok());
        let refused = |change: fn(&mut Value)| parse(&line(change)).err().unwrap();
        assert!(refused(|v| v["config"]["network"] = json!("mainnet")).contains("testnet only"));
        for change in [
            |v: &mut Value| v["secret"] = json!(["a-fake-key"]),
            |v: &mut Value| v["a-fake-key"] = json!(1),
        ] {
            assert!(!refused(change).contains("a-fake-key"));
        }
    }
}
