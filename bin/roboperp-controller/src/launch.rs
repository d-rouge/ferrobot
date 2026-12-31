//! Launch policy and limits shared by every bot.
use chrono::{DateTime, Utc};
use lighter::{Network, Perpetual};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::{sleep_until, Instant};

pub struct Timing {
    /// Pause between two launches. Each one costs the venue about five REST
    /// requests, and Lighter allows 60 per minute from one address.
    pub launch_gap: Duration,
    /// From the launch to the first answer, which includes venue requests.
    pub startup: Duration,
    pub probe: Duration,
    /// A bot whose loop made no progress for this long is stuck.
    pub stall: Duration,
    /// Time to save the state and exit before the process is killed.
    pub stop: Duration,
    pub first_retry: Duration,
    pub longest_retry: Duration,
    /// Failures in a row before the controller gives up.
    pub max_failures: u32,
    /// Running this long forgets the earlier failures.
    pub stable: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            launch_gap: Duration::from_secs(6),
            startup: Duration::from_secs(60),
            probe: Duration::from_secs(5),
            stall: Duration::from_secs(30),
            stop: Duration::from_secs(20),
            first_retry: Duration::from_secs(5),
            longest_retry: Duration::from_secs(300),
            max_failures: 8,
            stable: Duration::from_secs(600),
        }
    }
}

impl Timing {
    pub(crate) fn retry_after(&self, failures: u32) -> Duration {
        let factor = 2_u32.saturating_pow(failures.saturating_sub(1).min(16));
        self.first_retry
            .saturating_mul(factor)
            .min(self.longest_retry)
    }
}

pub struct Config {
    /// The `roboperp-bot` executable.
    pub program: PathBuf,
    /// Holds one directory per bot with its paper state.
    pub state_dir: PathBuf,
    /// Every paper bot keeps one WebSocket open to Lighter.
    pub max_lighter_bots: usize,
    pub timing: Timing,
    pub catalog: Catalog,
}

impl Config {
    /// Where a bot saves its ledger. The bot replaces the file at every save.
    pub(crate) fn state_file(&self, id: &str) -> PathBuf {
        self.state_dir.join(id).join("state.json")
    }
}

/// Where the list of markets comes from.
pub enum Source {
    Lighter,
    Fixed(Vec<Perpetual>),
}

impl Source {
    async fn read(&self) -> Result<Vec<Perpetual>, String> {
        match self {
            Self::Fixed(markets) => Ok(markets.clone()),
            // Public prices only. Paper orders never leave the bot.
            Self::Lighter => {
                let markets = Network::Mainnet.markets().await;
                markets.map_err(|error| error.message().to_owned())
            }
        }
    }
}

/// How long a reading is used again. The venue limits requests per address.
const MARKETS_MAX_AGE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) struct Reading {
    pub(crate) read_at: DateTime<Utc>,
    pub(crate) markets: Arc<Vec<Perpetual>>,
    expires: Instant,
}

/// Markets a bot can trade, as the venue lists them.
pub struct Catalog {
    source: Source,
    last: Mutex<Option<Reading>>,
}

impl Catalog {
    pub fn new(source: Source) -> Self {
        Self {
            source,
            last: Mutex::default(),
        }
    }

    /// A recent reading, or an error. An old reading is never passed off as new.
    pub(crate) async fn markets(&self) -> Result<Reading, String> {
        let mut last = self.last.lock().await;
        if let Some(reading) = last.as_ref().filter(|r| r.expires > Instant::now()) {
            return Ok(reading.clone());
        }
        let reading = Reading {
            markets: Arc::new(self.source.read().await?),
            read_at: Utc::now(),
            expires: Instant::now() + MARKETS_MAX_AGE,
        };
        *last = Some(reading.clone());
        Ok(reading)
    }

    pub(crate) async fn find(&self, base: &str) -> Result<Option<Perpetual>, String> {
        let reading = self.markets().await?;
        Ok(reading
            .markets
            .iter()
            .find(|m| m.pair.base == base)
            .cloned())
    }
}

/// Spaces launches so that many bots do not reach the venue together.
#[derive(Default)]
pub(crate) struct Gate(Mutex<Option<Instant>>);

impl Gate {
    pub(crate) async fn turn(&self, gap: Duration) {
        let mut next = self.0.lock().await;
        if let Some(at) = *next {
            sleep_until(at).await;
        }
        *next = Some(Instant::now() + gap);
    }
}
