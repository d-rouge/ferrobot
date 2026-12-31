//! Launch policy and limits shared by every bot.
use crate::exchange::Exchange;
use chrono::{DateTime, Utc};
use hyperliquid::PublicApi;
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
    /// For exchange bots. One turn of their loop may wait for several slow
    /// answers, and killing the process would not make the venue faster.
    pub exchange_stall: Duration,
    /// Time to finish an operation with the venue before the process is killed.
    pub exchange_stop: Duration,
    /// An exchange bot may hold a position, so the controller never gives up
    /// and never waits longer than this between two attempts.
    pub exchange_longest_retry: Duration,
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
            exchange_stall: Duration::from_secs(180),
            exchange_stop: Duration::from_secs(45),
            exchange_longest_retry: Duration::from_secs(60),
        }
    }
}

/// The limits that apply to one kind of bot.
pub(crate) struct Policy {
    pub(crate) stall: Duration,
    pub(crate) stop: Duration,
    first_retry: Duration,
    longest_retry: Duration,
    /// `None`: never give up.
    pub(crate) max_failures: Option<u32>,
}

impl Timing {
    pub(crate) fn policy(&self, exchange: bool) -> Policy {
        if exchange {
            Policy {
                stall: self.exchange_stall,
                stop: self.exchange_stop,
                first_retry: self.first_retry,
                longest_retry: self.exchange_longest_retry,
                max_failures: None,
            }
        } else {
            Policy {
                stall: self.stall,
                stop: self.stop,
                first_retry: self.first_retry,
                longest_retry: self.longest_retry,
                max_failures: Some(self.max_failures),
            }
        }
    }
}

impl Policy {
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
    /// Markets of the paper bots.
    pub catalog: Catalog,
    /// Absent when the controller has no master key.
    pub exchange: Option<Exchange>,
}

impl Config {
    /// Where a bot saves its ledger. The bot replaces the file at every save.
    pub(crate) fn state_file(&self, id: &str) -> PathBuf {
        self.state_dir.join(id).join("state.json")
    }
}

/// A market that a bot can trade.
#[derive(Clone)]
pub(crate) struct Listed {
    /// As the user names it, for example `BTC`.
    pub(crate) market: String,
    pub(crate) max_leverage: u64,
    /// Terms that a paper bot simulates. An exchange bot reads its own.
    pub(crate) paper: Option<Perpetual>,
}

impl From<Perpetual> for Listed {
    fn from(perpetual: Perpetual) -> Self {
        Self {
            market: perpetual.pair.base.clone(),
            max_leverage: perpetual.pair.max_leverage,
            paper: Some(perpetual),
        }
    }
}

/// Where the list of markets comes from.
pub enum Source {
    Lighter,
    Hyperliquid(PublicApi),
    Fixed(Vec<Perpetual>),
}

impl Source {
    async fn read(&self) -> Result<Vec<Listed>, String> {
        match self {
            Self::Fixed(markets) => Ok(markets.iter().cloned().map(Listed::from).collect()),
            // Public prices only. Paper orders never leave the bot.
            Self::Lighter => {
                let markets = Network::Mainnet.markets().await;
                let markets = markets.map_err(|error| error.message().to_owned())?;
                Ok(markets.into_iter().map(Listed::from).collect())
            }
            Self::Hyperliquid(api) => {
                let markets = api.perps().await.map_err(|error| error.to_string())?;
                let listed = |market: hyperliquid::PerpListing| Listed {
                    market: market.coin,
                    max_leverage: market.max_leverage,
                    paper: None,
                };
                Ok(markets.into_iter().map(listed).collect())
            }
        }
    }
}

/// How long a reading is used again. The venue limits requests per address.
const MARKETS_MAX_AGE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) struct Reading {
    pub(crate) read_at: DateTime<Utc>,
    pub(crate) markets: Arc<Vec<Listed>>,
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

    pub(crate) async fn find(&self, name: &str) -> Result<Option<Listed>, String> {
        let reading = self.markets().await?;
        Ok(reading.markets.iter().find(|m| m.market == name).cloned())
    }

    /// The terms to simulate on this market.
    pub(crate) async fn terms(&self, name: &str) -> Result<Option<Perpetual>, String> {
        Ok(self.find(name).await?.and_then(|market| market.paper))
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
