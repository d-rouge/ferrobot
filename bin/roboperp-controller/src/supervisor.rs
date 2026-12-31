//! Keeps the processes in line with what the users asked for.
use crate::launch::{Config, Gate, Reading};
use crate::process::{log, Process};
use crate::results::Ledger;
use crate::settings::{start_event, Settings};
use crate::store::{Bot, Desired, Store};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{watch, Mutex};
use tokio::task::JoinHandle;
use tokio::time::{interval, sleep, Instant, MissedTickBehavior};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum State {
    Starting,
    Running,
    /// No new entries. The bot still manages an open position.
    Paused,
    /// Waiting before the next attempt. `last_error` says why.
    Restarting,
    Stopping,
    Stopped,
    /// The controller gave up. Only the user can start the bot again.
    Failed,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Status {
    state: State,
    /// Whether a new entry could be opened now, and what prevents it.
    entries_allowed: Option<bool>,
    entries_blocked_by: Option<String>,
    started_at: Option<DateTime<Utc>>,
    /// Last time the bot was seen working. It ages when the bot is stuck.
    last_seen_at: Option<DateTime<Utc>>,
    restarts: u32,
    last_error: Option<String>,
}

impl Status {
    fn new(state: State, last_error: Option<String>) -> Self {
        Self {
            state,
            entries_allowed: None,
            entries_blocked_by: None,
            started_at: None,
            last_seen_at: None,
            restarts: 0,
            last_error,
        }
    }
}

/// What the panel sees.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct View {
    bot_id: String,
    revision: i64,
    settings: Settings,
    desired: Desired,
    #[serde(flatten)]
    status: Status,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Start {
    pub revision: i64,
    pub settings: Settings,
}

#[derive(Debug)]
pub enum Refusal {
    /// Also returned for a bot of another owner.
    NotFound,
    NoTrade,
    Invalid(String),
    Page(String),
    /// Above what the venue allows on this market, which is given here.
    Leverage(u64),
    Conflict(&'static str, &'static str),
    Venue(String),
    Database(sqlx::Error),
    /// The saved ledger cannot be read, so no result is invented.
    Ledger(String),
}

impl From<sqlx::Error> for Refusal {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

type Result<T> = std::result::Result<T, Refusal>;

struct Handle {
    desired: watch::Sender<Desired>,
    status: watch::Receiver<Status>,
    task: JoinHandle<()>,
}

impl Handle {
    fn active(&self) -> bool {
        !matches!(self.status.borrow().state, State::Stopped | State::Failed)
    }
}

pub struct Supervisor {
    config: Config,
    store: Store,
    gate: Gate,
    /// Held during a whole command, so commands never interleave.
    bots: Mutex<HashMap<String, Handle>>,
}

enum End {
    Requested,
    Failed(String),
}

impl Supervisor {
    pub fn new(config: Config, store: Store) -> Arc<Self> {
        Arc::new(Self {
            config,
            store,
            gate: Gate::default(),
            bots: Mutex::default(),
        })
    }

    /// Bring back the bots that were active before the controller stopped.
    pub async fn restore(self: &Arc<Self>) -> Result<usize> {
        let mut bots = self.bots.lock().await;
        let active = self.store.active().await?;
        let count = active.len();
        for bot in active {
            bots.insert(bot.id.clone(), self.supervise(bot));
        }
        Ok(count)
    }

    /// Stop every process and keep what the users asked for.
    pub async fn shutdown(&self) {
        let handles: Vec<_> = self.bots.lock().await.drain().collect();
        for (_, handle) in &handles {
            handle.desired.send_replace(Desired::Stopped);
        }
        for (_, handle) in handles {
            let _ = handle.task.await;
        }
    }

    pub async fn list(&self, owner: &str) -> Result<Vec<View>> {
        let bots = self.bots.lock().await;
        let owned = self.store.owned(owner).await?;
        Ok(owned.into_iter().map(|bot| view(bot, &bots)).collect())
    }

    pub async fn get(&self, owner: &str, id: &str) -> Result<View> {
        let bots = self.bots.lock().await;
        Ok(view(self.owned(owner, id).await?, &bots))
    }

    /// Results come from the file the bot saves, so they are the same while it
    /// runs, when it is stopped and after a restart.
    pub async fn ledger(&self, owner: &str, id: &str) -> Result<Ledger> {
        let bot = self.owned(owner, id).await?;
        let path = self.config.state_file(id);
        tokio::task::spawn_blocking(move || Ledger::read(&path, bot.settings.capital_usd))
            .await
            .map_err(|error| Refusal::Ledger(error.to_string()))?
            .map_err(Refusal::Ledger)
    }

    pub(crate) async fn markets(&self) -> Result<Reading> {
        self.config.catalog.markets().await.map_err(Refusal::Venue)
    }

    async fn owned(&self, owner: &str, id: &str) -> Result<Bot> {
        let bot = self.store.bot(id).await?;
        bot.filter(|bot| bot.owner == owner)
            .ok_or(Refusal::NotFound)
    }

    /// Start a bot, or do nothing if this revision is already active.
    pub async fn start(self: &Arc<Self>, owner: &str, id: &str, start: Start) -> Result<View> {
        let Start { revision, settings } = start;
        if revision <= 0 {
            return Err(Refusal::Invalid("revision must be positive".into()));
        }
        let market = self.config.catalog.find(&settings.market).await;
        let mut bots = self.bots.lock().await;
        let known = self.store.bot(id).await?;
        if let Some(known) = known {
            if known.owner != owner {
                return Err(Refusal::NotFound);
            }
            if revision < known.revision {
                return Err(Refusal::Conflict(
                    "stale_revision",
                    "a newer revision of this bot was already started",
                ));
            }
            if bots.get(id).is_some_and(Handle::active) {
                if known.desired == Desired::Stopped {
                    return Err(Refusal::Conflict(
                        "bot_stopping",
                        "the bot is still stopping, try again in a few seconds",
                    ));
                }
                if known.revision == revision && known.settings == settings {
                    return Ok(view(known, &bots));
                }
                return Err(Refusal::Conflict(
                    "bot_active",
                    "stop the bot before starting it with other settings",
                ));
            }
            // The saved ledger would silently keep the original values.
            if known.settings.market != settings.market
                || known.settings.capital_usd != settings.capital_usd
            {
                return Err(Refusal::Conflict(
                    "ledger_conflict",
                    "market and capital cannot change after the first start, create another bot",
                ));
            }
        }
        if bots.values().filter(|bot| bot.active()).count() >= self.config.max_lighter_bots {
            return Err(Refusal::Conflict(
                "connection_limit",
                "the controller reached its limit of connections to Lighter",
            ));
        }
        let market = market.map_err(Refusal::Venue)?.ok_or_else(|| {
            Refusal::Invalid(format!("Lighter has no active market {}", settings.market))
        })?;
        let max_leverage = market.pair.max_leverage;
        if u64::from(settings.risk.leverage) > max_leverage {
            return Err(Refusal::Leverage(max_leverage));
        }
        let launch = start_event(id, &settings, &market).map_err(Refusal::Invalid)?;
        let bot = Bot {
            id: id.to_owned(),
            owner: owner.to_owned(),
            revision,
            settings,
            launch,
            desired: Desired::Running,
            failure: None,
        };
        // It may still be saving the failure that this start clears.
        if let Some(ended) = bots.remove(id) {
            ended.task.abort();
            let _ = ended.task.await;
        }
        if !self.store.save(&bot).await? {
            return Err(Refusal::NotFound);
        }
        bots.insert(bot.id.clone(), self.supervise(bot.clone()));
        Ok(view(bot, &bots))
    }

    pub async fn set_paused(&self, owner: &str, id: &str, paused: bool) -> Result<View> {
        let bots = self.bots.lock().await;
        let mut bot = self.owned(owner, id).await?;
        let handle = bots
            .get(id)
            .filter(|handle| handle.active() && bot.desired != Desired::Stopped)
            .ok_or(Refusal::Conflict("bot_stopped", "the bot is not active"))?;
        bot.desired = if paused {
            Desired::Paused
        } else {
            Desired::Running
        };
        // Saved first, so a restart at any point applies it again.
        self.store.set_desired(id, bot.desired).await?;
        handle.desired.send_replace(bot.desired);
        Ok(view(bot, &bots))
    }

    /// End the process. An open simulated position stays in the saved state.
    pub async fn stop(&self, owner: &str, id: &str) -> Result<View> {
        let mut bots = self.bots.lock().await;
        let mut bot = self.owned(owner, id).await?;
        self.store.set_desired(id, Desired::Stopped).await?;
        bot.desired = Desired::Stopped;
        bot.failure = None;
        if let Some(handle) = bots.get(id) {
            if handle.active() {
                handle.desired.send_replace(Desired::Stopped);
            } else if let Some(ended) = bots.remove(id) {
                ended.task.abort();
            }
        }
        Ok(view(bot, &bots))
    }

    fn supervise(self: &Arc<Self>, bot: Bot) -> Handle {
        let (desired, commands) = watch::channel(bot.desired);
        let (publish, status) = watch::channel(Status::new(State::Starting, None));
        let task = tokio::spawn(self.clone().keep_running(bot, commands, publish));
        Handle {
            desired,
            status,
            task,
        }
    }

    async fn keep_running(
        self: Arc<Self>,
        bot: Bot,
        mut desired: watch::Receiver<Desired>,
        status: watch::Sender<Status>,
    ) {
        let timing = &self.config.timing;
        let mut failures = 0;
        loop {
            tokio::select! {
                () = stop_requested(&mut desired) => break,
                () = self.gate.turn(timing.launch_gap) => {}
            }
            let launched = Instant::now();
            status.send_modify(|status| {
                status.state = State::Starting;
                status.started_at = Some(Utc::now());
            });
            let reason = match self.run_once(&bot, &mut desired, &status).await {
                End::Requested => break,
                End::Failed(reason) => reason,
            };
            if launched.elapsed() >= timing.stable {
                failures = 0;
            }
            failures += 1;
            log(&bot.id, &format!("failure {failures}: {reason}"));
            status.send_modify(|status| {
                status.entries_allowed = None;
                status.entries_blocked_by = None;
                status.last_error = Some(reason.clone());
            });
            if failures >= timing.max_failures {
                status.send_modify(|status| status.state = State::Failed);
                log(&bot.id, "giving up until the user starts it again");
                while let Err(error) = self.store.set_failure(&bot.id, &reason).await {
                    log(&bot.id, &format!("could not save the failure: {error}"));
                    sleep(timing.longest_retry).await;
                }
                return;
            }
            status.send_modify(|status| {
                status.state = State::Restarting;
                status.restarts += 1;
            });
            tokio::select! {
                () = stop_requested(&mut desired) => break,
                () = sleep(timing.retry_after(failures)) => {}
            }
        }
        status.send_modify(|status| *status = Status::new(State::Stopped, None));
    }

    async fn run_once(
        &self,
        bot: &Bot,
        desired: &mut watch::Receiver<Desired>,
        status: &watch::Sender<Status>,
    ) -> End {
        let mut process = match Process::spawn(&self.config, &bot.id, &bot.launch).await {
            Ok(process) => process,
            Err(error) => return End::Failed(error),
        };
        let end = self.watch(&mut process, desired, status).await;
        match end {
            End::Requested => {
                status.send_modify(|status| status.state = State::Stopping);
                process.stop(self.config.timing.stop).await;
            }
            End::Failed(_) => process.kill().await,
        }
        end
    }

    /// Follow a process until it fails or the user stops it.
    async fn watch(
        &self,
        process: &mut Process,
        desired: &mut watch::Receiver<Desired>,
        status: &watch::Sender<Status>,
    ) -> End {
        let timing = &self.config.timing;
        tokio::select! {
            () = stop_requested(desired) => return End::Requested,
            ready = process.ready(timing.startup) => if let Err(error) = ready {
                return End::Failed(error);
            }
        }
        // `--start-paused`: entries stay blocked until this loop allows them.
        let mut applied = Desired::Paused;
        let mut last_loop = None;
        let mut progress = Instant::now();
        let mut tick = interval(timing.probe);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = process.child.wait() => return End::Failed(process.exit_reason().await),
                changed = desired.changed() => if changed.is_err() {
                    return End::Requested;
                },
                _ = tick.tick() => {}
            }
            let wanted = *desired.borrow_and_update();
            if wanted == Desired::Stopped {
                return End::Requested;
            }
            // A failed command is repeated at the next tick.
            if wanted != applied && process.set_paused(wanted == Desired::Paused).await.is_ok() {
                applied = wanted;
            }
            if let Ok(probe) = process.probe().await {
                if probe.last_loop_ms.is_some() && probe.last_loop_ms != last_loop {
                    last_loop = probe.last_loop_ms;
                    progress = Instant::now();
                    status.send_modify(|status| {
                        status.state = match applied {
                            Desired::Running => State::Running,
                            _ => State::Paused,
                        };
                        status.last_seen_at = Some(Utc::now());
                        status.entries_allowed = probe.entries_allowed;
                        status.entries_blocked_by = probe.reason;
                    });
                }
            }
            if progress.elapsed() >= timing.stall {
                return End::Failed(format!(
                    "the bot was stuck for {} seconds",
                    timing.stall.as_secs()
                ));
            }
        }
    }
}

async fn stop_requested(desired: &mut watch::Receiver<Desired>) {
    // A dropped sender means that the supervisor is gone.
    let _ = desired.wait_for(|wanted| *wanted == Desired::Stopped).await;
}

fn view(bot: Bot, bots: &HashMap<String, Handle>) -> View {
    let status = match bots.get(&bot.id) {
        Some(handle) => {
            let mut status = handle.status.borrow().clone();
            if bot.desired == Desired::Stopped && handle.active() {
                status.state = State::Stopping;
            }
            status
        }
        None if bot.failure.is_some() => Status::new(State::Failed, bot.failure),
        None => Status::new(State::Stopped, None),
    };
    View {
        bot_id: bot.id,
        revision: bot.revision,
        settings: bot.settings,
        desired: bot.desired,
        status,
    }
}
