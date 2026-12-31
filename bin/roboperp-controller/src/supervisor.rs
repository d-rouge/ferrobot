//! Keeps the processes in line with what the users asked for.
use crate::accounts::{Account, ApiKey, NewAccount, NewKey};
use crate::audits::{self, Attempts, Audit};
use crate::exchange::Exchange;
use crate::launch::{Config, Gate, Listed, Reading};
use crate::process::{log, Process, Program};
use crate::results::Ledger;
use crate::settings::{exchange_config, start_event, BotMode, ExchangeAccess, Settings};
use crate::store::{Binding, Bot, Desired, SaveError, Store};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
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
    /// A wrong value in a request about accounts and keys.
    Bad(&'static str, &'static str),
    /// An account or a key that this owner does not have.
    Missing(&'static str, &'static str),
    /// Real money is off by decision, not by configuration.
    Mainnet,
    Internal(String),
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

const KEY_IN_USE: Refusal = Refusal::Conflict("key_in_use", "an active bot uses this key");
const MARKET_IN_USE: Refusal = Refusal::Conflict(
    "market_in_use",
    "another bot trades this market with the same account",
);

impl From<SaveError> for Refusal {
    fn from(error: SaveError) -> Self {
        match error {
            SaveError::OtherOwner => Self::NotFound,
            SaveError::KeyInUse => KEY_IN_USE,
            SaveError::MarketInUse => MARKET_IN_USE,
            SaveError::KeyRemoved => Self::Missing("key_not_found", "no such key"),
            SaveError::Database(error) => Self::Database(error),
        }
    }
}

/// How a bot will be launched, once its settings are accepted.
struct Plan {
    launch: Value,
    exchange: Option<Binding>,
}

struct Handle {
    exchange: Option<Binding>,
    desired: watch::Sender<Desired>,
    status: watch::Receiver<Status>,
    task: JoinHandle<()>,
}

impl Handle {
    fn active(&self) -> bool {
        !matches!(self.status.borrow().state, State::Stopped | State::Failed)
    }

    fn uses_key(&self, key: &str) -> bool {
        let binding = self.exchange.as_ref();
        self.active() && binding.is_some_and(|b| b.key_id.as_deref() == Some(key))
    }

    fn trades(&self, wanted: &Binding) -> bool {
        let binding = self.exchange.as_ref();
        let same = |b: &Binding| b.address == wanted.address && b.market == wanted.market;
        self.active() && binding.is_some_and(same)
    }
}

pub struct Supervisor {
    config: Config,
    store: Store,
    gate: Gate,
    /// Held during a whole command, so commands never interleave.
    bots: Mutex<HashMap<String, Handle>>,
    audits: Mutex<Attempts>,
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
            audits: Mutex::default(),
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

    /// Results come from what the bot saved, so they are the same while it
    /// runs, when it is stopped and after a restart.
    pub async fn ledger(&self, owner: &str, id: &str) -> Result<Ledger> {
        let bot = self.owned(owner, id).await?;
        self.saved_ledger(&bot).await
    }

    async fn saved_ledger(&self, bot: &Bot) -> Result<Ledger> {
        let capital = bot.settings.capital_usd;
        if let Some(binding) = &bot.exchange {
            let saved = self.store.exchange_ledger(&bot.id, binding).await?;
            let (risk, runtime) = saved.unwrap_or_default();
            return Ledger::from_exchange(risk, &runtime, capital).map_err(Refusal::Ledger);
        }
        let path = self.config.state_file(&bot.id);
        tokio::task::spawn_blocking(move || Ledger::read(&path, capital))
            .await
            .map_err(|error| Refusal::Ledger(error.to_string()))?
            .map_err(Refusal::Ledger)
    }

    pub(crate) async fn markets(&self, mode: BotMode) -> Result<Reading> {
        let catalog = match mode {
            BotMode::Paper => &self.config.catalog,
            BotMode::Testnet => &self.exchange()?.catalog,
            BotMode::Mainnet => return Err(Refusal::Mainnet),
        };
        catalog.markets().await.map_err(Refusal::Venue)
    }

    fn exchange(&self) -> Result<&Exchange> {
        self.config.exchange.as_ref().ok_or(Refusal::Conflict(
            "exchange_disabled",
            "the controller has no master key, so it runs paper bots only",
        ))
    }

    pub(crate) fn exchange_enabled(&self) -> bool {
        self.config.exchange.is_some()
    }

    pub(crate) async fn accounts(&self, owner: &str) -> Result<Vec<Account>> {
        self.store.accounts(owner).await
    }

    pub(crate) async fn create_account(&self, owner: &str, new: &NewAccount) -> Result<Account> {
        self.exchange()?;
        self.store.create_account(owner, new).await
    }

    pub(crate) async fn delete_account(&self, owner: &str, account: &str) -> Result<()> {
        self.store.delete_account(owner, account).await
    }

    pub(crate) async fn add_key(&self, owner: &str, account: &str, new: &NewKey) -> Result<ApiKey> {
        self.exchange()?
            .add_key(&self.store, owner, account, new)
            .await
    }

    pub(crate) async fn delete_key(&self, owner: &str, account: &str, key: &str) -> Result<()> {
        let bots = self.bots.lock().await;
        self.store.choose(owner, account, key).await?;
        // A bot that is still stopping needs its key until the end.
        if bots.values().any(|bot| bot.uses_key(key)) {
            return Err(KEY_IN_USE);
        }
        self.store.delete_key(owner, account, key).await
    }

    /// Outcome of the last daily audit, if there is one.
    pub async fn audit(&self, owner: &str, id: &str) -> Result<Option<Audit>> {
        self.owned(owner, id).await?;
        audits::last(&self.config, id).map_err(Refusal::Internal)
    }

    /// Run the daily audits for as long as the controller lives.
    pub async fn audit_daily(&self) {
        let mut tick = interval(Duration::from_secs(300));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Some(day) = audits::due(Utc::now()) {
                if let Err(error) = self.audit_day(day).await {
                    log("controller", &format!("daily audits: {error}"));
                }
            }
        }
    }

    /// Audit a closed day for every bot that still lacks its report.
    pub async fn audit_day(&self, day: NaiveDate) -> std::result::Result<(), sqlx::Error> {
        let Some(exchange) = &self.config.exchange else {
            return Ok(());
        };
        let database = exchange.bot_database();
        let mut attempts = self.audits.lock().await;
        audits::run(&self.config, &self.store, database, day, &mut attempts).await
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
        let plan = self.plan(owner, id, &settings).await;
        let mut bots = self.bots.lock().await;
        let known = self.store.bot(id).await?;
        let first_start = known.is_none();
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
            let account = |settings: &Settings| {
                settings
                    .exchange
                    .as_ref()
                    .map(|access| access.account_id.clone())
            };
            if known.settings.mode != settings.mode
                || known.settings.market != settings.market
                || known.settings.capital_usd != settings.capital_usd
                || account(&known.settings) != account(&settings)
            {
                return Err(Refusal::Conflict(
                    "ledger_conflict",
                    "mode, account, market and capital cannot change after the first start, \
                     create another bot",
                ));
            }
        }
        let Plan { launch, exchange } = plan?;
        self.check_free(&bots, id, exchange.as_ref()).await?;
        // The user looks at a new exchange bot before it can place an order.
        let desired = if exchange.is_some() && first_start {
            Desired::Paused
        } else {
            Desired::Running
        };
        let bot = Bot {
            id: id.to_owned(),
            owner: owner.to_owned(),
            revision,
            settings,
            launch,
            desired,
            failure: None,
            exchange,
        };
        // It may still be saving the failure that this start clears.
        if let Some(ended) = bots.remove(id) {
            ended.task.abort();
            let _ = ended.task.await;
        }
        self.store.save(&bot).await?;
        bots.insert(bot.id.clone(), self.supervise(bot.clone()));
        Ok(view(bot, &bots))
    }

    /// Check the settings with the venue. No lock is held: it may be slow.
    async fn plan(&self, owner: &str, id: &str, settings: &Settings) -> Result<Plan> {
        let invalid = |message: &str| Refusal::Invalid(message.into());
        match (settings.mode, &settings.exchange) {
            (BotMode::Mainnet, _) => Err(Refusal::Mainnet),
            (BotMode::Paper, None) => {
                let market = self.config.catalog.find(&settings.market).await;
                let market = listed(market, settings, "Lighter")?;
                let terms = market.paper.ok_or_else(|| {
                    Refusal::Venue("the catalogue has no terms for this market".into())
                })?;
                Ok(Plan {
                    launch: start_event(id, settings, &terms).map_err(Refusal::Invalid)?,
                    exchange: None,
                })
            }
            (BotMode::Paper, Some(_)) => Err(invalid("exchange is only for testnet bots")),
            (BotMode::Testnet, None) => Err(invalid("a testnet bot needs exchange")),
            (BotMode::Testnet, Some(access)) => {
                self.plan_exchange(owner, id, settings, access).await
            }
        }
    }

    async fn plan_exchange(
        &self,
        owner: &str,
        id: &str,
        settings: &Settings,
        access: &ExchangeAccess,
    ) -> Result<Plan> {
        let exchange = self.exchange()?;
        let ExchangeAccess { account_id, key_id } = access;
        let chosen = self.store.choose(owner, account_id, key_id).await?;
        let market = exchange.catalog.find(&settings.market).await;
        listed(market, settings, "Hyperliquid testnet")?;
        exchange.check_key(&chosen).await?;
        let fee = exchange.taker_fee(&chosen.address).await?;
        Ok(Plan {
            launch: exchange_config(id, settings, fee).map_err(Refusal::Invalid)?,
            exchange: Some(Binding {
                account_id: account_id.clone(),
                key_id: Some(key_id.clone()),
                address: chosen.address,
                market: settings.market.clone(),
            }),
        })
    }

    /// Whether the venue has room for this bot, and nobody else is trading in
    /// its place. The database repeats the checks on the key and the market.
    async fn check_free(
        &self,
        bots: &HashMap<String, Handle>,
        id: &str,
        binding: Option<&Binding>,
    ) -> Result<()> {
        // Failed and stopped bots have left their connection.
        let active = |exchange: bool| {
            let same = |bot: &&Handle| bot.active() && bot.exchange.is_some() == exchange;
            bots.values().filter(same).count()
        };
        let Some(binding) = binding else {
            if active(false) >= self.config.max_lighter_bots {
                return Err(Refusal::Conflict(
                    "connection_limit",
                    "the controller reached its limit of connections to Lighter",
                ));
            }
            return Ok(());
        };
        if active(true) >= self.exchange()?.max_bots {
            return Err(Refusal::Conflict(
                "connection_limit",
                "the controller reached its limit of bots on Hyperliquid",
            ));
        }
        let key = binding.key_id.as_deref().unwrap_or_default();
        if bots.values().any(|bot| bot.uses_key(key)) {
            return Err(KEY_IN_USE);
        }
        if bots.values().any(|bot| bot.trades(binding)) {
            return Err(MARKET_IN_USE);
        }
        // Two bots would both believe that the position is theirs.
        let stopped = self
            .store
            .stopped_on(&binding.address, &binding.market, id)
            .await?;
        for other in stopped {
            if self
                .saved_ledger(&other)
                .await?
                .is_open()
                .map_err(Refusal::Ledger)?
            {
                return Err(Refusal::Conflict(
                    "market_in_use",
                    "a stopped bot still has a position on this market of the same account",
                ));
            }
        }
        Ok(())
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

    /// End the process. An open position stays: a simulated one in the saved
    /// state, a real one on the exchange with its protective orders.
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
        let exchange = bot.exchange.clone();
        let (desired, commands) = watch::channel(bot.desired);
        let (publish, status) = watch::channel(Status::new(State::Starting, None));
        let task = tokio::spawn(self.clone().keep_running(bot, commands, publish));
        Handle {
            exchange,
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
        let policy = timing.policy(bot.exchange.is_some());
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
            if policy.max_failures.is_some_and(|max| failures >= max) {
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
                () = sleep(policy.retry_after(failures)) => {}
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
        let policy = self.config.timing.policy(bot.exchange.is_some());
        let launched = async {
            let program = match (&bot.exchange, &self.config.exchange) {
                (None, _) => Program::paper(&self.config, &bot.id, &bot.launch),
                (Some(_), Some(exchange)) => {
                    exchange.program(&self.config, &self.store, bot).await?
                }
                (Some(_), None) => {
                    return Err("the controller was started without its master key".into())
                }
            };
            Process::spawn(&self.config, &bot.id, program).await
        };
        let mut process = match launched.await {
            Ok(process) => process,
            Err(error) => return End::Failed(error),
        };
        let end = self
            .watch(&mut process, desired, status, policy.stall)
            .await;
        match end {
            End::Requested => {
                status.send_modify(|status| status.state = State::Stopping);
                process.stop(policy.stop).await;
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
        stall: Duration,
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
            if progress.elapsed() >= stall {
                return End::Failed(format!("the bot was stuck for {} seconds", stall.as_secs()));
            }
        }
    }
}

/// The market in the settings, if the venue lists it and allows the leverage.
fn listed(
    market: std::result::Result<Option<Listed>, String>,
    settings: &Settings,
    venue: &str,
) -> Result<Listed> {
    let market = market.map_err(Refusal::Venue)?.ok_or_else(|| {
        Refusal::Invalid(format!("{venue} has no active market {}", settings.market))
    })?;
    if u64::from(settings.risk.leverage) > market.max_leverage {
        return Err(Refusal::Leverage(market.max_leverage));
    }
    Ok(market)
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
