//! Hyperliquid process entrypoint. The exchange runtime owns writes and
//! accounting, while closed candles are used only to generate entry signals.

use std::{collections::BTreeMap, env, fs, sync::Arc, time::Duration};

use domain::model::{Candle, Symbol, Timeframe};
use domain::strategy::Readiness;
use domain::Decimal;
use exchange_port::{Fees, Provider};
use hyperliquid::{HyperliquidAdapter, MarketDataState};
use risk_engine::{AccountRiskLimits, RiskConfig, RiskSignal};
use roboperp_bot::controller_http::{spawn_controller_server, ControllerRouter};
use roboperp_bot::exchange_policy::validate_execution_costs;
use roboperp_bot::qualification::{
    maintain_exchange, run_exchange_entry, Clock, ExchangeEntry, QualificationPersistence,
    QualificationScope, RunTracker, LEASE_TTL_MS,
};
use roboperp_bot::strategy_runtime::{
    evaluate_ema_atr, EmaAtrCache, EmaAtrEvaluation, PgStrategyCheckpoints,
    StrategyExecutionSettings,
};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use strategies::{EmaAtrParameters, EmaAtrPullback};
use telemetry::{ExecutionMode, Network, PgStore};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, MissedTickBehavior};

mod supervised;

struct SystemClock;
impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    bot_name: String,
    network: Network,
    market: String,
    capital: Decimal,
    risk: RiskConfig,
    portfolio_limits: AccountRiskLimits,
    strategy: StrategySettings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution: Option<SavedExecution>,
}

#[derive(Clone, Deserialize, Serialize)]
struct SavedExecution {
    mode: ExecutionMode,
}

#[derive(Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StrategySettings {
    entry_timeframe: String,
    trend_timeframe: String,
    fast_period: u32,
    slow_period: u32,
    signal_period: u32,
    atr_period: u32,
    stop_atr_multiple: f64,
    take_profit_r: Option<f64>,
}

impl StrategySettings {
    fn build(&self, market: &str) -> Result<EmaAtrPullback, String> {
        if !self.stop_atr_multiple.is_finite()
            || self.stop_atr_multiple <= 0.0
            || self
                .take_profit_r
                .is_some_and(|ratio| !ratio.is_finite() || ratio <= 0.0)
        {
            return Err("invalid strategy protection settings".into());
        }
        EmaAtrPullback::with_timeframes(
            EmaAtrParameters {
                fast_period: self.fast_period,
                slow_period: self.slow_period,
                signal_period: self.signal_period,
                atr_period: self.atr_period,
            },
            market,
            duration_ms(&self.trend_timeframe)?,
            duration_ms(&self.entry_timeframe)?,
        )
        .map_err(|error| error.to_string())
    }

    fn execution(&self) -> StrategyExecutionSettings {
        StrategyExecutionSettings {
            stop_atr_multiple: self.stop_atr_multiple,
            target_r_multiple: self.take_profit_r,
            ..StrategyExecutionSettings::default()
        }
    }
}

fn duration_ms(timeframe: &str) -> Result<i64, String> {
    let (value, factor) = if let Some(value) = timeframe.strip_suffix('m') {
        (value, 60_000)
    } else if let Some(value) = timeframe.strip_suffix('h') {
        (value, 3_600_000)
    } else if let Some(value) = timeframe.strip_suffix('d') {
        (value, 86_400_000)
    } else {
        return Err("unsupported strategy timeframe".into());
    };
    value
        .parse::<i64>()
        .ok()
        .filter(|value| *value > 0)
        .and_then(|value| value.checked_mul(factor))
        .ok_or_else(|| "invalid strategy timeframe".into())
}

/// As many as the strategy looks at.
const HISTORY_BARS: u64 = 500;

struct CandleFeed {
    rx: mpsc::Receiver<Candle>,
    state: watch::Receiver<MarketDataState>,
    history: BTreeMap<i64, strategies::Candle>,
    interval_ms: i64,
}

impl CandleFeed {
    async fn subscribe(
        adapter: &HyperliquidAdapter,
        symbol: &Symbol,
        timeframe: &str,
    ) -> Result<Self, String> {
        let (rx, state) = adapter
            .subscribe_candles_with_state(symbol, Timeframe(timeframe.into()))
            .await
            .map_err(|error| error.to_string())?;
        let mut feed = Self {
            rx,
            state,
            history: BTreeMap::new(),
            interval_ms: duration_ms(timeframe)?,
        };
        // Without it every restart would wait for the slowest average to fill
        // up from live candles, which takes hours or days.
        let history = adapter
            .closed_candles(symbol, &Timeframe(timeframe.into()), HISTORY_BARS)
            .await
            .map_err(|error| format!("candle history: {error}"))?;
        for candle in history {
            feed.insert(candle, None)?;
        }
        Ok(feed)
    }

    fn is_live(&self) -> bool {
        !self.rx.is_closed() && *self.state.borrow() == MarketDataState::Live
    }

    fn latest_closed(&self, now: i64) -> Option<i64> {
        self.history
            .range(..=now)
            .next_back()
            .map(|(&close, _)| close)
    }

    fn insert(
        &mut self,
        candle: Candle,
        audit: Option<&roboperp_bot::recorder::Recorder>,
    ) -> Result<(), String> {
        let open_time =
            i64::try_from(candle.open_time.0).map_err(|_| "invalid exchange candle time")?;
        let venue_close =
            i64::try_from(candle.close_time.0).map_err(|_| "invalid exchange candle time")?;
        let close_time = open_time
            .checked_add(self.interval_ms)
            .ok_or("invalid exchange candle time")?;
        if venue_close != close_time && venue_close.checked_add(1) != Some(close_time) {
            return Err("invalid exchange candle duration".into());
        }
        if let Some(audit) = audit {
            audit.exchange_candle(
                &candle,
                u64::try_from(close_time).map_err(|_| "invalid exchange close")?,
            );
        }
        self.history.insert(
            close_time,
            strategies::Candle {
                open_time,
                close_time,
                open: candle.open.as_f64(),
                high: candle.high.as_f64(),
                low: candle.low.as_f64(),
                close: candle.close.as_f64(),
                volume: Some(candle.volume.as_f64()),
            },
        );
        if self.history.len() as u64 > HISTORY_BARS {
            self.history.pop_first();
        }
        Ok(())
    }
}

/// Settings currently requested through the controller. Runtime risk edits
/// are re-checked against the venue fees observed at startup and the adapter
/// slippage band, so a lowered `fee_bps` cannot undersize the stop risk.
fn active_settings(
    router: &ControllerRouter,
    bootstrap: &Settings,
    adapter_slippage_bps: f64,
    venue_fees: Fees,
) -> Result<Settings, String> {
    let settings: Settings =
        serde_json::from_value(router.settings()).map_err(|error| error.to_string())?;
    if settings.bot_name != bootstrap.bot_name
        || settings.market != bootstrap.market
        || settings.network != bootstrap.network
        || settings.capital != bootstrap.capital
        || settings.strategy.entry_timeframe != bootstrap.strategy.entry_timeframe
        || settings.strategy.trend_timeframe != bootstrap.strategy.trend_timeframe
        || settings
            .execution
            .as_ref()
            .is_some_and(|execution| execution.mode != ExecutionMode::Exchange)
    {
        return Err(
            "settings change requires a flat, explicitly reconfigured exchange scope".into(),
        );
    }
    validate_execution_costs(&settings.risk, adapter_slippage_bps, venue_fees)?;
    Ok(settings)
}

fn merge_missing_settings(stored: &mut Value, defaults: &Value) {
    if let (Some(stored), Some(defaults)) = (stored.as_object_mut(), defaults.as_object()) {
        for (field, default) in defaults {
            let value = stored.entry(field).or_insert_with(|| default.clone());
            merge_missing_settings(value, default);
        }
    }
}

async fn signal_for(
    entry: &CandleFeed,
    trend: &CandleFeed,
    settings: &Settings,
    last_evaluated: Option<i64>,
    now: i64,
    store: &PgStrategyCheckpoints<'_, SystemClock>,
    cache: &mut EmaAtrCache,
) -> Result<Option<(i64, EmaAtrEvaluation)>, String> {
    if !entry.is_live() || !trend.is_live() {
        return Ok(None);
    }
    let Some(close) = entry.latest_closed(now) else {
        return Ok(None);
    };
    if last_evaluated.is_some_and(|previous| close <= previous) {
        return Ok(None);
    }
    let strategy = settings.strategy.build(&settings.market)?;
    if now - close >= strategy.entry_duration_ms() {
        return Ok(None);
    }
    let entry: Vec<_> = entry
        .history
        .range(..=close)
        .map(|(_, candle)| *candle)
        .collect();
    let trend: Vec<_> = trend
        .history
        .range(..=close)
        .map(|(_, candle)| *candle)
        .collect();
    evaluate_ema_atr(
        &strategy,
        settings.strategy.execution(),
        &trend,
        &entry,
        now,
        store,
        cache,
    )
    .await
    .map(|evaluation| Some((close, evaluation)))
    .map_err(|error| error.0)
}

/// A review reads the venue, whose request limit counts every bot of the host.
/// The entry gate needs a review of the last 15 seconds.
const IDLE_REVIEW: Duration = Duration::from_secs(10);
/// The stop of an open position rests on the venue between two reviews, but
/// after 15 seconds the bot counts as offline.
const POSITION_REVIEW: Duration = Duration::from_secs(12);
/// With this much of the request budget left, a position is reviewed more often.
const SPARE_BUDGET: f64 = 0.5;
/// What an entry spends with its protection and checks, rounded up. It starts
/// only when all of it is there: a quote would not survive a wait halfway.
const ENTRY_BUDGET: f64 = 300.0;
const MIN_REVIEW: Duration = Duration::from_secs(5);

/// When the venue must be read again.
struct Pace {
    last: Instant,
    settled: bool,
    candle: Option<i64>,
    paused: bool,
}

impl Pace {
    fn new() -> Self {
        Self {
            last: Instant::now(),
            settled: false,
            candle: None,
            paused: true,
        }
    }

    fn start(&mut self, candle: Option<i64>, paused: bool) {
        self.last = Instant::now();
        self.candle = candle;
        self.paused = paused;
    }

    fn due(
        &self,
        position_open: bool,
        candle: Option<i64>,
        paused: bool,
        budget: impl FnOnce() -> f64,
    ) -> bool {
        let elapsed = self.last.elapsed();
        // A new closed candle can bring a signal, and a command of the operator
        // must show at once.
        if self.candle != candle || self.paused != paused {
            return true;
        }
        if !self.settled {
            return elapsed >= MIN_REVIEW;
        }
        if position_open {
            elapsed >= POSITION_REVIEW || (elapsed >= MIN_REVIEW && budget() >= SPARE_BUDGET)
        } else {
            elapsed >= IDLE_REVIEW
        }
    }
}

/// Venue clock-skew evidence for operators: latest `venue - local` estimate,
/// the configured tolerance, whether the latest observation exceeded it and
/// how many observations have exceeded it since start.
fn clock_skew_status(adapter: &HyperliquidAdapter) -> Value {
    json!({
        "skewMs": adapter.clock_skew_ms(),
        "maxMs": adapter.max_clock_skew_ms(),
        "alarm": adapter.clock_skew_alarm(),
        "alarmCount": adapter.clock_skew_alarm_count(),
    })
}

// The store merges individual runtime fields. Explicitly replace the previous owner's
// live and readiness evidence even when no new snapshot could be built.
fn reconciliation_pending(now: i64) -> Value {
    let reason = "exchange_reconciliation_pending";
    json!({
        "asOf": now,
        "entriesAllowed": false,
        "pauseReason": reason,
        "live": {"online": false, "lastHeartbeatMs": null, "lease": null},
        "readiness": {"state": "not_ready", "reason": reason},
        "health": {"ready": false, "state": "NOT_READY", "reason": reason,
                   "online": false, "verifiedExposure": null}
    })
}

async fn publish(
    store: &PgStore,
    controller: &ControllerRouter,
    bot: &str,
    mut status: Value,
    now: i64,
) -> Result<(), String> {
    if let Some(portfolio) = store
        .load_bot_document(bot)
        .await
        .map_err(|error| error.to_string())?
        .and_then(|bot| bot.get("runtime")?.get("portfolio").cloned())
    {
        if let Some(fields) = status.as_object_mut() {
            fields.insert("lastPortfolioDecision".into(), portfolio.clone());
        }
        controller.update_portfolio(portfolio);
    }
    controller.update_effective_state(status.clone());
    store
        .publish_runtime_state(bot, &status, now)
        .await
        .map_err(|error| error.to_string())
}

async fn serve_exchange(
    adapter: &HyperliquidAdapter,
    store: &PgStore,
    scope: &mut QualificationScope<'_>,
    settings: &Settings,
    controller: &ControllerRouter,
    venue_fees: Fees,
    supervisor: Option<supervised::Stopped>,
) -> Result<(), String> {
    let symbol = Symbol::from(scope.market);
    let mut entry =
        CandleFeed::subscribe(adapter, &symbol, &settings.strategy.entry_timeframe).await?;
    let mut trend =
        CandleFeed::subscribe(adapter, &symbol, &settings.strategy.trend_timeframe).await?;
    let mut book = adapter
        .subscribe_book_updates()
        .map_err(|error| error.to_string())?;
    let mut watchdog = tokio::time::interval(Duration::from_secs(2));
    watchdog.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut pace = Pace::new();
    let mut connection_sample = None;
    let mut last_evaluated = None;
    let mut waiting: Option<(StrategySettings, RiskSignal)> = None;
    let mut strategy_cache = EmaAtrCache::default();
    strategy_cache.set_audit(scope.audit.clone());
    let mut position_open = false;
    let mut last_error = None;
    let clock = SystemClock;
    let shutdown = async {
        let released = async {
            match supervisor {
                // An error means that the watching thread is gone: stop as well.
                Some(ended) => drop(ended.await),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            () = released => Ok(()),
        }
    };
    tokio::pin!(shutdown);
    loop {
        let review = tokio::select! {
            result = &mut shutdown => {
                result.map_err(|error| error.to_string())?;
                let checkpoints = PgStrategyCheckpoints {
                    store, lease_id: &scope.scope_id(), owner: scope.owner, epoch: scope.epoch, clock: &clock,
                };
                strategy_cache.shutdown(&checkpoints).await.map_err(|error| error.0)?;
                return Ok(());
            }
            _ = watchdog.tick() => {
                if entry.rx.is_closed() {
                    entry = CandleFeed::subscribe(adapter, &symbol, &settings.strategy.entry_timeframe).await?;
                }
                if trend.rx.is_closed() {
                    trend = CandleFeed::subscribe(adapter, &symbol, &settings.strategy.trend_timeframe).await?;
                }
                let now = clock.now_ms();
                pace.due(position_open, entry.latest_closed(now), controller.operator_paused(), || {
                    adapter.connection().request_budget()
                })
            }
            update = book.changed() => {
                if update.is_err() {
                    book = adapter.subscribe_book_updates().map_err(|error| error.to_string())?;
                }
                // Price moves matter to an open position, as far as the budget allows.
                position_open
                    && pace.last.elapsed() >= MIN_REVIEW
                    && adapter.connection().request_budget() >= SPARE_BUDGET
            }
            candle = entry.rx.recv(), if !entry.rx.is_closed() || !entry.rx.is_empty() => {
                if let Some(candle) = candle {
                    if let Err(error) = entry.insert(candle,scope.audit.as_ref()) {
                        eprintln!("exchange entry candle rejected: {error}");
                    }
                }
                false
            }
            candle = trend.rx.recv(), if !trend.rx.is_closed() || !trend.rx.is_empty() => {
                if let Some(candle) = candle {
                    if let Err(error) = trend.insert(candle,scope.audit.as_ref()) {
                        eprintln!("exchange trend candle rejected: {error}");
                    }
                }
                false
            }
        };
        controller.record_loop(clock.now_ms());
        let active = match active_settings(controller, settings, adapter.slippage_bps(), venue_fees)
        {
            Ok(active) => active,
            Err(error) => {
                controller.restore_operator_pause(true);
                if last_error.as_ref() != Some(&error) {
                    eprintln!("exchange settings rejected: {error}");
                }
                settings.clone()
            }
        };
        if !review {
            continue;
        }
        let now = clock.now_ms();
        let paused = controller.operator_paused();
        pace.start(entry.latest_closed(now), paused);
        let scope_id = scope.scope_id();
        if matches!(
            store
                .renew_lease(&scope_id, scope.owner, scope.epoch, LEASE_TTL_MS, now)
                .await,
            Ok(false)
        ) {
            if let Ok(lease) = store
                .acquire_lease(&scope_id, scope.owner, LEASE_TTL_MS, now)
                .await
            {
                scope.epoch = lease.epoch;
            }
        }
        let status = match maintain_exchange(
            adapter,
            store,
            &clock,
            scope,
            &active.risk,
            active.capital,
            paused,
        )
        .await
        {
            Ok(status) => {
                last_error = None;
                pace.settled = true;
                status
            }
            Err(error) => {
                if last_error.as_ref() != Some(&error) {
                    eprintln!("exchange reconciliation pending: {error}");
                }
                last_error = Some(error);
                pace.settled = false;
                reconciliation_pending(clock.now_ms())
            }
        };
        if let Some(quantity) = status
            .pointer("/health/verifiedExposure/snapshot/venue_size")
            .and_then(Value::as_f64)
        {
            position_open = quantity != 0.0;
        }
        let mut status = status;
        if controller.audit_blocked() {
            if let Some(fields) = status.as_object_mut() {
                fields.insert("entriesAllowed".into(), json!(false));
                fields.insert(
                    "readiness".into(),
                    json!({
                        "state": "not_ready", "reason": roboperp_bot::recorder::UNAVAILABLE
                    }),
                );
                fields.insert(
                    "pauseReason".into(),
                    json!(roboperp_bot::recorder::UNAVAILABLE),
                );
            }
            if let Some(health) = status
                .get_mut("health")
                .and_then(serde_json::Value::as_object_mut)
            {
                health.insert("ready".into(), json!(false));
                health.insert("state".into(), json!("NOT_READY"));
                health.insert("reason".into(), json!(roboperp_bot::recorder::UNAVAILABLE));
            }
        }
        let snapshot = adapter.connection().health().snapshot(clock.now_ms());
        if let Some(rec) = &scope.audit {
            rec.connection_sample(adapter, snapshot, &mut connection_sample);
        }
        if let Some(fields) = status.as_object_mut() {
            fields.insert("connectionHealth".into(), json!(snapshot));
            fields.insert("clockSkew".into(), clock_skew_status(adapter));
        }
        publish(store, controller, scope.bot, status, now).await?;
        // Also while entries are blocked: the first evaluation works through the
        // whole history, too long a wait once a signal is there.
        if position_open {
            waiting = None;
        } else {
            let checkpoints = PgStrategyCheckpoints {
                store,
                lease_id: &scope_id,
                owner: scope.owner,
                epoch: scope.epoch,
                clock: &clock,
            };
            match signal_for(
                &entry,
                &trend,
                &active,
                last_evaluated,
                now,
                &checkpoints,
                &mut strategy_cache,
            )
            .await
            {
                Ok(Some((close, evaluation))) => {
                    if evaluation.readiness == Readiness::Ready {
                        last_evaluated = Some(close);
                    }
                    waiting = evaluation
                        .signal
                        .map(|signal| (active.strategy.clone(), signal));
                }
                Ok(None) => {}
                Err(error) => eprintln!("exchange strategy pending: {error}"),
            }
            // A signal found while entries are blocked waits for them, until its
            // candle is no longer the last one or the strategy changes.
            waiting = waiting.filter(|(strategy, signal)| {
                *strategy == active.strategy
                    && clock.now_ms() - signal.candle_close_time < signal.entry_interval_ms
            });
            if waiting.is_some()
                && controller.entries_allowed_at(clock.now_ms())
                && adapter.connection().reserve_budget(ENTRY_BUDGET)
            {
                if let Some((_, signal)) = waiting.take() {
                    let mut tracker = RunTracker::default();
                    let entry = ExchangeEntry {
                        signal: &signal,
                        config: &active.risk,
                        capital: active.capital,
                        portfolio_limits: active.portfolio_limits,
                        entries_paused: !controller.entries_allowed_at(clock.now_ms()),
                        operator_paused: Some(&|| !controller.entries_allowed_at(clock.now_ms())),
                    };
                    if let Err(error) =
                        run_exchange_entry(adapter, store, &clock, scope, &mut tracker, &entry)
                            .await
                    {
                        eprintln!("exchange entry cycle: {error}");
                    }
                    pace.settled = false;
                }
                adapter.connection().release_budget();
            }
        }
    }
}

/// Optional deployment constraints must agree with the actual adapter scope.
fn validate_instance(settings: &Settings) -> Result<(), String> {
    for (name, expected) in [
        ("BOT_ID", settings.bot_name.as_str()),
        ("BROKER", "hyperliquid"),
        ("HYPERLIQUID_NETWORK", settings.network.as_str()),
    ] {
        if env::var_os(name).is_some_and(|value| value != expected) {
            return Err(format!("{name} does not match the exchange configuration"));
        }
    }
    if settings
        .execution
        .as_ref()
        .is_some_and(|execution| execution.mode != ExecutionMode::Exchange)
    {
        return Err("exchange configuration requires exchange execution mode".into());
    }
    Ok(())
}

// File mounts keep credential values out of the Compose environment and argv.
fn credential(name: &str) -> Result<SecretString, String> {
    let path = env::var_os(format!("{name}_FILE"));
    let mut value = match (env::var(name), path) {
        (Ok(value), None) => value,
        (Err(env::VarError::NotPresent), Some(path)) => {
            fs::read_to_string(path).map_err(|_| format!("could not read {name}_FILE"))?
        }
        (Ok(_), Some(_)) => return Err(format!("set only one of {name} and {name}_FILE")),
        _ => return Err(format!("{name} or {name}_FILE is required")),
    };
    if value.ends_with('\n') {
        value.pop();
        if value.ends_with('\r') {
            value.pop();
        }
    }
    let value = SecretString::new(value);
    if value.expose_secret().trim().is_empty() || value.expose_secret().contains(['\r', '\n']) {
        return Err(format!("{name} must be a single nonempty line"));
    }
    Ok(value)
}

async fn run_async(args: &[String]) -> Result<(), String> {
    let supervised = args.iter().any(|arg| arg == "--supervised");
    let (launch, supervisor) = if supervised {
        let (launch, stopped) = supervised::read()?;
        (Some(launch), Some(stopped))
    } else {
        (None, None)
    };
    let settings: Settings = match &launch {
        Some(launch) => launch.config.clone(),
        None => {
            let config_file = super::flag_value(args, "--config")
                .ok_or("exchange mode requires --config <path>")?;
            let text = fs::read_to_string(config_file).map_err(|error| error.to_string())?;
            serde_json::from_str(&text)
                .map_err(|error| format!("invalid exchange configuration: {error}"))?
        }
    };
    settings.strategy.build(&settings.market)?;
    risk_engine::PerpetualRisk::new(settings.risk.clone(), 30_000)
        .map_err(|error| error.to_string())?;
    if settings.bot_name.is_empty()
        || settings.market != settings.risk.market
        || settings.capital <= Decimal::ZERO
    {
        return Err("invalid exchange scope or capital".into());
    }
    validate_instance(&settings)?;
    let (account, database_url, adapter) = match launch {
        Some(launch) => {
            let adapter = launch.adapter()?;
            (
                launch.account.to_ascii_lowercase(),
                launch.database_url,
                adapter,
            )
        }
        None => {
            let account = credential("ROBOPER_HYPERLIQUID_ACCOUNT")?
                .expose_secret()
                .to_ascii_lowercase();
            let secret = credential("ROBOPER_HYPERLIQUID_SECRET")?;
            let database_url = credential("ROBOPER_DATABASE_URL")?;
            let adapter = HyperliquidAdapter::new(
                &account,
                secret,
                settings.network == Network::Testnet,
                &settings.market,
            )
            .map_err(|_| "invalid exchange credentials or market")?;
            (account, database_url, adapter)
        }
    };
    let adapter = adapter
        .with_slippage_bps(settings.risk.slippage_bps)
        .map_err(|error| error.to_string())?
        .with_max_clock_skew_ms(settings.risk.max_clock_skew_ms)
        .map_err(|error| error.to_string())?;
    let fees = adapter
        .fees()
        .await
        .map_err(|error| format!("exchange fee lookup failed: {error}"))?;
    validate_execution_costs(&settings.risk, adapter.slippage_bps(), fees)?;
    let store = PgStore::connect(database_url.expose_secret())
        .await
        .map_err(|_| "invalid PostgreSQL connection settings")?;
    store
        .verify_schema()
        .await
        .map_err(|error| error.to_string())?;
    let now = SystemClock.now_ms();
    let owner = format!("exchange-{}-{now}", std::process::id());
    let mut scope = QualificationScope {
        audit: None,
        bot: &settings.bot_name,
        account: &account,
        network: settings.network.as_str(),
        market: &settings.market,
        owner: &owner,
        epoch: 0,
    };
    let scope_id = scope.scope_id();
    let lease = store
        .acquire_lease(&scope_id, &owner, LEASE_TTL_MS, now)
        .await
        .map_err(|error| error.to_string())?;
    scope.epoch = lease.epoch;
    let result = async {
        adapter
            .prepare()
            .await
            .map_err(|error| format!("exchange account check failed: {error}"))?;
        let configured = serde_json::to_value(&settings).map_err(|error| error.to_string())?;
        store
            .register_bot_settings(scope.bot, &configured, now)
            .await
            .map_err(|error| error.to_string())?;
        let stored = store
            .load_bot_document(scope.bot)
            .await
            .map_err(|error| error.to_string())?;
        let current = stored
            .and_then(|bot| bot.get("settings").cloned())
            .unwrap_or_else(|| configured.clone());
        let mut effective = current.clone();
        if supervised {
            supervised::adopt_settings(&store, scope.bot, &current, &configured).await?;
            effective = configured;
        } else {
            merge_missing_settings(&mut effective, &configured);
        }
        if !supervised
            && effective != current
            && !store
                .update_bot_settings_guarded(scope.bot, &current, &effective, SystemClock.now_ms())
                .await
                .map_err(|error| error.to_string())?
        {
            return Err("exchange settings were updated during startup".to_string());
        }
        let audit_scope = roboperp_bot::recorder::scope(
            scope.bot,
            scope.network,
            scope.market,
            scope.account,
            domain::trace::Mode::Exchange,
        );
        let audit =
            roboperp_bot::recorder::Recorder::start(audit_scope, &effective, Some(store.clone()))?;
        scope.audit = Some(audit.clone());
        let controller = Arc::new(
            ControllerRouter::exchange(scope.bot, effective, store.clone())
                .with_description(settings.network, telemetry::OperationContext::Perpetual, scope.market, Some(&store))
                .await
                .with_audit(Some(audit)),
        );
        if let Some(checkpoint) = store.load_checkpoint(&scope, SystemClock.now_ms()).await? {
            controller.restore_operator_pause(checkpoint.safety.entries_paused);
        }
        if args.iter().any(|arg| arg == "--start-paused") {
            controller.restore_operator_pause(true);
        }
        let listen = super::flag_value(args, "--listen").unwrap_or_else(|| "127.0.0.1:8080".into());
        let mut server = spawn_controller_server(&listen, controller.clone())?;
        eprintln!("controller HTTP listening on {}", server.local_url());
        if supervised {
            println!(
                "{}",
                json!({"event": "started", "controller": server.local_url()})
            );
        }
        eprintln!(
            "hyperliquid connection: {:?}",
            adapter.details().link
        );
        // Independent, cancellable read path. Never wait for history on a
        // protection, reduction or shutdown path.
        let history_scope = roboperp_bot::recorder::venue_scope(scope.bot, &scope.scope_id());
        let capture = async {
            let mut interval = tokio::time::interval(Duration::from_secs(900));
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let sample = async {
                    let previous = store.latest_venue_boundary(&history_scope).await.map_err(|_| ())?;
                    let history = adapter.venue_history(history_scope.clone(), previous.clone()).await.map_err(|_| ())?;
                    if previous.as_ref() != Some(&history.end) {
                        store.save_venue_history(&history).await.map_err(|_| ())?;
                    }
                    Ok::<_, ()>(())
                };
                if !matches!(tokio::time::timeout(Duration::from_secs(60), sample).await, Ok(Ok(()))) {
                    eprintln!("exchange audit history unavailable");
                }
            }
        };
        let result = tokio::select! {
            result = serve_exchange(&adapter, &store, &mut scope, &settings, &controller, fees, supervisor) => result,
            _ = capture => Err("exchange history worker stopped".into()),
        };
        server.shutdown();
        controller.shutdown_audit().await;
        result
    }
    .await;
    let released = store
        .release_lease(&scope_id, &owner, scope.epoch, SystemClock.now_ms())
        .await;
    result?;
    released.map_err(|error| error.to_string())
}

/// Create or update the database schema with the migration role. Bots only
/// verify it, so their own role needs no right to create objects.
pub fn migrate() -> Result<(), String> {
    let database_url = credential("ROBOPER_DATABASE_MIGRATION_URL")?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(telemetry::migrate(database_url.expose_secret()))
        .map_err(|error| error.to_string())
}

pub fn run(args: &[String]) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(run_async(args))
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::model::Timestamp;
    use domain::trace::PriceSource;

    #[test]
    fn failed_reconciliation_replaces_previous_live_and_readiness_fields() {
        let pending = reconciliation_pending(100);
        assert_eq!(pending.pointer("/entriesAllowed"), Some(&json!(false)));
        assert_eq!(pending.pointer("/live/online"), Some(&json!(false)));
        assert_eq!(pending.pointer("/live/lease"), Some(&Value::Null));
        assert_eq!(
            pending.pointer("/health/verifiedExposure"),
            Some(&Value::Null)
        );
        assert_eq!(
            pending.pointer("/readiness/state"),
            Some(&json!("not_ready"))
        );
    }

    fn settings_json(fee_bps: f64) -> Value {
        json!({
            "bot_name": "bot",
            "network": "testnet",
            "market": "BTC",
            "capital": "1000",
            "risk": {
                "market": "BTC",
                "max_daily_trades": 4,
                "max_daily_loss": 0.05,
                "max_drawdown_pct": 0.0,
                "max_spread_bps": 0.0,
                "max_atr_pct": 0.0,
                "cooldown_candles": 2,
                "fee_bps": fee_bps,
                "slippage_bps": 2.0,
                "risk_per_trade": 0.01,
                "leverage": 1.0,
                "min_order_value_usd": 10.0,
                "max_margin_utilization": 1.0,
                "max_account_notional_usd": 0.0,
                "paper_capital_usd": 1000.0
            },
            "portfolio_limits": {
                "max_notional_usd": 0.0,
                "max_margin_utilization": 0.0,
                "max_open_positions": 0,
                "max_daily_loss_pct": 0.0
            },
            "strategy": {
                "entry_timeframe": "15m",
                "trend_timeframe": "1h",
                "fast_period": 20,
                "slow_period": 50,
                "signal_period": 9,
                "atr_period": 14,
                "stop_atr_multiple": 1.5,
                "take_profit_r": null
            }
        })
    }

    #[test]
    fn runtime_fee_edit_below_venue_taker_is_rejected() -> Result<(), String> {
        let bootstrap: Settings =
            serde_json::from_value(settings_json(4.5)).map_err(|error| error.to_string())?;
        let venue_fees = Fees {
            maker: Decimal::new(15, 5),
            taker: Decimal::new(45, 5),
        };
        let accepted = ControllerRouter::new("bot", settings_json(4.5), None, None);
        assert!(active_settings(&accepted, &bootstrap, 2.0, venue_fees).is_ok());
        let lowered = ControllerRouter::new("bot", settings_json(1.0), None, None);
        let error = active_settings(&lowered, &bootstrap, 2.0, venue_fees)
            .err()
            .ok_or("a fee_bps below the venue taker fee must be rejected")?;
        assert!(error.contains("venue taker fee"), "{error}");
        Ok(())
    }

    #[test]
    fn candle_feed_normalizes_inclusive_exchange_boundaries_and_retains_volume(
    ) -> Result<(), String> {
        let (_, rx) = mpsc::channel(1);
        let (_, state) = watch::channel(MarketDataState::Live);
        let mut feed = CandleFeed {
            rx,
            state,
            history: BTreeMap::new(),
            interval_ms: 900_000,
        };
        let mut candle = Candle {
            symbol: Symbol::from("BTC"),
            timeframe: Timeframe("15m".into()),
            open_time: Timestamp(900_000),
            close_time: Timestamp(1_799_999),
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::new(1_234, 2),
            source: PriceSource("exchange".into()),
            observed_at: Timestamp(1_800_000),
        };
        feed.insert(candle.clone(), None)?;
        candle.close_time = Timestamp(1_800_000);
        feed.insert(candle.clone(), None)?;
        assert_eq!(feed.history.len(), 1);
        assert_eq!(
            feed.history
                .first_key_value()
                .map(|(_, candle)| (candle.close_time, candle.volume)),
            Some((1_800_000, Some(candle.volume.as_f64())))
        );
        let mut future = candle.clone();
        future.open_time = candle.close_time;
        future.close_time = Timestamp(2_700_000);
        feed.insert(future, None)?;
        assert_eq!(feed.latest_closed(1_800_000), Some(1_800_000));
        assert_eq!(feed.latest_closed(1_799_999), None);
        candle.close_time = Timestamp(1_799_998);
        assert!(feed.insert(candle, None).is_err());
        Ok(())
    }
}
