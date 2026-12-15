//! Deterministic NDJSON paper entrypoint (`--mode paper`).
//!
//! Reads one JSON object per line from stdin and emits one JSON response per
//! event. A `start` event configures (or restores from `--state <path>`) the
//! durable [`PaperRuntime`]; each subsequent event drives a closed candle,
//! signal, book, funding, protection or pause transition. The state file is
//! rewritten atomically after every event so duplicate-event and restart
//! behavior exercise the normal entrypoint.

use std::fs;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use domain::model::{BookLevel, MarketQuote};
use domain::Decimal;
use paper_venue::{Candle, PaperConfig};
use risk_engine::{Direction as RiskDirection, RiskConfig, RiskSchedule, RiskSignal, RiskWakeup};
use serde::Deserialize;

use roboperp_bot::controller_http::{spawn_controller_server, ControllerRouter, ControllerServer};
use roboperp_bot::paper_runtime::{
    FundingRateEntry, PaperActionOutcome, PaperActionResult, PaperRuntime, PaperRuntimeConfig,
    StrategyExecutionSettings,
};
use roboperp_bot::risk_runtime::FundingForecast;

#[derive(Debug, Deserialize)]
struct CliQuote {
    bid: Decimal,
    ask: Decimal,
    bid_size: Decimal,
    ask_size: Decimal,
    bid_levels: Option<Vec<CliBookLevel>>,
    ask_levels: Option<Vec<CliBookLevel>>,
}

#[derive(Debug, Deserialize)]
struct CliBookLevel {
    price: Decimal,
    size: Decimal,
}

impl From<CliBookLevel> for BookLevel {
    fn from(level: CliBookLevel) -> Self {
        Self {
            price: level.price,
            size: level.size,
        }
    }
}

impl CliQuote {
    fn into_market_quote(self) -> MarketQuote {
        MarketQuote {
            bid: self.bid,
            ask: self.ask,
            bid_size: self.bid_size,
            ask_size: self.ask_size,
            bid_levels: self
                .bid_levels
                .map(|levels| levels.into_iter().map(BookLevel::from).collect()),
            ask_levels: self
                .ask_levels
                .map(|levels| levels.into_iter().map(BookLevel::from).collect()),
        }
    }
}

#[derive(Debug, Deserialize)]
struct CliPaperConfig {
    size_decimals: u8,
    leverage: f64,
    fee_bps: f64,
    slippage_bps: f64,
    exit_slippage_bps: f64,
    partial_exit_ratio: f64,
    tick_size: f64,
    min_order_value_usd: f64,
}

#[derive(Debug, Deserialize)]
struct CliFundingForecast {
    mark_price: Decimal,
    funding_rate: Decimal,
    direction: RiskDirection,
    observed_at_ms: i64,
    next_settlement_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CliStrategyConfig {
    trend_interval_ms: i64,
    fast_period: u32,
    slow_period: u32,
    signal_period: u32,
    atr_period: u32,
    #[serde(default)]
    execution: StrategyExecutionSettings,
}

impl CliStrategyConfig {
    fn build(
        self,
        market: &str,
        entry_interval_ms: i64,
    ) -> Result<strategies::EmaAtrPullback, String> {
        if self.trend_interval_ms % 60_000 != 0 || entry_interval_ms % 60_000 != 0 {
            return Err("paper strategy intervals must be whole minutes".into());
        }
        strategies::EmaAtrPullback::with_timeframes(
            strategies::EmaAtrParameters {
                fast_period: self.fast_period,
                slow_period: self.slow_period,
                signal_period: self.signal_period,
                atr_period: self.atr_period,
            },
            market,
            self.trend_interval_ms,
            entry_interval_ms,
        )
        .map_err(|error| error.to_string())
    }
}

impl CliFundingForecast {
    fn into_forecast(self) -> FundingForecast {
        FundingForecast {
            mark_price: self.mark_price,
            funding_rate: self.funding_rate,
            direction: self.direction,
            observed_at_ms: self.observed_at_ms,
            next_settlement_ms: self.next_settlement_ms,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
enum PaperEvent {
    Start {
        bot_name: String,
        account: String,
        network: String,
        market: String,
        seed_capital: Decimal,
        max_data_age_ms: i64,
        entry_interval_ms: i64,
        risk: RiskConfig,
        paper: CliPaperConfig,
        schedule: RiskSchedule,
        strategy: Option<CliStrategyConfig>,
    },
    Candle {
        timeframe: String,
        open_time: i64,
        close_time: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        volume: Option<Decimal>,
        observed_at_ms: i64,
        quote: Option<CliQuote>,
        funding: Option<CliFundingForecast>,
    },
    FundingRate {
        time: i64,
        rate: Decimal,
    },
    Signal {
        event_id: String,
        signal: RiskSignal,
        quote: CliQuote,
        observed_at_ms: i64,
        #[serde(default)]
        funding: Option<CliFundingForecast>,
    },
    Book {
        event_id: String,
        quote: CliQuote,
        observed_at_ms: i64,
        #[serde(default)]
        funding: Option<CliFundingForecast>,
    },
    FundingSettled {
        event_id: String,
        observed_at_ms: i64,
        #[serde(default)]
        funding: Option<CliFundingForecast>,
    },
    Protection {
        event_id: String,
        observed_at_ms: i64,
    },
    Pause {
        paused: bool,
        #[serde(default)]
        reason: Option<String>,
    },
    NextWakeup {
        now_ms: i64,
    },
    AdvanceTime {
        now_ms: i64,
    },
}

impl PaperEvent {
    fn observation_time(&self) -> Option<i64> {
        match self {
            Self::Candle { observed_at_ms, .. }
            | Self::Signal { observed_at_ms, .. }
            | Self::Book { observed_at_ms, .. }
            | Self::FundingSettled { observed_at_ms, .. }
            | Self::Protection { observed_at_ms, .. } => Some(*observed_at_ms),
            Self::AdvanceTime { now_ms } => Some(*now_ms),
            _ => None,
        }
    }
}

struct PaperClock {
    advance_while_idle: bool,
    anchor: Option<(i64, Instant)>,
}

impl PaperClock {
    fn now(&self) -> Option<i64> {
        self.anchor.map(|(at_ms, since)| {
            if self.advance_while_idle {
                at_ms.saturating_add(i64::try_from(since.elapsed().as_millis()).unwrap_or(i64::MAX))
            } else {
                at_ms
            }
        })
    }

    fn observe(&mut self, at_ms: i64) {
        if self.now().is_none_or(|now_ms| at_ms >= now_ms) {
            self.anchor = Some((at_ms, Instant::now()));
        }
    }
}

fn write_response(
    out: &mut impl Write,
    response: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    serde_json::to_writer(&mut *out, response)?;
    writeln!(out)?;
    out.flush()?;
    Ok(())
}

fn publish_response(
    controller: &ControllerRouter,
    runtime: &PaperRuntime,
    response: &serde_json::Value,
) {
    controller.update_effective_state(paper_effective_state(runtime));
    let action = response.get("action").unwrap_or(response);
    if let Ok(result) = serde_json::from_value::<PaperActionResult>(action.clone()) {
        if let Some(portfolio) = portfolio_json(&result) {
            controller.update_portfolio(portfolio);
        }
    }
}

async fn run_wakeup(
    runtime: &PaperRuntime,
    wakeup: RiskWakeup,
) -> Result<serde_json::Value, String> {
    let action = runtime.on_wakeup(wakeup).await?;
    Ok(serde_json::json!({"event": "wakeup", "wakeup": wakeup, "action": action}))
}

fn flag_value(args: &[String], flag: &str) -> Option<String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == flag {
            return iter.next().cloned();
        }
    }
    None
}

fn save_state(runtime: &PaperRuntime, state_path: &Option<PathBuf>) -> Result<(), String> {
    if let Some(path) = state_path {
        let json = runtime.to_json()?;
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, json).map_err(|error| format!("write state: {error}"))?;
        fs::rename(&tmp, path).map_err(|error| format!("replace state: {error}"))?;
    }
    Ok(())
}

fn load_state(config: &PaperRuntimeConfig, path: &Option<PathBuf>) -> Result<PaperRuntime, String> {
    if let Some(path) = path {
        if path.is_file() {
            let text = fs::read_to_string(path).map_err(|error| format!("read state: {error}"))?;
            return PaperRuntime::from_json(config.clone(), &text);
        }
    }
    PaperRuntime::new(config.clone())
}

fn paper_effective_state(runtime: &PaperRuntime) -> serde_json::Value {
    let position = runtime.position();
    serde_json::json!({
        "scopeId": runtime.scope_id(),
        "health": {
            "position": position.as_ref().map(|position| serde_json::json!({
                "tradeId": position.trade_id,
                "quantity": position.quantity.to_string(),
                "entryPrice": position.entry_price.to_string(),
                "stop": position.stop.to_string(),
            })),
            "journalEvents": runtime.journal_events().len(),
        },
    })
}

fn portfolio_json(result: &PaperActionResult) -> Option<serde_json::Value> {
    match &result.outcome {
        PaperActionOutcome::RiskReduce { .. } | PaperActionOutcome::RiskClose { .. } => {
            Some(serde_json::json!({
                "allowed": false,
                "reason": "risk_intervention",
                "eventId": result.event_id,
                "outcome": result.outcome,
            }))
        }
        _ => None,
    }
}

fn settings_snapshot(config: &PaperRuntimeConfig) -> serde_json::Value {
    serde_json::json!({
        "market": config.market,
        "bot": config.bot_name,
        "execution": {"mode": "paper"},
        "risk": config.risk,
        "paper": {
            "sizeDecimals": config.paper.size_decimals,
            "leverage": config.paper.leverage,
            "feeBps": config.paper.fee_bps,
            "slippageBps": config.paper.slippage_bps,
            "exitSlippageBps": config.paper.exit_slippage_bps,
            "partialExitRatio": config.paper.partial_exit_ratio,
            "tickSize": config.paper.tick_size,
            "minOrderValueUsd": config.paper.min_order_value_usd,
        },
        "entryIntervalMs": config.entry_interval_ms,
        "schedule": {
            "watchdogIntervalMs": config.schedule.watchdog_interval_ms,
            "fundingLeadMs": config.schedule.funding_lead_ms,
        },
    })
}

async fn run_async(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let state_path = flag_value(args, "--state").map(PathBuf::from);
    let listen_addr = flag_value(args, "--listen").unwrap_or_else(|| {
        std::env::var("ROBOPER_CONTROLLER_LISTEN").unwrap_or_else(|_| "127.0.0.1:8080".to_string())
    });
    let advance_while_idle = match flag_value(args, "--clock").as_deref() {
        None | Some("monotonic") => true,
        Some("event") => false,
        Some(_) => return Err("paper --clock must be monotonic or event".into()),
    };
    let mut clock = PaperClock {
        advance_while_idle,
        anchor: None,
    };
    let (input, mut lines) = tokio::sync::mpsc::channel(32);
    std::thread::Builder::new()
        .name("paper-stdin".into())
        .spawn(move || {
            for line in io::stdin().lock().lines().enumerate() {
                if input.blocking_send(line).is_err() {
                    break;
                }
            }
        })?;
    let mut out = io::BufWriter::new(io::stdout().lock());
    let mut runtime: Option<Arc<PaperRuntime>> = None;
    let mut router: Option<Arc<ControllerRouter>> = None;
    let mut controller_server: Option<ControllerServer> = None;
    let mut strategy = None;
    loop {
        let next_line =
            if let (true, Some(rt), Some(now_ms)) = (advance_while_idle, &runtime, clock.now()) {
                let now_ms = now_ms.max(rt.observation_time());
                if rt.needs_wakeup() {
                    let wakeup = rt.next_wakeup(now_ms)?;
                    let delay = u64::try_from(wakeup.at_ms.saturating_sub(now_ms))
                        .map_err(|_| "invalid paper wakeup delay")?;
                    tokio::select! {
                        biased;
                        line = lines.recv() => line,
                        _ = tokio::time::sleep(Duration::from_millis(delay)) => {
                            let now_ms = clock.now().unwrap_or(wakeup.at_ms).max(wakeup.at_ms);
                            let wakeup = rt.next_wakeup(now_ms)?;
                            if wakeup.at_ms <= now_ms {
                                let response = run_wakeup(rt, wakeup).await?;
                                save_state(rt, &state_path)?;
                                if let Some(controller) = &router {
                                    publish_response(controller, rt, &response);
                                }
                                write_response(&mut out, &response)?;
                            }
                            continue;
                        }
                    }
                } else {
                    lines.recv().await
                }
            } else {
                lines.recv().await
            };
        let Some((index, line)) = next_line else {
            break;
        };
        let line = line?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let event: PaperEvent = serde_json::from_str(line)
            .map_err(|error| format!("paper event on line {}: {error}", index + 1))?;
        let observation_time = event.observation_time();
        let mut response = match event {
            PaperEvent::Start {
                bot_name,
                account,
                network,
                market,
                seed_capital,
                max_data_age_ms,
                entry_interval_ms,
                risk,
                paper,
                schedule,
                strategy: strategy_settings,
            } => {
                strategy = strategy_settings
                    .map(|settings| {
                        let execution = settings.execution.validate()?;
                        Ok::<_, String>((settings.build(&market, entry_interval_ms)?, execution))
                    })
                    .transpose()?;
                let config = PaperRuntimeConfig {
                    bot_name,
                    account,
                    network,
                    market: market.clone(),
                    risk,
                    paper: PaperConfig {
                        market,
                        size_decimals: paper.size_decimals,
                        capital_usd: seed_capital.as_f64(),
                        leverage: paper.leverage,
                        fee_bps: paper.fee_bps,
                        slippage_bps: paper.slippage_bps,
                        exit_slippage_bps: paper.exit_slippage_bps,
                        partial_exit_ratio: paper.partial_exit_ratio,
                        tick_size: paper.tick_size,
                        min_order_value_usd: paper.min_order_value_usd,
                    },
                    max_data_age_ms,
                    seed_capital,
                    schedule,
                    entry_interval_ms,
                    strategy_exit: None,
                };
                let loaded = Arc::new(load_state(&config, &state_path)?);
                if loaded.observation_time() > 0 {
                    clock.observe(loaded.observation_time());
                }
                let scope = loaded.scope_id();
                let controller = Arc::new(ControllerRouter::new(
                    &config.bot_name,
                    settings_snapshot(&config),
                    None,
                    Some(loaded.clone()),
                ));
                controller.update_effective_state(paper_effective_state(&loaded));
                let server = spawn_controller_server(&listen_addr, controller.clone())?;
                let controller_url = server.local_url();
                eprintln!("controller HTTP listening on {controller_url}");
                controller_server = Some(server);
                router = Some(controller);
                runtime = Some(loaded);
                serde_json::json!({
                    "event": "started",
                    "scopeId": scope,
                    "controller": controller_url,
                })
            }
            PaperEvent::Candle {
                timeframe,
                open_time,
                close_time,
                open,
                high,
                low,
                close,
                volume,
                observed_at_ms,
                quote,
                funding,
            } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                rt.feed_candle_with_volume(
                    &timeframe,
                    Candle {
                        open_time,
                        close_time,
                        open,
                        high,
                        low,
                        close,
                    },
                    volume,
                    observed_at_ms,
                )?;
                let mut response = serde_json::json!({"event": "candle_accepted", "timeframe": timeframe, "close_time": close_time});
                if let (Some((strategy, execution)), Some(quote), Some(fields)) =
                    (&strategy, quote, response.as_object_mut())
                {
                    let forecast = funding.map(CliFundingForecast::into_forecast);
                    if let Some(action) = rt
                        .on_configured_strategy_quote(
                            strategy,
                            *execution,
                            &quote.into_market_quote(),
                            observed_at_ms,
                            forecast.as_ref(),
                        )
                        .await?
                    {
                        fields.insert("strategy_action".into(), action_json(action));
                    }
                }
                save_state(rt, &state_path)?;
                response
            }
            PaperEvent::FundingRate { time, rate } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                rt.feed_funding_entry(FundingRateEntry { time, rate })?;
                save_state(rt, &state_path)?;
                serde_json::json!({"event": "funding_rate_accepted", "time": time})
            }
            PaperEvent::Signal {
                event_id,
                signal,
                quote,
                observed_at_ms,
                funding,
            } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                let forecast = funding.map(CliFundingForecast::into_forecast);
                let result = rt
                    .on_signal(
                        &event_id,
                        &signal,
                        &quote.into_market_quote(),
                        observed_at_ms,
                        forecast.as_ref(),
                    )
                    .await?;
                save_state(rt, &state_path)?;
                action_json(result)
            }
            PaperEvent::Book {
                event_id,
                quote,
                observed_at_ms,
                funding,
            } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                let forecast = funding.map(CliFundingForecast::into_forecast);
                let quote = quote.into_market_quote();
                let result = rt
                    .on_book(&event_id, &quote, observed_at_ms, forecast.as_ref())
                    .await?;
                let mut response = action_json(result);
                if let Some((strategy, execution)) = &strategy {
                    if let Some(action) = rt
                        .on_configured_strategy_quote(
                            strategy,
                            *execution,
                            &quote,
                            observed_at_ms,
                            forecast.as_ref(),
                        )
                        .await?
                    {
                        if let Some(response) = response.as_object_mut() {
                            response.insert("strategy_action".into(), action_json(action));
                        }
                    }
                }
                save_state(rt, &state_path)?;
                response
            }
            PaperEvent::FundingSettled {
                event_id,
                observed_at_ms,
                funding,
            } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                let forecast = funding.map(CliFundingForecast::into_forecast);
                let result = rt
                    .on_funding_settled(&event_id, observed_at_ms, forecast.as_ref())
                    .await?;
                save_state(rt, &state_path)?;
                action_json(result)
            }
            PaperEvent::Protection {
                event_id,
                observed_at_ms,
            } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                let result = rt.on_protection_event(&event_id, observed_at_ms).await?;
                save_state(rt, &state_path)?;
                action_json(result)
            }
            PaperEvent::Pause { paused, reason } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                rt.set_entries_paused(paused, reason.as_deref());
                save_state(rt, &state_path)?;
                serde_json::json!({"event": "paused", "paused": paused, "reason": reason})
            }
            PaperEvent::NextWakeup { now_ms } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                let wakeup = rt.next_wakeup(now_ms)?;
                save_state(rt, &state_path)?;
                serde_json::json!({"event": "next_wakeup", "wakeup": wakeup})
            }
            PaperEvent::AdvanceTime { now_ms } => {
                let rt = runtime
                    .as_ref()
                    .ok_or("paper event received before start")?;
                if now_ms < rt.observation_time() {
                    return Err("paper observation clock moved backwards".into());
                }
                serde_json::json!({"event": "time_advanced", "at_ms": now_ms})
            }
        };
        if let (Some(rt), Some(observed_at_ms)) = (&runtime, observation_time) {
            clock.observe(observed_at_ms);
            let now_ms = observed_at_ms.max(rt.observation_time());
            if rt.needs_wakeup() {
                let wakeup = rt.next_wakeup(now_ms)?;
                if wakeup.at_ms <= now_ms {
                    let timer_response = run_wakeup(rt, wakeup).await?;
                    save_state(rt, &state_path)?;
                    if let Some(fields) = response.as_object_mut() {
                        fields.insert("timer".into(), timer_response);
                    }
                }
            }
        }
        if let (Some(controller), Some(rt)) = (&router, &runtime) {
            publish_response(controller, rt, &response);
            if let Some(timer) = response.get("timer") {
                publish_response(controller, rt, timer);
            }
        }
        write_response(&mut out, &response)?;
    }
    if let Some(mut server) = controller_server {
        server.shutdown();
    }
    Ok(())
}

fn action_json(result: PaperActionResult) -> serde_json::Value {
    match serde_json::to_value(&result) {
        Ok(value) => value,
        Err(error) => serde_json::json!({
            "event_id": result.event_id,
            "serializationError": error.to_string(),
        }),
    }
}

pub fn run(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(run_async(args))
}
