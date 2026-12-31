//! Deterministic NDJSON paper entrypoint (`--mode paper`).
//!
//! Reads one JSON object per line from stdin and emits one JSON response per
//! event. A `start` event configures (or restores from `--state <path>`) the
//! durable [`PaperRuntime`]; each subsequent event drives a closed candle,
//! signal, book, funding, protection or pause transition. The state file is
//! rewritten atomically after every event so duplicate-event and restart
//! behavior exercise the normal entrypoint.

mod automatic;
pub(crate) mod lighter_feed;
use crate::providers::PaperSource;

use std::fs::{self, File};
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use roboperp_bot::controller_http::{spawn_controller_server, ControllerRouter, ControllerServer};
use roboperp_bot::paper_runtime::{
    PaperActionOutcome, PaperActionResult, PaperRuntime, PaperRuntimeConfig,
};
use roboperp_bot::paper_session::{EventClock, PaperClock, PaperEvent, PaperSession};

enum CliClock {
    Event(EventClock),
    Monotonic(Option<(i64, Instant)>),
}

impl PaperClock for CliClock {
    fn now(&self) -> Option<i64> {
        match self {
            Self::Event(clock) => clock.now(),
            Self::Monotonic(anchor) => anchor.map(|(at_ms, since)| {
                at_ms.saturating_add(i64::try_from(since.elapsed().as_millis()).unwrap_or(i64::MAX))
            }),
        }
    }

    fn observe(&mut self, at_ms: i64) {
        let now = self.now();
        match self {
            Self::Event(clock) => clock.observe(at_ms),
            Self::Monotonic(anchor) if now.is_none_or(|now_ms| at_ms >= now_ms) => {
                *anchor = Some((at_ms, Instant::now()));
            }
            Self::Monotonic(_) => {}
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

/// Keep a second process from writing the same state. The lock is a separate
/// file because every save replaces the state file.
fn lock_state(path: &Path) -> Result<File, String> {
    let lock = File::create(path.with_extension("lock"))
        .map_err(|error| format!("create state lock: {error}"))?;
    lock.try_lock()
        .map_err(|error| format!("state is in use by another process: {error}"))?;
    Ok(lock)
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
        "strategyExit": config.strategy_exit,
        "schedule": {
            "watchdogIntervalMs": config.schedule.watchdog_interval_ms,
            "fundingLeadMs": config.schedule.funding_lead_ms,
        },
    })
}

async fn run_async(
    args: &[String],
    source: Option<PaperSource>,
) -> Result<(), Box<dyn std::error::Error>> {
    let automatic = args.iter().any(|arg| arg == "--auto");
    let start_paused = args.iter().any(|arg| arg == "--start-paused");
    let stop_on_eof = args.iter().any(|arg| arg == "--stop-on-eof");
    if stop_on_eof && !automatic {
        return Err("--stop-on-eof requires --auto".into());
    }
    let mut plan = None;
    let mut provider: Option<Arc<dyn exchange_port::PaperFeed>> = None;
    let mut live_result = Ok(());
    let state_path = flag_value(args, "--state").map(PathBuf::from);
    let _state_lock = state_path.as_deref().map(lock_state).transpose()?;
    #[cfg(target_os = "linux")]
    let demo = {
        let count = |flag: &str| args.iter().filter(|arg| arg.as_str() == flag).count();
        let socket_count = count("--mcp-demo-socket");
        let instance_count = count("--mcp-demo-instance");
        let peer_count = count("--mcp-demo-gateway-uid");
        let group_count = count("--mcp-demo-socket-gid");
        if socket_count > 1
            || instance_count > 1
            || peer_count > 1
            || group_count > 1
            || args.iter().any(|arg| {
                arg.starts_with("--mcp-demo-")
                    && arg != "--mcp-demo-socket"
                    && arg != "--mcp-demo-instance"
                    && arg != "--mcp-demo-gateway-uid"
                    && arg != "--mcp-demo-socket-gid"
            })
        {
            return Err("invalid MCP demo configuration".into());
        }
        match (socket_count, instance_count, peer_count, group_count) {
            (0, 0, 0, 0) => None,
            (1, 1, 0, 0) | (1, 1, 1, 1)
                if source.is_none()
                    && !automatic
                    && state_path.is_none()
                    && std::env::var_os("ROBOPER_DATABASE_URL").is_none()
                    && std::env::var_os("ROBOPER_AUDIT_DIR").is_none() =>
            {
                let socket =
                    flag_value(args, "--mcp-demo-socket").ok_or("missing MCP demo socket")?;
                let instance =
                    flag_value(args, "--mcp-demo-instance").ok_or("missing MCP demo instance")?;
                if socket.starts_with("--") || instance.starts_with("--") {
                    return Err("invalid MCP demo configuration".into());
                }
                let instance = control_contract::OpaqueId::new(instance)?;
                let socket = PathBuf::from(socket);
                if !socket.is_absolute() {
                    return Err("invalid MCP demo socket".into());
                }
                let peer = if peer_count == 1 {
                    let uid = flag_value(args, "--mcp-demo-gateway-uid")
                        .ok_or("missing MCP demo UID")?
                        .parse::<u32>()
                        .map_err(|_| "invalid MCP demo UID")?;
                    let gid = flag_value(args, "--mcp-demo-socket-gid")
                        .ok_or("missing MCP demo GID")?
                        .parse::<u32>()
                        .map_err(|_| "invalid MCP demo GID")?;
                    Some((uid, gid))
                } else {
                    None
                };
                Some((socket, instance, peer))
            }
            _ => {
                return Err(
                    "MCP demo requires offline paper without persistent state or audit".into(),
                )
            }
        }
    };
    #[cfg(not(target_os = "linux"))]
    if args.iter().any(|arg| arg.starts_with("--mcp-demo-")) {
        return Err("MCP demo requires Linux".into());
    }
    let listen_addr = flag_value(args, "--listen").unwrap_or_else(|| {
        std::env::var("ROBOPER_CONTROLLER_LISTEN").unwrap_or_else(|_| "127.0.0.1:8080".to_string())
    });
    let mut clock = match flag_value(args, "--clock").as_deref() {
        None | Some("monotonic") => CliClock::Monotonic(None),
        Some("event") => CliClock::Event(EventClock::default()),
        Some(_) => return Err("paper --clock must be monotonic or event".into()),
    };
    let advance_while_idle = matches!(clock, CliClock::Monotonic(_));
    if automatic && (source.is_none() || !advance_while_idle) {
        return Err("--auto requires a paper provider and the monotonic clock".into());
    }
    let persist = |runtime: &PaperRuntime| save_state(runtime, &state_path);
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
    let mut session: Option<PaperSession> = None;
    let mut router: Option<Arc<ControllerRouter>> = None;
    let mut controller_server: Option<ControllerServer> = None;
    #[cfg(target_os = "linux")]
    let mut demo_listener: Option<roboperp_bot::control::ipc::Listener> = None;
    #[cfg(target_os = "linux")]
    let mut demo_attempted = false;
    loop {
        let idle_wakeup = match (advance_while_idle, &session, clock.now()) {
            (true, Some(session), Some(now_ms)) => {
                let now_ms = now_ms.max(session.runtime().observation_time());
                session
                    .next_wakeup(now_ms)?
                    .map(|wakeup| (session, now_ms, wakeup))
            }
            _ => None,
        };
        let next_line = if let Some((session, now_ms, wakeup)) = idle_wakeup {
            let delay = u64::try_from(wakeup.at_ms.saturating_sub(now_ms))
                .map_err(|_| "invalid paper wakeup delay")?;
            tokio::select! {
                biased;
                line = lines.recv() => line,
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {
                    let now_ms = clock.now().unwrap_or(wakeup.at_ms).max(wakeup.at_ms);
                    if let Some(response) = session.wake_due(now_ms, persist).await? {
                        if let Some(controller) = &router {
                            publish_response(controller, session.runtime(), &response);
                        }
                        write_response(&mut out, &response)?;
                    }
                    continue;
                }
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
        let event: PaperEvent = if let Some(feed) = &provider {
            source
                .ok_or("missing paper source")?
                .event(feed.as_ref(), line)
                .await?
        } else {
            serde_json::from_str(line)
                .map_err(|error| format!("paper event on line {}: {error}", index + 1))?
        };
        let response = match event {
            PaperEvent::Start(start) => {
                #[cfg(target_os = "linux")]
                if demo.is_some() && demo_attempted {
                    return Err("MCP demo permits only one paper start".into());
                }
                let (mut config, strategy) = start.build()?;
                if let Some(source) = source {
                    config.account = format!("{}:{}", source.name(), config.account);
                }
                if automatic {
                    plan = Some(
                        automatic::Plan::new(
                            source.ok_or("missing automatic source")?,
                            &config,
                            strategy.as_ref(),
                            chrono::Utc::now().timestamp_millis(),
                        )?
                        .stop_on_eof(stop_on_eof),
                    );
                }
                let mut loaded = load_state(&config, &state_path)?;
                if let Some(source) = source {
                    provider = Some(source.bind(&config, &mut loaded).await?);
                }
                let mut settings = settings_snapshot(&config);
                if let (Some(source), Some(fields)) = (source, settings.as_object_mut()) {
                    fields.insert("provider".into(), source.name().into());
                }
                // Fail loudly: ignoring it would run without the audit it used to enable.
                if std::env::var_os("MONGODB_URI").is_some() {
                    return Err(
                        "MONGODB_URI is no longer supported, set ROBOPER_DATABASE_URL".into(),
                    );
                }
                let store = match std::env::var("ROBOPER_DATABASE_URL") {
                    Ok(uri) => telemetry::PgStore::connect(&uri).await.ok(),
                    Err(_) => None,
                };
                let audit = if std::env::var_os("ROBOPER_AUDIT_DIR").is_some()
                    || std::env::var_os("ROBOPER_DATABASE_URL").is_some()
                {
                    let key = roboperp_bot::recorder::scope(
                        &config.bot_name,
                        &config.network,
                        &config.market,
                        &config.account,
                        domain::trace::Mode::Paper,
                    );
                    Some(roboperp_bot::recorder::Recorder::start(
                        key,
                        &settings,
                        store.clone(),
                    )?)
                } else {
                    None
                };
                let loaded = Arc::new(loaded.with_audit(audit.clone()));
                if start_paused {
                    loaded.set_entries_paused(true, Some("controller_stop"));
                }
                let scope = loaded.scope_id();
                let controller =
                    ControllerRouter::new(&config.bot_name, settings, None, Some(loaded.clone()))
                        .with_audit(audit);
                // Offline replays may use arbitrary network labels. Never guess a venue network.
                let network = match config.network.to_ascii_lowercase().as_str() {
                    "testnet" => Some(telemetry::Network::Testnet),
                    "mainnet" => Some(telemetry::Network::Mainnet),
                    _ => None,
                };
                controller.restore_operator_pause(start_paused);
                let controller = Arc::new(match network {
                    Some(network) => {
                        controller
                            .with_description(
                                network,
                                telemetry::OperationContext::Perpetual,
                                &config.market,
                                store.as_ref(),
                            )
                            .await
                    }
                    None => controller,
                });

                controller.update_effective_state(paper_effective_state(&loaded));
                #[cfg(target_os = "linux")]
                let demo_status = if let Some((path, instance, peer)) = &demo {
                    demo_attempted = true;
                    let service = roboperp_bot::control::ControlService::new(controller.clone());
                    let listener = match peer {
                        Some((uid, gid)) => roboperp_bot::control::ipc::listen_isolated_demo(
                            path,
                            instance.clone(),
                            service,
                            *uid,
                            *gid,
                        ),
                        None => roboperp_bot::control::ipc::listen(path, instance.clone(), service),
                    };
                    match listener {
                        Ok(listener) => {
                            let generation = listener.generation().as_str().to_owned();
                            demo_listener = Some(listener);
                            Some(serde_json::json!({"status":"available","generation":generation}))
                        }
                        Err(_) => {
                            eprintln!("synthetic MCP control listener unavailable");
                            Some(serde_json::json!({"status":"unavailable"}))
                        }
                    }
                } else {
                    None
                };
                let server = spawn_controller_server(&listen_addr, controller.clone())?;
                let controller_url = server.local_url();
                eprintln!("controller HTTP listening on {controller_url}");
                controller_server = Some(server);
                router = Some(controller);
                session = Some(PaperSession::new(loaded, strategy, &mut clock));
                let started = serde_json::json!({
                    "event": "started",
                    "scopeId": scope,
                    "controller": controller_url,
                });
                #[cfg(target_os = "linux")]
                let started = if let Some(status) = demo_status {
                    let mut started = started;
                    if let Some(fields) = started.as_object_mut() {
                        fields.insert("mcpDemo".into(), status);
                    }
                    started
                } else {
                    started
                };
                started
            }
            event => {
                let session = session
                    .as_ref()
                    .ok_or("paper event received before start")?;
                session.dispatch(event, &mut clock, persist).await?
            }
        };
        if let (Some(controller), Some(session)) = (&router, &session) {
            let rt = session.runtime();
            publish_response(controller, rt, &response);
            if let Some(timer) = response.get("timer") {
                publish_response(controller, rt, timer);
            }
        }
        write_response(&mut out, &response)?;
        if let Some(plan) = plan.take() {
            let feed = provider.take().ok_or("missing automatic provider")?;
            let active = session.as_ref().ok_or("missing paper session")?;
            live_result = automatic::run(
                plan,
                feed,
                active,
                &mut clock,
                &mut lines,
                persist,
                |response| {
                    if let Some(controller) = &router {
                        publish_response(controller, active.runtime(), &response);
                        if let Some(timer) = response.get("timer") {
                            publish_response(controller, active.runtime(), timer)
                        }
                    }
                    write_response(&mut out, &response)
                },
            )
            .await;
            break;
        }
    }
    #[cfg(target_os = "linux")]
    if let Some(listener) = demo_listener {
        listener.shutdown().await;
    }
    if let Some(session) = &session {
        session.shutdown(persist).await?;
    }
    if let Some(mut server) = controller_server {
        server.shutdown();
    }
    if let Some(controller) = router {
        controller.shutdown_audit().await;
    }
    if automatic && session.is_none() {
        return Err("--auto requires a paper start event".into());
    }
    live_result
}

pub fn run(args: &[String], source: Option<PaperSource>) -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run_async(args, source))
}
