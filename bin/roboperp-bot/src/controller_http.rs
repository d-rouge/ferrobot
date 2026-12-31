//! Controller HTTP contract (`/health`, `/live`, `/start`, `/stop`,
//! `/settings`, `/status.portfolio`) served through `axum` and Tokio. The
//! request semantics stay in [`ControllerRouter::handle`] so unit tests can
//! exercise them directly while production traffic goes through the axum
//! router with body limits and graceful shutdown.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use telemetry::{
    bot_description, BotDescription, ExecutionMode, Network, OperationContext, PgStore,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::control::{PortfolioSnapshot, StatusSnapshot};
use control_contract::{Observation, PortfolioReason};

use crate::paper_runtime::PaperRuntime;
use crate::recorder::{Recorder, UNAVAILABLE};
use crate::runtime_status::EXCHANGE_FRESHNESS;

const MAX_BODY_BYTES: usize = 1_048_576;

fn observation(value: Option<bool>) -> Observation {
    match value {
        Some(true) => Observation::Yes,
        Some(false) => Observation::No,
        None => Observation::Unknown,
    }
}

struct RouterState {
    bot_name: String,
    settings: Value,
    effective_state: Value,
    portfolio: Value,
    stopped_by_operator: bool,
}

pub struct ControllerRouter {
    state: Mutex<RouterState>,
    store: Option<PgStore>,
    paper: Option<Arc<PaperRuntime>>,
    exchange: bool,
    description: Option<BotDescription>,
    audit: Option<Recorder>,
    /// Last turn of the exchange loop. Zero before the first one.
    last_loop_ms: AtomicI64,
}

impl ControllerRouter {
    pub fn new(
        bot_name: &str,
        settings: Value,
        store: Option<PgStore>,
        paper: Option<Arc<PaperRuntime>>,
    ) -> Self {
        Self {
            state: Mutex::new(RouterState {
                bot_name: bot_name.to_string(),
                settings,
                effective_state: json!({"health": {"ready": false}, "entriesAllowed": false}),
                portfolio: json!({"allowed": null, "reason": "not_evaluated"}),
                stopped_by_operator: false,
            }),
            store,
            paper,
            exchange: false,
            description: None,
            audit: None,
            last_loop_ms: AtomicI64::new(0),
        }
    }

    pub fn exchange(bot_name: &str, settings: Value, store: PgStore) -> Self {
        Self {
            exchange: true,
            ..Self::new(bot_name, settings, Some(store), None)
        }
    }

    /// Bind the presentation to the running adapter, independently of editable
    /// settings and subsequent replacements of the health snapshot.
    pub async fn with_description(
        mut self,
        network: Network,
        context: OperationContext,
        market: &str,
        store: Option<&PgStore>,
    ) -> Self {
        let mode = if self.exchange {
            ExecutionMode::Exchange
        } else {
            ExecutionMode::Paper
        };
        let description = bot_description(network, context, market, mode);
        if let Some(store) = store {
            let bot = self.lock().bot_name.clone();
            let publish = store.publish_bot_description(&bot, network, mode, &description);
            // Metadata outages must not prevent protection or offline paper spooling.
            if !matches!(
                tokio::time::timeout(std::time::Duration::from_secs(2), publish).await,
                Ok(Ok(()))
            ) {
                eprintln!("bot description publication unconfirmed");
            }
        }
        self.description = Some(description);
        self
    }

    pub fn with_audit(mut self, audit: Option<Recorder>) -> Self {
        self.audit = audit;
        self
    }

    /// Called by the exchange loop, which this server outlives when it hangs.
    pub fn record_loop(&self, now_ms: i64) {
        self.last_loop_ms.store(now_ms, Ordering::Relaxed);
    }

    pub fn audit_blocked(&self) -> bool {
        self.audit.as_ref().is_some_and(Recorder::blocked)
    }

    pub fn entry_paused(&self) -> bool {
        self.operator_paused() || self.audit_blocked()
    }

    /// Recheck the published evidence after asynchronous work and before submission.
    pub fn entries_allowed_at(&self, now_ms: i64) -> bool {
        self.entry_admission(&self.lock(), now_ms).0
    }

    pub async fn shutdown_audit(&self) {
        if let Some(audit) = &self.audit {
            audit.shutdown().await;
        }
    }

    fn lock(&self) -> MutexGuard<'_, RouterState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn update_effective_state(&self, state: Value) {
        let mut current = self.lock();
        current.effective_state = state;
        if let Some(rec) = &self.audit {
            self.record_readiness(&current, rec.now_ms());
        }
    }

    fn record_readiness(&self, state: &RouterState, now: i64) {
        if let Some(rec) = &self.audit {
            let (allowed, reason) = self.entry_admission(state, now);
            let reason = if state.stopped_by_operator {
                Some("controller_stop")
            } else if allowed {
                None
            } else {
                reason
                    .as_deref()
                    .or_else(|| {
                        state
                            .effective_state
                            .pointer("/health/reason")
                            .and_then(Value::as_str)
                    })
                    .or(Some("entries_blocked"))
            };
            rec.readiness(
                allowed && !state.stopped_by_operator,
                state.stopped_by_operator,
                reason,
            );
        }
    }

    pub fn update_portfolio(&self, portfolio: Value) {
        self.lock().portfolio = portfolio;
    }

    pub fn operator_paused(&self) -> bool {
        self.lock().stopped_by_operator
    }

    pub fn restore_operator_pause(&self, paused: bool) {
        self.lock().stopped_by_operator = paused;
    }

    pub fn settings(&self) -> Value {
        self.lock().settings.clone()
    }

    fn entry_admission(&self, state: &RouterState, now_ms: i64) -> (bool, Option<String>) {
        if self.audit_blocked() {
            return (false, Some(UNAVAILABLE.into()));
        }
        if let Some(paper) = &self.paper {
            let reason = paper.entry_block_reason();
            return (reason.is_none(), reason);
        }
        if state.stopped_by_operator {
            return (false, Some("controller_stop".into()));
        }
        if self.exchange {
            if let Some(reason) = Self::exchange_freshness_block(state, now_ms) {
                return (false, Some(reason.into()));
            }
        }
        (
            state
                .effective_state
                .get("entriesAllowed")
                .and_then(Value::as_bool)
                == Some(true),
            state
                .effective_state
                .get("pauseReason")
                .and_then(Value::as_str)
                .map(str::to_string),
        )
    }

    fn exchange_online(state: &RouterState, now_ms: i64) -> bool {
        let last = state
            .effective_state
            .pointer("/live/lastHeartbeatMs")
            .and_then(Value::as_i64);
        last.is_some_and(|last| {
            last >= 0 && last <= now_ms && now_ms - last <= EXCHANGE_FRESHNESS.max_heartbeat_age_ms
        }) && state
            .effective_state
            .pointer("/live/lease/expires_at_ms")
            .and_then(Value::as_i64)
            .is_some_and(|expiry| expiry > now_ms)
    }

    fn exchange_freshness_block(state: &RouterState, now_ms: i64) -> Option<&'static str> {
        if !Self::exchange_online(state, now_ms) {
            return Some("exchange_heartbeat_unverified");
        }
        let exposure = state.effective_state.pointer("/health/verifiedExposure");
        let Some(as_of) = exposure.and_then(|v| v.get("asOf")).and_then(Value::as_i64) else {
            return Some("reconciliation_missing");
        };
        if as_of < 0
            || as_of > now_ms
            || now_ms - as_of > EXCHANGE_FRESHNESS.max_reconciliation_age_ms
        {
            return Some("venue_reconciliation_stale");
        }
        let Some(snapshot) = exposure
            .and_then(|v| v.get("snapshot"))
            .and_then(|v| safety::ExposureSnapshot::deserialize(v).ok())
        else {
            return Some("reconciliation_missing");
        };
        // A protected open position may be resumed, but never admits another entry.
        if state.effective_state.get("entriesAllowed") == Some(&Value::Bool(true)) {
            return snapshot.entry_block_reason();
        }
        None
    }

    fn live_at(state: &RouterState, now_ms: i64) -> Value {
        let mut live = state
            .effective_state
            .get("live")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if let Some(fields) = live.as_object_mut() {
            fields.insert("online".into(), json!(Self::exchange_online(state, now_ms)));
        }
        live
    }

    fn control_live(&self, now_ms: i64) -> Value {
        if self.exchange {
            let state = self.lock();
            // `online` is also false when the exchange is down. Only the loop
            // tells whether the bot itself is stuck.
            let last_loop = self.last_loop_ms.load(Ordering::Relaxed);
            json!({"live": true, "online": Self::exchange_online(&state, now_ms),
                "lastLoopMs": Some(last_loop).filter(|at| *at > 0),
                "heartbeat": Self::live_at(&state, now_ms)})
        } else {
            // This thread answers even when the session loop is stuck.
            let last_loop = self.paper.as_ref().and_then(|paper| paper.last_loop_ms());
            json!({"live": true, "lastLoopMs": last_loop})
        }
    }

    fn control_health(&self, now_ms: i64) -> Value {
        let state = self.lock();
        let (entries_allowed, pause_reason) = self.entry_admission(&state, now_ms);
        let mut health = state
            .effective_state
            .get("health")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if let Some(audit) = &self.audit {
            health.insert("audit".into(), audit.metrics());
            if self.audit_blocked() {
                health.insert("reason".into(), json!(UNAVAILABLE));
            }
        }
        health.insert("live".to_string(), json!(true));
        if self.paper.is_some() || !entries_allowed {
            health.insert("ready".to_string(), json!(entries_allowed));
        }
        if self.paper.is_some() {
            let readiness = if entries_allowed {
                "READY"
            } else {
                "NOT_READY"
            };
            health.insert("state".to_string(), json!(readiness));
            health.insert("entriesPaused".to_string(), json!(!entries_allowed));
        }
        if self.exchange {
            health.insert(
                "online".into(),
                json!(Self::exchange_online(&state, now_ms)),
            );
            health.insert(
                "state".into(),
                json!(if entries_allowed {
                    "READY"
                } else {
                    "NOT_READY"
                }),
            );
            if let Some(reason) = pause_reason.as_ref() {
                health.insert("reason".into(), json!(reason));
            }
        }
        let mut body = state.effective_state.clone();
        if let Some(object) = body.as_object_mut() {
            if self.exchange {
                object.insert("live".into(), Self::live_at(&state, now_ms));
                if !entries_allowed {
                    let reason = pause_reason
                        .as_deref()
                        .or_else(|| health.get("reason").and_then(Value::as_str))
                        .unwrap_or("entries_blocked");
                    object.insert(
                        "readiness".into(),
                        json!({"state": "not_ready", "reason": reason}),
                    );
                }
            }
            object.insert("entriesAllowed".to_string(), json!(entries_allowed));
            object.insert("pauseReason".to_string(), json!(pause_reason));
            object.insert("health".to_string(), Value::Object(health));
            object.insert("botName".to_string(), json!(state.bot_name));
            if let Some(description) = &self.description {
                object.insert("description".into(), json!(description));
            }
        }
        body
    }

    pub(crate) fn control_status(&self, now_ms: i64) -> StatusSnapshot {
        let state = self.lock();
        let (entries_allowed, _) = self.entry_admission(&state, now_ms);
        let owner_online = if self.exchange && Self::exchange_online(&state, now_ms) {
            Observation::Yes
        } else {
            // Stale or absent evidence cannot establish that the owner is offline.
            Observation::Unknown
        };
        let operator_paused = if self.paper.is_some() {
            // Paper session events can change the runtime without updating this flag.
            Observation::Unknown
        } else {
            observation(Some(state.stopped_by_operator))
        };
        let (ready, entries) = if state.effective_state.is_object() {
            let ready = if self.paper.is_some() || !entries_allowed {
                Some(entries_allowed)
            } else {
                state
                    .effective_state
                    .pointer("/health/ready")
                    .and_then(Value::as_bool)
            };
            (observation(ready), observation(Some(entries_allowed)))
        } else {
            (Observation::Unknown, Observation::Unknown)
        };
        StatusSnapshot {
            process_live: true,
            owner_online,
            ready,
            entries_allowed: entries,
            operator_paused,
        }
    }

    pub(crate) fn control_portfolio(&self) -> PortfolioSnapshot {
        let state = self.lock();
        let reason = match state.portfolio.get("reason").and_then(Value::as_str) {
            Some("not_evaluated") => PortfolioReason::NotEvaluated,
            Some("risk_intervention") => PortfolioReason::RiskIntervention,
            _ => PortfolioReason::Unknown,
        };
        PortfolioSnapshot {
            allowed: observation(state.portfolio.get("allowed").and_then(Value::as_bool)),
            reason,
            fresh: Observation::Unknown,
            exposure_known: Observation::Unknown,
            protection_known: Observation::Unknown,
        }
    }

    /// Handle one controller request, returning `(status_code, body)`.
    pub async fn handle(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        now_ms: i64,
    ) -> (u16, Value) {
        match (method, path) {
            ("GET", "/live") => (200, self.control_live(now_ms)),
            ("GET", "/health") => (200, self.control_health(now_ms)),
            ("POST", "/start") => {
                let mut state = self.lock();
                if self.exchange {
                    if let Some(reason) = Self::exchange_freshness_block(&state, now_ms) {
                        return (
                            409,
                            json!({"started": false, "entriesAllowed": false, "pauseReason": reason}),
                        );
                    }
                }
                if let Some(paper) = &self.paper {
                    paper.set_entries_paused(false, None);
                }
                state.stopped_by_operator = false;
                if let Some(audit) = &self.audit {
                    audit.command(
                        false,
                        body.and_then(|v| v.get("reason")).and_then(Value::as_str),
                    );
                }
                let (entries_allowed, pause_reason) = self.entry_admission(&state, now_ms);
                self.record_readiness(&state, now_ms);
                (
                    200,
                    json!({"started": true, "entriesAllowed": entries_allowed, "pauseReason": pause_reason}),
                )
            }
            ("POST", "/stop") => {
                let mut state = self.lock();
                if let Some(paper) = &self.paper {
                    paper.set_entries_paused(true, Some("controller_stop"));
                }
                state.stopped_by_operator = true;
                if let Some(audit) = &self.audit {
                    audit.command(
                        true,
                        body.and_then(|v| v.get("reason")).and_then(Value::as_str),
                    );
                }
                self.record_readiness(&state, now_ms);
                (
                    200,
                    json!({"stopped": true, "entriesAllowed": false, "pauseReason": "controller_stop"}),
                )
            }
            ("GET", "/settings") => {
                let state = self.lock();
                (200, json!({"settings": state.settings}))
            }
            ("PUT", "/settings") | ("POST", "/settings") => {
                self.update_settings(body, now_ms).await
            }
            ("GET", "/status.portfolio") => {
                let state = self.lock();
                (200, json!({"portfolio": state.portfolio}))
            }
            _ => (404, json!({"error": "not_found"})),
        }
    }

    async fn update_settings(&self, body: Option<&Value>, now_ms: i64) -> (u16, Value) {
        let Some(body) = body else {
            return (400, json!({"error": "missing_settings_payload"}));
        };
        let Some(original) = body.get("original") else {
            return (400, json!({"error": "original_settings_required"}));
        };
        let Some(replacement) = body.get("settings") else {
            return (400, json!({"error": "settings_required"}));
        };
        // Exchange-provided values are read-only.
        const READ_ONLY: &[&str] = &[
            "exchangeBalances",
            "marketData",
            "positions",
            "fees",
            "funding",
            "exchange",
        ];
        if let Some(object) = replacement.as_object() {
            if object.keys().any(|key| READ_ONLY.contains(&key.as_str())) {
                return (400, json!({"error": "exchange_provided_values_read_only"}));
            }
        }
        let bot_name = {
            let state = self.lock();
            if &state.settings != original {
                return (409, json!({"error": "settings_conflict"}));
            }
            if self.exchange {
                if ["bot_name", "market", "network", "capital"]
                    .iter()
                    .any(|field| original.get(field) != replacement.get(field))
                    || [
                        "/strategy/entry_timeframe",
                        "/strategy/trend_timeframe",
                        "/risk/slippage_bps",
                        "/risk/max_clock_skew_ms",
                    ]
                    .iter()
                    .any(|field| original.pointer(field) != replacement.pointer(field))
                {
                    return (
                        409,
                        json!({"error": "exchange_scope_change_requires_reconfiguration"}),
                    );
                }
                let risk_valid = replacement
                    .get("risk")
                    .cloned()
                    .and_then(|value| serde_json::from_value::<risk_engine::RiskConfig>(value).ok())
                    .is_some_and(|config| risk_engine::PerpetualRisk::new(config, 30_000).is_ok());
                let portfolio_valid = replacement
                    .get("portfolio_limits")
                    .cloned()
                    .and_then(|value| {
                        serde_json::from_value::<risk_engine::AccountRiskLimits>(value).ok()
                    })
                    .is_some();
                if !risk_valid || !portfolio_valid {
                    return (400, json!({"error": "invalid_exchange_risk_settings"}));
                }
            }
            state.bot_name.clone()
        };
        if let Some(store) = &self.store {
            match store
                .update_bot_settings_guarded(&bot_name, original, replacement, now_ms)
                .await
            {
                Ok(true) => {}
                Ok(false) => return (409, json!({"error": "settings_conflict"})),
                Err(error) => {
                    return (
                        503,
                        json!({"error": "settings_store_unavailable", "detail": error.to_string()}),
                    )
                }
            }
        }
        let mut state = self.lock();
        if &state.settings != original {
            return (409, json!({"error": "settings_conflict"}));
        }
        state.settings = replacement.clone();
        if let Some(audit) = &self.audit {
            audit.changed(original, replacement);
        }
        (200, json!({"saved": true, "settings": state.settings}))
    }
}

fn unix_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn status_code(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

async fn dispatch(
    State(router): State<Arc<ControllerRouter>>,
    method: Method,
    uri: Uri,
    body: Bytes,
) -> Response {
    let parsed = if body.is_empty() {
        None
    } else {
        match serde_json::from_slice::<Value>(&body) {
            Ok(value) => Some(value),
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "invalid_json"})),
                )
                    .into_response();
            }
        }
    };
    let (status, response) = router
        .handle(method.as_str(), uri.path(), parsed.as_ref(), unix_now_ms())
        .await;
    (status_code(status), Json(response)).into_response()
}

async fn not_found() -> Response {
    (StatusCode::NOT_FOUND, Json(json!({"error": "not_found"}))).into_response()
}

/// Build the axum application for the controller contract.
pub fn controller_application(router: Arc<ControllerRouter>) -> Router {
    Router::new()
        .route("/health", get(dispatch))
        .route("/live", get(dispatch))
        .route("/start", post(dispatch))
        .route("/stop", post(dispatch))
        .route("/settings", get(dispatch).put(dispatch).post(dispatch))
        .route("/status.portfolio", get(dispatch))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(router)
}

/// Running controller HTTP server bound on a dedicated Tokio runtime thread.
pub struct ControllerServer {
    address: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl ControllerServer {
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn local_url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Trigger graceful shutdown and wait for the listener thread.
    pub fn shutdown(&mut self) {
        if let Some(sender) = self.shutdown.take() {
            let _ = sender.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for ControllerServer {
    fn drop(&mut self) {
        if let Some(sender) = self.shutdown.take() {
            let _ = sender.send(());
        }
    }
}

/// Serve the axum application on an already-bound Tokio listener.
pub async fn serve(listener: TcpListener, router: Arc<ControllerRouter>) -> Result<(), String> {
    axum::serve(listener, controller_application(router))
        .await
        .map_err(|error| format!("controller HTTP server failed: {error}"))
}

/// Bind and start the axum controller HTTP server on a dedicated background
/// thread. Returns a handle exposing the bound address and graceful shutdown.
pub fn spawn_controller_server(
    listen_addr: &str,
    router: Arc<ControllerRouter>,
) -> Result<ControllerServer, String> {
    let listener = std::net::TcpListener::bind(listen_addr)
        .map_err(|error| format!("bind controller listener {listen_addr}: {error}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|error| format!("configure controller listener: {error}"))?;
    let address = listener
        .local_addr()
        .map_err(|error| format!("controller listener address: {error}"))?;
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let join = std::thread::Builder::new()
        .name("controller-http".to_string())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                if let Ok(listener) = TcpListener::from_std(listener) {
                    let application = controller_application(router);
                    let _ = axum::serve(listener, application)
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                }
            });
        })
        .map_err(|error| format!("spawn controller listener thread: {error}"))?;
    Ok(ControllerServer {
        address,
        shutdown: Some(shutdown_tx),
        join: Some(join),
    })
}

#[cfg(test)]
#[allow(clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn exchange() -> ControllerRouter {
        ControllerRouter {
            exchange: true,
            ..ControllerRouter::new("example", json!({}), None, None)
        }
    }

    #[tokio::test]
    async fn description_tracks_the_running_adapter_across_health_updates() {
        let paper = ControllerRouter::new(
            "example",
            json!({"execution":{"mode":"exchange"}}),
            None,
            None,
        );
        for (router, context, execution) in [
            (paper, OperationContext::Perpetual, "paper simulation"),
            (exchange(), OperationContext::Perpetual, "testnet orders"),
            (exchange(), OperationContext::Spot, "observation only"),
        ] {
            let router = router
                .with_description(Network::Testnet, context, "ETH", None)
                .await;
            router.update_effective_state(json!({"description": {"execution": "obsolete"}}));
            let (_, health) = router.handle("GET", "/health", None, 100).await;
            let description = &health["description"];
            assert!(description["execution"]
                .as_str()
                .is_some_and(|s| s.contains(execution)));
            assert!(description["market"]
                .as_str()
                .is_some_and(|s| s.contains("ETH")));
            assert_eq!(description["network"], "Testnet");
            assert_eq!(description["venue"], "Hyperliquid");
        }
    }

    fn published(heartbeat: i64, expiry: i64, observed: i64) -> Value {
        let snapshot = safety::ExposureSnapshot {
            status: safety::ExposureStatus::Flat,
            venue_size: Some(0.0),
            journal_size: Some(0.0),
            protection: safety::Protection::default(),
            accounting_pending: false,
            orders_verified: true,
            residual_orders: false,
            detail: "flat".into(),
        };
        json!({
            "live": {"online": true, "lastHeartbeatMs": heartbeat, "lease": {"expires_at_ms": expiry}},
            "health": {"ready": true, "online": true, "state": "READY",
                "verifiedExposure": {"asOf": observed, "snapshot": snapshot}},
            "entriesAllowed": true, "readiness": {"state": "ready_for_entries"}
        })
    }

    #[tokio::test]
    async fn control_status_treats_stale_owner_evidence_as_unknown() {
        let router = std::sync::Arc::new(exchange());
        let service = crate::control::ControlService::new(router.clone());
        let now = 100_000;
        router.update_effective_state(published(now - 1, now + 1, now - 1));
        let fresh = service.status(now);
        assert_eq!(fresh.owner_online, Observation::Yes);
        assert_eq!(fresh.entries_allowed, Observation::Yes);
        let stale = service.status(now + 1);
        assert_eq!(stale.owner_online, Observation::Unknown);
        assert_eq!(stale.entries_allowed, Observation::No);
        let (_, http) = router.handle("GET", "/health", None, now + 1).await;
        assert_eq!(http["entriesAllowed"], false);
    }

    #[tokio::test]
    async fn expired_lease_rejects_play_without_releasing_operator_stop() {
        let router = exchange();
        let now = 100_000;
        router.update_effective_state(published(now - 1, now, now - 1));
        assert!(router.entries_allowed_at(now - 1));
        assert!(!router.entries_allowed_at(now));
        let (_, live) = router.handle("GET", "/live", None, now).await;
        assert_eq!(live["online"], false);
        assert_eq!(live["heartbeat"]["online"], false);
        let (_, health) = router.handle("GET", "/health", None, now).await;
        assert_eq!(health["live"]["online"], false);
        assert_eq!(health["health"]["online"], false);
        assert_eq!(health["readiness"]["state"], "not_ready");
        router.restore_operator_pause(true);
        let (code, start) = router.handle("POST", "/start", None, now).await;
        assert_eq!(code, 409);
        assert_eq!(start["started"], false);
        assert!(router.operator_paused());
    }

    #[tokio::test]
    async fn restart_needs_fresh_exposure_even_with_a_new_heartbeat() {
        let router = exchange();
        let now = 100_000;
        assert!(!router.entries_allowed_at(now));
        let mut status = published(now, now + 60_000, now);
        status["health"]["verifiedExposure"] = Value::Null;
        router.update_effective_state(status);
        assert!(!router.entries_allowed_at(now));
        let oldest = now - EXCHANGE_FRESHNESS.max_reconciliation_age_ms;
        router.update_effective_state(published(now, now + 60_000, oldest));
        assert!(router.entries_allowed_at(now));
        let (_, body) = router.handle("GET", "/health", None, now + 1).await;
        assert_eq!(body["health"]["online"], true);
        assert_eq!(body["health"]["ready"], false);
        assert_eq!(body["health"]["reason"], "venue_reconciliation_stale");
        assert_eq!(body["entriesAllowed"], false);
        assert!(!router.entries_allowed_at(now + 1));
        assert_eq!(router.handle("POST", "/start", None, now + 1).await.0, 409);
        router.update_effective_state(published(now, now + 60_000, now + 2));
        assert!(!router.entries_allowed_at(now + 1));
        router.update_effective_state(published(now, now + 60_000, now));
        assert_eq!(router.handle("POST", "/start", None, now + 1).await.0, 200);
        assert!(router.entries_allowed_at(now + 1));
        assert!(!router.entries_allowed_at(now + EXCHANGE_FRESHNESS.max_heartbeat_age_ms + 1));
    }
}
