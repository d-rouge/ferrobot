//! Controller HTTP contract (`/health`, `/live`, `/start`, `/stop`,
//! `/settings`, `/status.portfolio`) served through `axum` and Tokio. The
//! request semantics stay in [`ControllerRouter::handle`] so unit tests can
//! exercise them directly while production traffic goes through the axum
//! router with body limits and graceful shutdown.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use telemetry::MongoStore;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::paper_runtime::PaperRuntime;
use crate::recorder::{Recorder, UNAVAILABLE};

const MAX_BODY_BYTES: usize = 1_048_576;

struct RouterState {
    bot_name: String,
    settings: Value,
    effective_state: Value,
    portfolio: Value,
    stopped_by_operator: bool,
}

pub struct ControllerRouter {
    state: Mutex<RouterState>,
    store: Option<MongoStore>,
    paper: Option<Arc<PaperRuntime>>,
    exchange: bool,
    audit: Option<Recorder>,
}

impl ControllerRouter {
    pub fn new(
        bot_name: &str,
        settings: Value,
        store: Option<MongoStore>,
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
            audit: None,
        }
    }

    pub fn exchange(bot_name: &str, settings: Value, store: MongoStore) -> Self {
        Self {
            exchange: true,
            ..Self::new(bot_name, settings, Some(store), None)
        }
    }

    pub fn with_audit(mut self, audit: Option<Recorder>) -> Self {
        self.audit = audit;
        self
    }

    pub fn audit_blocked(&self) -> bool {
        self.audit.as_ref().is_some_and(Recorder::blocked)
    }

    pub fn entry_paused(&self) -> bool {
        self.operator_paused() || self.audit_blocked()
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
        if self.exchange && !Self::exchange_online(state, now_ms) {
            return (false, Some("exchange_heartbeat_unverified".into()));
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
        last.is_some_and(|last| last >= 0 && last <= now_ms && now_ms - last <= 15_000)
            && state
                .effective_state
                .pointer("/live/lease/expires_at_ms")
                .and_then(Value::as_i64)
                .is_some_and(|expiry| expiry > now_ms)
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
            ("GET", "/live") if self.exchange => {
                let state = self.lock();
                (
                    200,
                    json!({"live": true, "online": Self::exchange_online(&state, now_ms),
                    "heartbeat": state.effective_state.get("live")}),
                )
            }
            ("GET", "/live") => (200, json!({"live": true})),
            ("GET", "/health") => {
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
                    object.insert("entriesAllowed".to_string(), json!(entries_allowed));
                    object.insert("pauseReason".to_string(), json!(pause_reason));
                    object.insert("health".to_string(), Value::Object(health));
                    object.insert("botName".to_string(), json!(state.bot_name));
                }
                (200, body)
            }
            ("POST", "/start") => {
                let mut state = self.lock();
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
