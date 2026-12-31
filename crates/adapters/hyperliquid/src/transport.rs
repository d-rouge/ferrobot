//! WebSocket-first connection management for Hyperliquid, built on `hypersdk`.
//!
//! The transport owns one `hypersdk` WebSocket connection and multiplexes every
//! request over it:
//!
//! * **Reads** are posted through the socket (`PostRequest::Info`) with bounded
//!   retries and exponential backoff; when the socket cannot serve the request
//!   the same body is sent to the HTTP `/info` endpoint (configurable).
//! * **Signed actions** are signed by `hypersdk` (EIP-712) and posted as
//!   `PostRequest::Action`. A signed action carries a unique nonce, so the HTTP
//!   fallback can safely resend the *same* request: the venue rejects a replayed
//!   nonce instead of executing it twice.
//! * **Subscriptions** are registered once and replayed by `hypersdk` after a
//!   reconnect. This module routes each message to the subscribers that asked
//!   for it and unsubscribes when the last subscriber goes away.
//!
//! Robustness properties:
//!
//! * `hypersdk` reconnects internally with capped backoff and a ping/pong
//!   watchdog. This supervisor adds an outer loop that rebuilds the whole
//!   connection if the event stream ends or if live requests keep timing out
//!   ([`ConnectionConfig::force_reconnect_after_timeouts`]).
//! * Pending requests are failed explicitly on disconnect instead of hanging
//!   forever; every request also has a hard timeout.
//! * Request ids are monotonic, replies are correlated by id, and a dropped
//!   caller removes its own pending entry (no leaks).
//! * Nothing here panics on venue input: malformed replies become
//!   [`TransportError::Malformed`], never a crash.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use futures::StreamExt;
use hypersdk::hypercore::types::{
    Action, ActionRequest, BasicOrder, Candle, ClearinghouseState, Fill, Incoming, L2Book,
    PostRequest, PostResponsePayload, Response, Subscription, UserFundingEntry,
};
use hypersdk::hypercore::ws::{ConnectionHandle, ConnectionStream, Event};
use hypersdk::hypercore::{
    self, AbstractionMode, CandleInterval, Chain, Cloid, HttpClient, PerpMarket, PrivateKeySigner,
    WebSocket,
};
use hypersdk::Address;
use hypersdk::Decimal;
use secrecy::{ExposeSecret, SecretString};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch};
use url::Url;

use exchange_port::{ExchangeError, WriteError};

mod error;
mod info;
mod limits;
mod messages;
mod routing;
mod signer;
mod supervisor;

pub use error::TransportError;
use info::*;
pub(crate) use limits::*;
use messages::*;
pub use routing::SubscriptionLease;
use routing::*;
use signer::*;
pub use supervisor::backoff_delay;
use supervisor::*;

/// Current lifecycle state of the managed connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// No socket is open; requests fall back to HTTP (or fail).
    Disconnected,
    /// The socket is open and subscriptions are live.
    Connected,
}

impl core::fmt::Display for ConnectionState {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::Disconnected => "disconnected",
            Self::Connected => "connected",
        })
    }
}

/// Timeouts, retry budget and reconnect policy.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Hard timeout for one request/reply round trip over the socket.
    pub request_timeout: Duration,
    /// How long a request waits for the socket before using HTTP.
    pub connect_wait: Duration,
    /// Socket reads attempted before falling back to HTTP.
    pub retry_attempts: u32,
    /// First retry delay; doubled per attempt.
    pub retry_base_delay: Duration,
    /// Upper bound for a retry delay.
    pub retry_max_delay: Duration,
    /// Send reads over HTTP when the socket cannot serve them.
    pub http_fallback: bool,
    /// Delay before rebuilding the whole connection after a forced reconnect.
    pub reconnect_base_delay: Duration,
    /// Upper bound for the outer reconnect delay.
    pub reconnect_max_delay: Duration,
    /// Consecutive request timeouts that trigger a full connection rebuild.
    pub force_reconnect_after_timeouts: u64,
    /// TCP connect timeout for the HTTP fallback client.
    pub connect_timeout: Duration,
    /// Overall budget for one logical operation (all retries and fallback).
    pub operation_timeout: Duration,
    /// Maximum concurrent request/reply operations.
    pub max_inflight_requests: usize,
    /// Maximum queued request/reply waiters.
    pub max_pending_requests: usize,
    /// Maximum live subscription routes.
    pub max_routes: usize,
    /// Per-route buffer for subscription messages.
    pub route_buffer: usize,
    /// Token-bucket capacity for venue request weight (0 disables the bucket).
    pub rate_limit_capacity: f64,
    /// Token-bucket refill per second (request weight).
    pub rate_limit_refill_per_second: f64,
    /// Share that bucket with every process that names the same file.
    pub rate_limit_file: Option<std::path::PathBuf>,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(5),
            connect_wait: Duration::from_secs(2),
            retry_attempts: 2,
            retry_base_delay: Duration::from_millis(250),
            retry_max_delay: Duration::from_secs(2),
            http_fallback: true,
            reconnect_base_delay: Duration::from_millis(500),
            reconnect_max_delay: Duration::from_secs(5),
            force_reconnect_after_timeouts: 3,
            connect_timeout: Duration::from_secs(5),
            operation_timeout: Duration::from_secs(20),
            max_inflight_requests: 32,
            max_pending_requests: 128,
            max_routes: 128,
            route_buffer: 256,
            rate_limit_capacity: 120.0,
            rate_limit_refill_per_second: 20.0,
            rate_limit_file: None,
        }
    }
}

/// The Hyperliquid endpoints the transport talks to.
#[derive(Debug, Clone)]
pub struct Endpoints {
    /// HTTP base (`/info` and `/exchange` are appended).
    pub base: Url,
    /// WebSocket endpoint, including the `/ws` path.
    pub websocket: Url,
}

impl Endpoints {
    /// Production endpoints for the chain.
    pub fn for_chain(chain: Chain) -> Self {
        if chain.is_mainnet() {
            Self {
                base: hypercore::mainnet_url(),
                websocket: hypercore::mainnet_websocket_url(),
            }
        } else {
            Self {
                base: hypercore::testnet_url(),
                websocket: hypercore::testnet_websocket_url(),
            }
        }
    }

    /// Testnet at its public address.
    pub fn testnet() -> Self {
        Self::for_chain(Chain::Testnet)
    }

    /// The API at another HTTP address, with the WebSocket under `/ws`.
    pub fn at(base: &str) -> Result<Self, ExchangeError> {
        let invalid = || ExchangeError::MalformedInput {
            message: "the API address must be http://HOST or https://HOST".into(),
        };
        let base: Url = base.parse().map_err(|_| invalid())?;
        let scheme = match base.scheme() {
            "http" => "ws",
            "https" => "wss",
            _ => return Err(invalid()),
        };
        if base.path() != "/" || base.query().is_some() {
            return Err(invalid());
        }
        let mut websocket = base.join("ws").map_err(|_| invalid())?;
        websocket.set_scheme(scheme).map_err(|()| invalid())?;
        Ok(Self { base, websocket })
    }

    /// Explicit endpoints (custom node, proxy or test server).
    pub fn new(base: Url, websocket: Url) -> Self {
        Self { base, websocket }
    }
}

/// A point-in-time view of the transport's health, suitable for telemetry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionHealth {
    pub state: ConnectionState,
    pub connects: u64,
    pub disconnects: u64,
    pub reconnects: u64,
    pub requests_sent: u64,
    pub requests_failed: u64,
    pub retries: u64,
    pub http_fallbacks: u64,
    pub throttled: u64,
    pub pending_requests: usize,
    pub last_error: Option<String>,
    pub last_error_class: Option<domain::model::ConnectionFailure>,
    /// Distinct venue messages missing from the known-message table, oldest
    /// first and bounded. They are classified as plain refusals.
    pub unrecognized_errors: Vec<String>,
}

impl ConnectionHealth {
    pub fn snapshot(&self, as_of_ms: i64) -> domain::model::ConnectionSnapshot {
        domain::model::ConnectionSnapshot {
            as_of_ms,
            connected: self.state == ConnectionState::Connected,
            connects: self.connects,
            disconnects: self.disconnects,
            reconnects: self.reconnects,
            requests_sent: self.requests_sent,
            requests_failed: self.requests_failed,
            retries: self.retries,
            http_fallbacks: self.http_fallbacks,
            throttled: self.throttled,
            pending_requests: self.pending_requests as u64,
            last_error: self.last_error_class,
            unrecognized_errors: self.unrecognized_errors.len() as u64,
        }
    }
}

#[derive(Default)]
struct Stats {
    connects: AtomicU64,
    disconnects: AtomicU64,
    reconnects: AtomicU64,
    requests_sent: AtomicU64,
    requests_failed: AtomicU64,
    retries: AtomicU64,
    http_fallbacks: AtomicU64,
    throttled: AtomicU64,
    consecutive_timeouts: AtomicU64,
    last_error: Mutex<Option<(domain::model::ConnectionFailure, String)>>,
    unrecognized_errors: Mutex<Vec<String>>,
}

struct Route {
    id: u64,
    subscription: Subscription,
    sender: mpsc::Sender<Incoming>,
}

type Reply = Result<PostResponsePayload, TransportError>;

struct Inner {
    chain: Chain,
    endpoints: Endpoints,
    config: ConnectionConfig,
    signer: Option<PrivateKeySigner>,
    account: Address,
    nonces: Arc<hypercore::NonceHandler>,
    _signer_lock: Option<Arc<std::fs::File>>,
    http: HttpClient,
    raw_http: reqwest::Client,
    state_tx: watch::Sender<ConnectionState>,
    handle: Mutex<Option<ConnectionHandle>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Reply>>>,
    routes: Mutex<Vec<Route>>,
    next_request_id: AtomicU64,
    next_route_id: AtomicU64,
    stats: Stats,
    shutdown_tx: watch::Sender<bool>,
    closed: AtomicBool,
    force_tx: watch::Sender<u64>,
    generation: AtomicU64,
    inflight: tokio::sync::Semaphore,
    action_inflight: tokio::sync::Semaphore,
    bucket: Mutex<TokenBucket>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        let _ = self.shutdown_tx.send(true);
        let generation = *self.force_tx.borrow();
        let _ = self.force_tx.send(generation.saturating_add(1));
    }
}

/// A WebSocket-first Hyperliquid transport with HTTP fallback.
///
/// Cheap to clone; every clone shares the same socket and supervisor.
#[derive(Clone)]
pub struct HyperliquidConnection {
    inner: Arc<Inner>,
}

impl HyperliquidConnection {
    /// Create the connection manager and start the background supervisor.
    ///
    /// Must be called inside a Tokio runtime: the socket task is spawned on it.
    /// The agent key is parsed once and never logged.
    pub fn new(
        chain: Chain,
        account: Address,
        agent_secret: &SecretString,
        endpoints: Endpoints,
        config: ConnectionConfig,
    ) -> Result<Self, ExchangeError> {
        let signer =
            agent_secret
                .expose_secret()
                .parse()
                .map_err(|_| ExchangeError::MalformedInput {
                    message: "invalid Hyperliquid agent key".into(),
                })?;
        Self::connect(chain, account, Some(signer), endpoints, config)
    }

    pub(crate) fn connect(
        chain: Chain,
        account: Address,
        signer: Option<PrivateKeySigner>,
        endpoints: Endpoints,
        config: ConnectionConfig,
    ) -> Result<Self, ExchangeError> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(ExchangeError::MalformedInput {
                message: "HyperliquidConnection must be created inside a Tokio runtime".to_string(),
            });
        }

        let signer_address = signer
            .as_ref()
            .map(PrivateKeySigner::address)
            .unwrap_or_default();

        let signer_lock = if signer.is_some() {
            let directory = std::env::var_os("ROBOPER_SIGNER_LOCK_DIR")
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| std::env::temp_dir().join("roboperp-signer-locks"));
            Some(lock_signer(&directory, chain, signer_address)?)
        } else {
            None
        };
        let raw_http = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .connect_timeout(config.connect_timeout)
            // A redirect must never carry a signed action to another host.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| ExchangeError::Transport {
                message: format!("unable to build the HTTP fallback client: {error}"),
            })?;

        let http = HttpClient::new(chain)
            .with_url(endpoints.base.clone())
            .with_http_client(raw_http.clone());

        let (state_tx, _state_rx) = watch::channel(ConnectionState::Disconnected);
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let (force_tx, _force_rx) = watch::channel(0_u64);
        let max_inflight = config.max_inflight_requests.max(1);
        let max_actions = (max_inflight / 4).max(1);
        let mut bucket = TokenBucket::new(
            config.rate_limit_capacity,
            config.rate_limit_refill_per_second,
        );
        if let Some(file) = &config.rate_limit_file {
            bucket = bucket
                .share(file)
                .map_err(|error| ExchangeError::Transport {
                    message: format!("unable to open the shared request budget: {error}"),
                })?;
        }

        let inner = Arc::new(Inner {
            chain,
            endpoints,
            config,
            signer,
            account,
            nonces: shared_nonces(chain, signer_address),
            _signer_lock: signer_lock,
            http,
            raw_http,
            state_tx,
            handle: Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
            routes: Mutex::new(Vec::new()),
            next_request_id: AtomicU64::new(1),
            next_route_id: AtomicU64::new(1),
            stats: Stats::default(),
            shutdown_tx,
            closed: AtomicBool::new(false),
            force_tx,
            generation: AtomicU64::new(0),
            inflight: tokio::sync::Semaphore::new(max_inflight),
            action_inflight: tokio::sync::Semaphore::new(max_actions),
            bucket: Mutex::new(bucket),
        });

        spawn_supervisor(&inner);

        Ok(Self { inner })
    }

    /// The account address this transport reports on.
    pub fn account(&self) -> Address {
        self.inner.account
    }

    /// The agent address derived from the signing key.
    pub fn agent_address(&self) -> Option<Address> {
        self.inner.signer.as_ref().map(PrivateKeySigner::address)
    }

    fn signer(&self) -> Result<&PrivateKeySigner, TransportError> {
        self.inner
            .signer
            .as_ref()
            .ok_or_else(|| TransportError::Signing {
                message: "paper transport cannot sign or submit actions".into(),
            })
    }

    /// The chain (selects the EIP-712 domain).
    pub fn chain(&self) -> Chain {
        self.inner.chain
    }

    /// Current connection state.
    pub fn state(&self) -> ConnectionState {
        *self.inner.state_tx.borrow()
    }

    /// Watch connection state transitions (used by market-data consumers).
    pub fn state_receiver(&self) -> watch::Receiver<ConnectionState> {
        self.inner.state_tx.subscribe()
    }

    /// Whether the socket is currently open.
    pub fn is_connected(&self) -> bool {
        self.state() == ConnectionState::Connected
    }

    /// Snapshot of connection counters and the last error.
    pub fn health(&self) -> ConnectionHealth {
        let error = lock(&self.inner.stats.last_error).clone();
        ConnectionHealth {
            state: self.state(),
            connects: self.inner.stats.connects.load(Ordering::Relaxed),
            disconnects: self.inner.stats.disconnects.load(Ordering::Relaxed),
            reconnects: self.inner.stats.reconnects.load(Ordering::Relaxed),
            requests_sent: self.inner.stats.requests_sent.load(Ordering::Relaxed),
            requests_failed: self.inner.stats.requests_failed.load(Ordering::Relaxed),
            retries: self.inner.stats.retries.load(Ordering::Relaxed),
            http_fallbacks: self.inner.stats.http_fallbacks.load(Ordering::Relaxed),
            throttled: self.inner.stats.throttled.load(Ordering::Relaxed),
            pending_requests: lock(&self.inner.pending).len(),
            last_error_class: error.as_ref().map(|e| e.0),
            last_error: error.map(|e| e.1),
            unrecognized_errors: lock(&self.inner.stats.unrecognized_errors).clone(),
        }
    }

    /// Remember a venue refusal whose wording is not in the known table.
    pub(crate) fn note_venue_error(&self, message: &str) {
        note_unrecognized(&self.inner, message);
    }

    /// Wait up to `timeout` for the socket to become ready.
    pub async fn wait_connected(&self, timeout: Duration) -> bool {
        if self.is_connected() {
            return true;
        }
        let mut rx = self.inner.state_tx.subscribe();
        let ready = tokio::time::timeout(timeout, async {
            loop {
                if *rx.borrow_and_update() == ConnectionState::Connected {
                    return true;
                }
                if rx.changed().await.is_err() {
                    return false;
                }
            }
        })
        .await;
        matches!(ready, Ok(true))
    }

    /// Ask the supervisor to rebuild the socket from scratch.
    ///
    /// In-flight requests fail with [`TransportError::Disconnected`]; callers
    /// retry (reads) or reconcile by client order id (actions).
    pub fn force_reconnect(&self) {
        force_reconnect(&self.inner);
    }

    /// Close the transport and stop the supervisor.
    ///
    /// New requests are refused, pending replies and subscription streams are
    /// closed, and no HTTP fallback is attempted afterwards.
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        let _ = self.inner.shutdown_tx.send(true);
        // These requests were already queued, so the venue may have seen them.
        // `Shutdown` is reserved for requests that were never sent.
        fail_all_pending(&self.inner, TransportError::Disconnected);
        lock(&self.inner.routes).clear();
    }

    /// Wait for a request slot, with a bounded wait.
    ///
    /// Actions have their own reserve so reconciliation, cancels and
    /// risk-reducing orders cannot be starved by a burst of reads.
    async fn acquire(
        &self,
        action: bool,
    ) -> Result<tokio::sync::SemaphorePermit<'_>, TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Shutdown);
        }
        let semaphore = if action {
            &self.inner.action_inflight
        } else {
            &self.inner.inflight
        };
        match tokio::time::timeout(self.inner.config.operation_timeout, semaphore.acquire()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(TransportError::Shutdown),
            Err(_) => Err(TransportError::Busy {
                message: "too many in-flight requests".to_string(),
            }),
        }
    }

    /// How much of the request budget is left, from 0 to 1.
    pub fn request_budget(&self) -> f64 {
        lock(&self.inner.bucket).available()
    }

    /// Set part of the request budget aside, so that the requests that follow are
    /// not held up. False when it is not there yet. Give back the rest with
    /// [`Self::release_budget`].
    pub fn reserve_budget(&self, weight: f64) -> bool {
        lock(&self.inner.bucket).prepay(weight)
    }

    /// Give back what is left of [`Self::reserve_budget`].
    pub fn release_budget(&self) {
        lock(&self.inner.bucket).refund();
    }

    /// Consume venue request weight, waiting for the bucket to refill.
    async fn acquire_weight(&self, weight: f64) -> Result<(), TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Shutdown);
        }
        let deadline = std::time::Instant::now()
            .checked_add(self.inner.config.operation_timeout)
            .ok_or_else(|| TransportError::Busy {
                message: "invalid venue request weight deadline".to_string(),
            })?;
        loop {
            let wait = {
                let mut bucket = lock(&self.inner.bucket);
                bucket.try_take(weight)
            };
            let Some(wait) = wait else {
                return Ok(());
            };
            if wait > deadline.saturating_duration_since(std::time::Instant::now()) {
                return Err(TransportError::Busy {
                    message: "venue request weight budget exhausted".to_string(),
                });
            }
            self.inner.stats.throttled.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(wait.min(Duration::from_millis(200))).await;
            if self.inner.closed.load(Ordering::SeqCst) {
                return Err(TransportError::Shutdown);
            }
        }
    }

    /// POST an `/info` body over the socket, with retries and HTTP fallback.
    ///
    /// The whole operation (all retries + fallback) has a single budget:
    /// [`ConnectionConfig::operation_timeout`].
    pub async fn info(&self, body: Value) -> Result<Value, TransportError> {
        let _permit = self.acquire(false).await?;
        let operation = async {
            let mut last = TransportError::NotConnected;
            let attempts = self.inner.config.retry_attempts.max(1);

            for attempt in 1..=attempts {
                if self.inner.closed.load(Ordering::SeqCst) {
                    return Err(TransportError::Shutdown);
                }
                if attempt > 1 {
                    self.inner.stats.retries.fetch_add(1, Ordering::Relaxed);
                    let delay = jittered_delay(
                        self.inner.config.retry_base_delay,
                        self.inner.config.retry_max_delay,
                        attempt,
                        self.inner.next_request_id.load(Ordering::Relaxed),
                    );
                    tokio::time::sleep(delay).await;
                }

                if !self.wait_connected(self.inner.config.connect_wait).await {
                    last = TransportError::NotConnected;
                    // No point retrying the socket; go straight to the fallback.
                    break;
                }
                self.acquire_weight(info_weight(&body)).await?;

                match self.post_ws(PostRequest::Info(body.clone()), "info").await {
                    Ok(PostResponsePayload::Info(value)) => {
                        self.inner
                            .stats
                            .consecutive_timeouts
                            .store(0, Ordering::Relaxed);
                        let value = unwrap_info(value);
                        lock(&self.inner.bucket)
                            .charge_response(info_response_weight(&body, &value));
                        return Ok(value);
                    }
                    Ok(PostResponsePayload::Error(message)) => {
                        let error = classify_message(&message);
                        record_failure(&self.inner, &error);
                        if error.is_retryable() {
                            last = error;
                            continue;
                        }
                        return Err(error);
                    }
                    Ok(_) => {
                        last = TransportError::Malformed {
                            message: "unexpected info reply over the websocket".to_string(),
                        };
                    }
                    Err(error) => {
                        record_failure(&self.inner, &error);
                        last = error;
                    }
                }
            }

            if self.inner.config.http_fallback && !self.inner.closed.load(Ordering::SeqCst) {
                self.inner
                    .stats
                    .http_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
                self.acquire_weight(info_weight(&body)).await?;
                match self.info_http(&body).await {
                    Ok(value) => {
                        lock(&self.inner.bucket)
                            .charge_response(info_response_weight(&body, &value));
                        return Ok(value);
                    }
                    Err(error) => {
                        record_failure(&self.inner, &error);
                        // Preserve both causes and the HTTP classification.
                        // The body of a 4xx stays intact because it is parsed.
                        return Err(match error {
                            error if matches!(last, TransportError::NotConnected) => error,
                            TransportError::Http { status, body }
                                if status == 429 || status >= 500 =>
                            {
                                TransportError::Http {
                                    status,
                                    body: format!("{body}; websocket: {last}"),
                                }
                            }
                            error @ TransportError::Http { .. } => error,
                            error => TransportError::Network {
                                message: format!("websocket: {last}; http: {error}"),
                            },
                        });
                    }
                }
            }

            Err(last)
        };

        match tokio::time::timeout(self.inner.config.operation_timeout, operation).await {
            Ok(result) => result,
            Err(_) => Err(TransportError::Timeout { operation: "info" }),
        }
    }

    /// Sign an action with the managed agent key and a fresh nonce.
    pub fn sign(&self, action: Action) -> Result<ActionRequest, TransportError> {
        let signer = self.signer()?;
        let nonce = self.inner.nonces.next();
        action
            .sign_sync(signer, nonce, None, None, self.inner.chain)
            .map_err(|error| TransportError::Signing {
                message: error.to_string(),
            })
    }

    /// Submit a signed action over the socket, with a single HTTP fallback.
    ///
    /// * A request that was **not delivered** may be sent once over HTTP.
    /// * A request whose delivery is possible but whose reply was lost is
    ///   **ambiguous**: it is not resent, the queued socket command is dropped
    ///   by rebuilding the connection, and the caller must reconcile by client
    ///   order id before submitting a new intent.
    pub async fn send_action(&self, request: ActionRequest) -> Result<Response, TransportError> {
        self.signer()?;
        let _permit = self.acquire(true).await?;
        let operation = async {
            if self.inner.closed.load(Ordering::SeqCst) {
                return Err(TransportError::Shutdown);
            }
            self.acquire_weight(action_weight(&request.action)).await?;

            if self.wait_connected(self.inner.config.connect_wait).await {
                match self
                    .post_ws(PostRequest::Action(Box::new(request.clone())), "action")
                    .await
                {
                    Ok(PostResponsePayload::Action(response)) => {
                        self.inner
                            .stats
                            .consecutive_timeouts
                            .store(0, Ordering::Relaxed);
                        return interpret_response(response);
                    }
                    Ok(PostResponsePayload::Error(message)) => {
                        let error = classify_message(&message);
                        record_failure(&self.inner, &error);
                        let refused = matches!(
                            error,
                            TransportError::Http { status, .. }
                                if status != 429 && (400..500).contains(&status)
                        );
                        if !refused {
                            // Only a 4xx proves that the venue refused a queued
                            // action. Anything else is an unknown outcome;
                            // never blind-resend.
                            force_reconnect(&self.inner);
                            return Err(TransportError::Ambiguous {
                                message: format!(
                                    "websocket action failed after submission: {error}"
                                ),
                            });
                        }
                        return Err(error);
                    }
                    Ok(_) => {
                        force_reconnect(&self.inner);
                        return Err(TransportError::Ambiguous {
                            message: "unexpected action reply over the websocket".to_string(),
                        });
                    }
                    Err(TransportError::NotConnected) => {
                        // Nothing was queued; HTTP is a first delivery attempt.
                    }
                    Err(error @ TransportError::Busy { .. })
                    | Err(error @ TransportError::Shutdown) => {
                        // The request was refused before delivery.
                        record_failure(&self.inner, &error);
                        return Err(error);
                    }
                    Err(error) => {
                        record_failure(&self.inner, &error);
                        // The command was queued, so the venue may have seen it.
                        force_reconnect(&self.inner);
                        return Err(TransportError::Ambiguous {
                            message: format!("websocket action outcome unknown: {error}"),
                        });
                    }
                }
            }

            if self.inner.closed.load(Ordering::SeqCst) {
                return Err(TransportError::Shutdown);
            }
            if !self.inner.config.http_fallback {
                return Err(TransportError::NotConnected);
            }
            self.inner
                .stats
                .http_fallbacks
                .fetch_add(1, Ordering::Relaxed);
            let result = self.post_action_http(&request).await;
            if let Err(error) = &result {
                record_failure(&self.inner, error);
            }
            result
        };

        match tokio::time::timeout(self.inner.config.operation_timeout, operation).await {
            Ok(result) => result,
            Err(_) => {
                // The timeout may have interrupted a queued action: ambiguous.
                force_reconnect(&self.inner);
                Err(TransportError::Ambiguous {
                    message: "action operation exceeded its deadline".to_string(),
                })
            }
        }
    }

    fn next_request_id(&self) -> u64 {
        self.inner.next_request_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn post_ws(
        &self,
        request: PostRequest,
        operation: &'static str,
    ) -> Result<PostResponsePayload, TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Shutdown);
        }
        let id = self.next_request_id();
        let (sender, receiver) = oneshot::channel();
        {
            let mut pending = lock(&self.inner.pending);
            if pending.len() >= self.inner.config.max_pending_requests {
                return Err(TransportError::Busy {
                    message: "too many pending requests".to_string(),
                });
            }
            pending.insert(id, sender);
        }

        let generation = self.inner.generation.load(Ordering::SeqCst);
        let handle = lock(&self.inner.handle).as_ref().cloned();
        let Some(handle) = handle else {
            lock(&self.inner.pending).remove(&id);
            return Err(TransportError::NotConnected);
        };

        handle.post(id, request);
        self.inner
            .stats
            .requests_sent
            .fetch_add(1, Ordering::Relaxed);

        let mut slot = PendingSlot {
            pending: &self.inner.pending,
            id,
            armed: true,
        };
        let timeout = self.inner.config.request_timeout;
        match tokio::time::timeout(timeout, receiver).await {
            Ok(Ok(result)) => {
                slot.disarm();
                result
            }
            Ok(Err(_)) => Err(TransportError::Disconnected),
            Err(_) => {
                if self.inner.generation.load(Ordering::SeqCst) != generation {
                    // The socket was rebuilt while this request waited: the
                    // queued command may have been dropped or delivered late.
                    return Err(TransportError::Ambiguous {
                        message: format!("{operation} timed out across a socket generation change"),
                    });
                }
                Err(TransportError::Timeout { operation })
            }
        }
    }

    async fn info_http(&self, body: &Value) -> Result<Value, TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Shutdown);
        }
        let url = with_path(&self.inner.endpoints.base, "/info");
        let response = self
            .inner
            .raw_http
            .post(url)
            .json(body)
            .send()
            .await
            .map_err(classify_reqwest)?;
        let status = response.status().as_u16();
        let text = response.text().await.map_err(classify_reqwest)?;
        if !(200..300).contains(&status) {
            return Err(TransportError::Http {
                status,
                body: summarize(&text),
            });
        }
        serde_json::from_str(&text).map_err(|error| TransportError::Malformed {
            message: summarize(&format!("info response: {error}: {text}")),
        })
    }

    /// Send a signed action over HTTP with the configured timeout.
    ///
    /// Only used when the socket definitely did not deliver the request. A
    /// transport-level failure still yields an ambiguous outcome, because the
    /// venue may have processed the request before the reply was lost.
    async fn post_action_http(&self, request: &ActionRequest) -> Result<Response, TransportError> {
        let url = with_path(&self.inner.endpoints.base, "/exchange");
        let body = serde_json::to_value(request).map_err(|error| TransportError::Signing {
            message: summarize(&format!("unable to serialize action: {error}")),
        })?;
        let response = self
            .inner
            .raw_http
            .post(url)
            .json(&body)
            .send()
            .await
            .map_err(|error| TransportError::Ambiguous {
                message: summarize(&format!("http action outcome unknown: {error}")),
            })?;
        let status = response.status().as_u16();
        let text = response
            .text()
            .await
            .map_err(|error| TransportError::Ambiguous {
                message: summarize(&format!("http action reply lost: {error}")),
            })?;
        if status == 429 || status >= 500 {
            return Err(TransportError::Ambiguous {
                message: summarize(&format!("HTTP {status} after action submission: {text}")),
            });
        }
        if !(200..300).contains(&status) {
            return Err(TransportError::Http {
                status,
                body: summarize(&text),
            });
        }
        let response: Response =
            serde_json::from_str(&text).map_err(|error| TransportError::Ambiguous {
                message: summarize(&format!(
                    "unexpected action reply after submission: {error}: {text}"
                )),
            })?;
        interpret_response(response)
    }
}

/// Removes a pending reply slot when the caller gives up.
struct PendingSlot<'a> {
    pending: &'a Mutex<HashMap<u64, oneshot::Sender<Reply>>>,
    id: u64,
    armed: bool,
}

impl PendingSlot<'_> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingSlot<'_> {
    fn drop(&mut self) {
        if self.armed {
            lock(self.pending).remove(&self.id);
        }
    }
}

fn record_failure(inner: &Inner, error: &TransportError) {
    match error {
        TransportError::Venue { message } => note_unrecognized(inner, message),
        TransportError::Http { status, body } if (400..500).contains(status) && *status != 429 => {
            note_unrecognized(inner, body);
        }
        _ => {}
    }
    inner.stats.requests_failed.fetch_add(1, Ordering::Relaxed);
    *lock(&inner.stats.last_error) = Some((error.category(), error.to_string()));

    if error.is_timeout() {
        let timeouts = inner
            .stats
            .consecutive_timeouts
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if timeouts >= inner.config.force_reconnect_after_timeouts {
            inner.stats.consecutive_timeouts.store(0, Ordering::Relaxed);
            force_reconnect(inner);
        }
    }
}

fn interpret_response(response: Response) -> Result<Response, TransportError> {
    match response {
        Response::Ok(ok) => Ok(Response::Ok(ok)),
        Response::Err(message) => Err(TransportError::Venue { message }),
    }
}

fn with_path(base: &Url, path: &str) -> Url {
    let mut url = base.clone();
    url.set_path(path);
    url
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        // A poisoned lock only means another thread panicked while holding it;
        // the data is still structurally valid. Never propagate the panic.
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Parse a bot client-order-id (`0x` + 32 hex) into the venue cloid type.
pub fn parse_cloid(client_order_id: &str) -> Result<Cloid, TransportError> {
    client_order_id
        .parse()
        .map_err(|error| TransportError::Malformed {
            message: format!("invalid client order id `{client_order_id}`: {error}"),
        })
}

/// Render a venue cloid in the bot's `0x`-prefixed hex form.
pub fn format_cloid(cloid: &Cloid) -> String {
    format!("{cloid}")
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
