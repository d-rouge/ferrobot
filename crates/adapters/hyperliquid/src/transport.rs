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

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SpotAccountState {
    pub balances: Vec<hypercore::UserBalance>,
    #[serde(default)]
    pub token_to_available_after_maintenance: Option<Vec<(usize, Decimal)>>,
}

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

/// A transport failure, classified so callers can decide whether to retry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportError {
    /// The socket is not open (yet) and no fallback is available.
    NotConnected,
    /// The socket closed while the request was in flight.
    Disconnected,
    /// The request may have reached the venue but no definitive outcome is
    /// known. Never blind-retry an action with a fresh nonce; reconcile first.
    Ambiguous { message: String },
    /// Local backpressure refused the request; retry after the queue drains.
    Busy { message: String },
    /// No reply arrived before the deadline.
    Timeout { operation: &'static str },
    /// A network-level failure (DNS, TLS, connection refused, reset).
    Network { message: String },
    /// An HTTP error from the fallback transport.
    Http { status: u16, body: String },
    /// The venue rejected the request (business-level error).
    Venue { message: String },
    /// A reply could not be decoded.
    Malformed { message: String },
    /// Local signing or configuration failure.
    Signing { message: String },
    /// The connection was closed locally.
    Shutdown,
}

impl TransportError {
    fn category(&self) -> domain::model::ConnectionFailure {
        use domain::model::ConnectionFailure;
        match self {
            Self::NotConnected => ConnectionFailure::NotConnected,
            Self::Disconnected => ConnectionFailure::Disconnected,
            Self::Ambiguous { .. } => ConnectionFailure::Ambiguous,
            Self::Busy { .. } => ConnectionFailure::Busy,
            Self::Timeout { .. } => ConnectionFailure::Timeout,
            Self::Network { .. } => ConnectionFailure::Network,
            Self::Http { .. } => ConnectionFailure::Http,
            Self::Venue { .. } => ConnectionFailure::Venue,
            Self::Malformed { .. } => ConnectionFailure::Malformed,
            Self::Signing { .. } => ConnectionFailure::Signing,
            Self::Shutdown => ConnectionFailure::Shutdown,
        }
    }

    /// Whether re-issuing the *same* request can succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::NotConnected
            | Self::Disconnected
            | Self::Timeout { .. }
            | Self::Network { .. }
            | Self::Busy { .. } => true,
            Self::Http { status, .. } => *status == 429 || *status >= 500,
            Self::Ambiguous { .. }
            | Self::Venue { .. }
            | Self::Malformed { .. }
            | Self::Signing { .. }
            | Self::Shutdown => false,
        }
    }

    /// Whether the request may have been delivered without a reply.
    ///
    /// For signed actions this is the `SUBMISSION_UNKNOWN` case: the caller must
    /// reconcile by client order id instead of resubmitting.
    pub fn is_ambiguous(&self) -> bool {
        matches!(
            self,
            Self::Ambiguous { .. } | Self::Timeout { .. } | Self::Disconnected
        )
    }

    fn is_timeout(&self) -> bool {
        matches!(self, Self::Timeout { .. })
    }

    /// Classify a failed `send_action`. Only failures that prove the action was
    /// never queued, or that the venue refused it, are definitive.
    pub fn into_write_error(self) -> WriteError {
        let refused = match &self {
            Self::NotConnected
            | Self::Busy { .. }
            | Self::Signing { .. }
            | Self::Shutdown
            | Self::Venue { .. } => true,
            Self::Http { status, .. } => *status != 429 && (400..500).contains(status),
            Self::Ambiguous { .. }
            | Self::Disconnected
            | Self::Timeout { .. }
            | Self::Network { .. }
            | Self::Malformed { .. } => false,
        };
        let cause = match self.into_exchange_error() {
            // An order was refused, whatever words the venue used.
            ExchangeError::Http4xx { message } if refused => {
                ExchangeError::InvalidOrder { message }
            }
            cause => cause,
        };
        if refused {
            WriteError::Refused(cause)
        } else {
            WriteError::Unknown(cause)
        }
    }

    /// Map the transport failure onto the broker-agnostic error taxonomy.
    pub fn into_exchange_error(self) -> ExchangeError {
        match self {
            Self::Http { status, body } => classify_http(status, &body),
            Self::Ambiguous { message } => ExchangeError::Ambiguous { message },
            Self::Venue { message } => classify_venue(&message),
            Self::Malformed { message } => ExchangeError::Protocol { message },
            Self::Signing { message } => ExchangeError::MalformedInput { message },
            Self::Shutdown => ExchangeError::Transport {
                message: "Hyperliquid connection was closed".to_string(),
            },
            Self::Busy { message } => ExchangeError::RateLimit { message },
            Self::NotConnected => ExchangeError::Transport {
                message: "Hyperliquid websocket is not connected and no HTTP fallback is available"
                    .to_string(),
            },
            Self::Disconnected => ExchangeError::Transport {
                message: "Hyperliquid websocket disconnected before the reply arrived".to_string(),
            },
            Self::Timeout { operation } => ExchangeError::Transport {
                message: format!("Hyperliquid {operation} request timed out"),
            },
            Self::Network { message } => ExchangeError::Transport { message },
        }
    }
}

impl core::fmt::Display for TransportError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::NotConnected => f.write_str("websocket not connected"),
            Self::Disconnected => f.write_str("websocket disconnected"),
            Self::Ambiguous { message } => write!(f, "outcome unknown: {message}"),
            Self::Busy { message } => write!(f, "transport busy: {message}"),
            Self::Timeout { operation } => write!(f, "{operation} timed out"),
            Self::Network { message } => write!(f, "network error: {message}"),
            Self::Http { status, body } => write!(f, "HTTP {status}: {body}"),
            Self::Venue { message } => write!(f, "venue rejected the request: {message}"),
            Self::Malformed { message } => write!(f, "malformed reply: {message}"),
            Self::Signing { message } => write!(f, "signing failed: {message}"),
            Self::Shutdown => f.write_str("connection closed"),
        }
    }
}

impl std::error::Error for TransportError {}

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

/// A weighted token bucket for venue request limits.
struct TokenBucket {
    capacity: f64,
    refill_per_second: f64,
    tokens: f64,
    last: std::time::Instant,
}

impl TokenBucket {
    fn new(capacity: f64, refill_per_second: f64) -> Self {
        Self {
            capacity,
            refill_per_second,
            tokens: capacity,
            last: std::time::Instant::now(),
        }
    }

    fn enabled(&self) -> bool {
        self.capacity > 0.0 && self.refill_per_second > 0.0
    }

    fn refill(&mut self, now: std::time::Instant) {
        if !self.enabled() {
            return;
        }
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_per_second).min(self.capacity);
        self.last = now;
    }

    /// Try to take `weight` tokens; returns the wait when insufficient.
    fn try_take(&mut self, weight: f64) -> Option<Duration> {
        if !self.enabled() {
            return None;
        }
        self.refill(std::time::Instant::now());
        if self.tokens >= weight {
            self.tokens -= weight;
            None
        } else {
            let missing = weight - self.tokens;
            Some(
                Duration::try_from_secs_f64(missing / self.refill_per_second)
                    .unwrap_or(Duration::MAX),
            )
        }
    }

    /// Charge a response-dependent surcharge after the venue has sent it.
    /// A negative balance delays later requests until the debt is repaid.
    fn charge_response(&mut self, weight: f64) {
        if self.enabled() && weight > 0.0 {
            self.refill(std::time::Instant::now());
            self.tokens -= weight;
        }
    }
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
        let rate_capacity = config.rate_limit_capacity;
        let rate_refill = config.rate_limit_refill_per_second;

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
            bucket: Mutex::new(TokenBucket::new(rate_capacity, rate_refill)),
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

    /// Number of live subscription routes (leases) on this connection.
    pub fn active_subscriptions(&self) -> usize {
        lock(&self.inner.routes).len()
    }

    /// Subscribe to a venue channel.
    ///
    /// The returned lease keeps the subscription alive: dropping it (or the
    /// receiver) unsubscribes. Subscriptions survive reconnects automatically.
    pub fn subscribe(
        &self,
        subscription: Subscription,
    ) -> Result<(SubscriptionLease, mpsc::Receiver<Incoming>), TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Shutdown);
        }
        let id = self.inner.next_route_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::channel(self.inner.config.route_buffer.max(1));

        // Hold the routes lock across the register/handle bookkeeping so a
        // concurrent last-lease drop cannot unsubscribe after this subscribe.
        let mut routes = lock(&self.inner.routes);
        if routes.len() >= self.inner.config.max_routes {
            return Err(TransportError::Busy {
                message: "too many subscription routes".to_string(),
            });
        }
        if subscription_conflicts(&routes, &subscription) {
            return Err(TransportError::Malformed {
                message: format!("conflicting subscription for the same channel: {subscription}"),
            });
        }
        routes.push(Route {
            id,
            subscription: subscription.clone(),
            sender,
        });
        if let Some(handle) = lock(&self.inner.handle).as_ref() {
            handle.subscribe(subscription.clone());
        }
        drop(routes);

        Ok((
            SubscriptionLease {
                inner: Arc::downgrade(&self.inner),
                id,
                subscription,
            },
            receiver,
        ))
    }

    // ---------------------------------------------------------------------
    // Typed reads. Hot paths prefer the socket; static metadata uses HTTP.
    // ---------------------------------------------------------------------

    /// Perpetual market metadata (size decimals, asset index, max leverage).
    pub async fn perps(&self) -> Result<Vec<PerpMarket>, TransportError> {
        self.inner
            .http
            .perps()
            .await
            .map_err(|error| classify_message(&error.to_string()))
    }

    /// Builder-deployed perpetual DEXes (HIP-3), excluding the main DEX.
    pub async fn perp_dexes(&self) -> Result<Vec<hypercore::Dex>, TransportError> {
        self.inner
            .http
            .perp_dexes()
            .await
            .map_err(|error| classify_message(&error.to_string()))
    }

    /// Mid prices for every main-DEX market.
    pub async fn all_mids(&self) -> Result<HashMap<String, Decimal>, TransportError> {
        let value = self.info(json!({ "type": "allMids" })).await?;
        parse_value(value)
    }

    /// Role of an address (`user`, `agent`, `vault`, `subAccount`, `missing`).
    pub async fn user_role(&self, user: Address) -> Result<hypercore::UserRole, TransportError> {
        let value = self
            .info(json!({ "type": "userRole", "user": user.to_string() }))
            .await?;
        parse_value(value)
    }

    /// Verify that the signing key may act for `account`.
    ///
    /// Accepts an approved agent whose owner is `account`, or the account's own
    /// key. Vaults, subaccounts and unrelated agents are rejected before any
    /// write is attempted.
    pub async fn verify_signer(&self, account: Address) -> Result<(), TransportError> {
        let signer = self.signer()?.address();
        match self.user_role(signer).await? {
            hypercore::UserRole::Agent { user } if user == account => Ok(()),
            hypercore::UserRole::User if signer == account => Ok(()),
            other => Err(TransportError::Signing {
                message: summarize(&format!(
                    "signing key {signer} is not an agent for account {account}: {other:?}"
                )),
            }),
        }
    }

    /// Spot tokens (needed to resolve the USDC collateral of a unified account).
    pub async fn spot_tokens(&self) -> Result<Vec<hypercore::SpotToken>, TransportError> {
        self.inner
            .http
            .spot_tokens()
            .await
            .map_err(|error| classify_message(&error.to_string()))
    }

    pub async fn canonical_usdc_index(&self) -> Result<usize, TransportError> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Token {
            name: String,
            index: usize,
            #[serde(default)]
            is_canonical: bool,
        }
        #[derive(serde::Deserialize)]
        struct SpotMeta {
            tokens: Vec<Token>,
        }
        let meta: SpotMeta = parse_value(self.info(json!({"type": "spotMeta"})).await?)?;
        let mut canonical = meta
            .tokens
            .iter()
            .filter(|token| token.name == "USDC" && token.is_canonical);
        match (canonical.next(), canonical.next()) {
            (Some(token), None) => Ok(token.index),
            _ => Err(TransportError::Malformed {
                message: "canonical USDC token is unverified".into(),
            }),
        }
    }

    /// Account abstraction mode (`standard`, `unifiedAccount`, `portfolioMargin`).
    pub async fn abstraction_mode(&self, user: Address) -> Result<AbstractionMode, TransportError> {
        let value = self
            .info(json!({ "type": "userAbstraction", "user": user.to_string() }))
            .await?;
        let mode: String = parse_value(value)?;
        AbstractionMode::from_api_str(&mode)
            .map_err(|message| TransportError::Malformed { message })
    }

    /// Perpetual clearinghouse state.
    pub async fn clearinghouse_state(
        &self,
        user: Address,
    ) -> Result<ClearinghouseState, TransportError> {
        self.clearinghouse_state_for(user, None).await
    }

    /// Clearinghouse state for a specific DEX (`None` is the main DEX).
    pub async fn clearinghouse_state_for(
        &self,
        user: Address,
        dex: Option<String>,
    ) -> Result<ClearinghouseState, TransportError> {
        let mut body = json!({ "type": "clearinghouseState", "user": user.to_string() });
        if let Some(dex) = dex {
            if let Some(object) = body.as_object_mut() {
                object.insert("dex".to_string(), json!(dex));
            }
        }
        let value = self.info(body).await?;
        parse_value(value)
    }

    /// Resting orders (`frontendOpenOrders`), including trigger metadata.
    pub async fn open_orders(&self, user: Address) -> Result<Vec<BasicOrder>, TransportError> {
        let value = self
            .info(json!({ "type": "frontendOpenOrders", "user": user.to_string() }))
            .await?;
        parse_value(value)
    }

    /// Spot token balances (unified-account collateral lives here).
    pub async fn user_balances(
        &self,
        user: Address,
    ) -> Result<Vec<hypercore::UserBalance>, TransportError> {
        Ok(self.spot_account_state(user).await?.balances)
    }

    pub(crate) async fn spot_account_state(
        &self,
        user: Address,
    ) -> Result<SpotAccountState, TransportError> {
        let value = self
            .info(json!({ "type": "spotClearinghouseState", "user": user.to_string() }))
            .await?;
        parse_value(value)
    }

    pub(crate) async fn funding_rates(
        &self,
        market: &str,
        from: u64,
        through: u64,
    ) -> Result<Vec<hypercore::FundingRate>, TransportError> {
        parse_value(self.info(json!({"type": "fundingHistory", "coin": market, "startTime": from, "endTime": through})).await?)
    }

    /// Order status by client order id (`None` when the venue knows no such order).
    pub async fn order_status_by_cloid(
        &self,
        user: Address,
        cloid: Cloid,
    ) -> Result<Option<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
        let value = self
            .info(json!({
                "type": "orderStatus",
                "user": user.to_string(),
                "oid": format_cloid(&cloid),
            }))
            .await?;
        parse_order_status(value)
    }

    /// Order status by venue order id.
    pub async fn order_status_by_oid(
        &self,
        user: Address,
        oid: u64,
    ) -> Result<Option<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
        let value = self
            .info(json!({
                "type": "orderStatus",
                "user": user.to_string(),
                "oid": oid,
            }))
            .await?;
        parse_order_status(value)
    }

    /// Recent order history (up to the venue's 2000-order window).
    pub async fn historical_orders(
        &self,
        user: Address,
    ) -> Result<Vec<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
        let value = self
            .info(json!({
                "type": "historicalOrders",
                "user": user.to_string(),
            }))
            .await?;
        parse_value(value)
    }

    /// Per-DEX account states from `webData3` (index 0 is the main DEX).
    pub async fn perp_dex_states(&self, user: Address) -> Result<Vec<Value>, TransportError> {
        let value = self
            .info(json!({
                "type": "webData3",
                "user": user.to_string(),
            }))
            .await?;
        value
            .get("perpDexStates")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| TransportError::Malformed {
                message: "webData3.perpDexStates is missing".to_string(),
            })
    }

    /// Fills for a time window (inclusive), indexed asynchronously by the venue.
    pub async fn user_fills_by_time(
        &self,
        user: Address,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<Fill>, TransportError> {
        let value = self
            .info(json!({
                "type": "userFillsByTime",
                "user": user.to_string(),
                "startTime": start_time,
                "endTime": end_time,
            }))
            .await?;
        parse_value(value)
    }

    /// Funding payments for a time window.
    pub async fn user_funding(
        &self,
        user: Address,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<UserFundingEntry>, TransportError> {
        let value = self
            .info(json!({
                "type": "userFunding",
                "user": user.to_string(),
                "startTime": start_time,
                "endTime": end_time,
            }))
            .await?;
        parse_value(value)
    }

    /// Non-funding ledger updates (deposits, withdrawals, transfers) for a
    /// time window.
    pub async fn user_non_funding_ledger_updates(
        &self,
        user: Address,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<Value>, TransportError> {
        let value = self
            .info(json!({
                "type": "userNonFundingLedgerUpdates",
                "user": user.to_string(),
                "startTime": start_time,
                "endTime": end_time,
            }))
            .await?;
        parse_value(value)
    }

    /// L2 order book snapshot for one coin.
    pub async fn l2_book(&self, coin: &str) -> Result<L2Book, TransportError> {
        let value = self.info(json!({ "type": "l2Book", "coin": coin })).await?;
        parse_value(value)
    }

    /// Historical candles (used to warm the cache before the stream starts).
    pub async fn candle_snapshot(
        &self,
        coin: &str,
        interval: CandleInterval,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<Candle>, TransportError> {
        let value = self
            .info(json!({
                "type": "candleSnapshot",
                "req": {
                    "coin": coin,
                    "interval": interval.to_string(),
                    "startTime": start_time,
                    "endTime": end_time,
                }
            }))
            .await?;
        parse_value(value)
    }

    // ---------------------------------------------------------------------
    // Internals.
    // ---------------------------------------------------------------------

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

/// Keeps a subscription registered while the consumer is alive.
pub struct SubscriptionLease {
    inner: Weak<Inner>,
    id: u64,
    subscription: Subscription,
}

impl Drop for SubscriptionLease {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        // Hold the routes lock across both the removal and the unsubscribe so
        // a concurrent subscribe cannot be unsubscribed by this last lease.
        let mut routes = lock(&inner.routes);
        routes.retain(|route| route.id != self.id);
        let remaining = routes
            .iter()
            .filter(|route| route.subscription == self.subscription)
            .count();
        if remaining == 0 {
            if let Some(handle) = lock(&inner.handle).as_ref() {
                handle.unsubscribe(self.subscription.clone());
            }
        }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionEnd {
    Shutdown,
    StreamEnded,
    Forced,
}

struct Session {
    end: SessionEnd,
    connected: bool,
}

fn spawn_supervisor(inner: &Arc<Inner>) {
    let weak = Arc::downgrade(inner);
    let url = inner.endpoints.websocket.clone();
    let shutdown = inner.shutdown_tx.subscribe();
    let force = inner.force_tx.subscribe();
    tokio::spawn(async move {
        supervisor_loop(weak, url, shutdown, force).await;
    });
}

async fn supervisor_loop(
    weak: Weak<Inner>,
    url: Url,
    mut shutdown: watch::Receiver<bool>,
    mut force: watch::Receiver<u64>,
) {
    let mut attempt: u32 = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let Some(inner) = weak.upgrade() else {
            break;
        };
        let base_delay = inner.config.reconnect_base_delay;
        let max_delay = inner.config.reconnect_max_delay;

        // `hypersdk` owns the inner reconnect loop (backoff + ping/pong). This
        // supervisor owns its lifetime and can rebuild it from scratch.
        let socket = WebSocket::new(url.clone());
        let (handle, stream) = socket.split();
        // This socket satisfies every reconnect requested before it exists.
        force.borrow_and_update();
        // A new socket generation invalidates requests queued against the old
        // one; `post_ws` uses this to classify late timeouts as ambiguous.
        inner.generation.fetch_add(1, Ordering::SeqCst);
        *lock(&inner.handle) = Some(handle.clone());
        drop(inner);

        let session = run_session(&weak, stream, handle, &mut shutdown, &mut force).await;

        if let Some(inner) = weak.upgrade() {
            *lock(&inner.handle) = None;
            set_state(&inner, ConnectionState::Disconnected);
            fail_all_pending(&inner, TransportError::Disconnected);
        }

        if *shutdown.borrow() || session.end == SessionEnd::Shutdown {
            break;
        }

        // A session that actually connected resets the outer backoff: the next
        // forced rebuild should start from the base delay again.
        if session.connected {
            attempt = 0;
        }
        attempt = attempt.saturating_add(1);
        let delay = backoff_delay(base_delay, max_delay, attempt);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn run_session(
    weak: &Weak<Inner>,
    mut stream: ConnectionStream,
    handle: ConnectionHandle,
    shutdown: &mut watch::Receiver<bool>,
    force: &mut watch::Receiver<u64>,
) -> Session {
    let mut connected = false;
    loop {
        if *shutdown.borrow() {
            return Session {
                end: SessionEnd::Shutdown,
                connected,
            };
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Session { end: SessionEnd::Shutdown, connected };
                }
            }
            changed = force.changed() => {
                if changed.is_err() {
                    return Session { end: SessionEnd::Shutdown, connected };
                }
                return Session { end: SessionEnd::Forced, connected };
            }
            event = stream.next() => match event {
                None => {
                    return Session { end: SessionEnd::StreamEnded, connected };
                }
                Some(Event::Connected) => {
                    connected = true;
                    on_connected(weak, &handle);
                }
                Some(Event::Disconnected) => on_disconnected(weak),
                Some(Event::Message(message)) => on_message(weak, message),
            }
        }
    }
}

fn on_connected(weak: &Weak<Inner>, handle: &ConnectionHandle) {
    let Some(inner) = weak.upgrade() else {
        return;
    };
    let connects = inner.stats.connects.fetch_add(1, Ordering::Relaxed) + 1;
    if connects > 1 {
        inner.stats.reconnects.fetch_add(1, Ordering::Relaxed);
    }
    inner.stats.consecutive_timeouts.store(0, Ordering::Relaxed);
    *lock(&inner.stats.last_error) = None;
    set_state(&inner, ConnectionState::Connected);

    // Replay every live route. `hypersdk` already replays its own
    // subscriptions on an *internal* reconnect and treats duplicates as a
    // no-op; this loop is what restores them after the supervisor rebuilds the
    // whole connection (a fresh `WebSocket` has an empty subscription set).
    let subscriptions: Vec<Subscription> = lock(&inner.routes)
        .iter()
        .map(|route| route.subscription.clone())
        .collect();
    for subscription in subscriptions {
        handle.subscribe(subscription);
    }
}

fn on_disconnected(weak: &Weak<Inner>) {
    let Some(inner) = weak.upgrade() else {
        return;
    };
    inner.stats.disconnects.fetch_add(1, Ordering::Relaxed);
    let cause = TransportError::Disconnected;
    *lock(&inner.stats.last_error) = Some((cause.category(), cause.to_string()));
    set_state(&inner, ConnectionState::Disconnected);
    fail_all_pending(&inner, TransportError::Disconnected);
}

fn on_message(weak: &Weak<Inner>, message: Incoming) {
    let Some(inner) = weak.upgrade() else {
        return;
    };
    match message {
        Incoming::Post(reply) => {
            let waiter = lock(&inner.pending).remove(&reply.id);
            if let Some(waiter) = waiter {
                let _ = waiter.send(Ok(reply.response));
            }
        }
        Incoming::Error(message) => {
            // hypersdk 0.4 exposes `Error(String)` without the offending
            // request, so the error cannot be attributed to one route. Record
            // it instead of closing unrelated consumers.
            *lock(&inner.stats.last_error) =
                Some((domain::model::ConnectionFailure::Venue, summarize(&message)));
        }
        other => {
            let mut routes = lock(&inner.routes);
            routes.retain(|route| {
                if subscription_matches(&route.subscription, &other) {
                    match route.sender.try_send(other.clone()) {
                        Ok(()) => true,
                        // A slow consumer must not grow memory without bound:
                        // close its route so the receiver observes the end.
                        Err(mpsc::error::TrySendError::Full(_))
                        | Err(mpsc::error::TrySendError::Closed(_)) => false,
                    }
                } else {
                    true
                }
            });
        }
    }
}

fn set_state(inner: &Inner, state: ConnectionState) {
    inner.state_tx.send_replace(state);
}

fn fail_all_pending(inner: &Inner, error: TransportError) {
    let waiters: Vec<oneshot::Sender<Reply>> = {
        let mut pending = lock(&inner.pending);
        pending.drain().map(|(_, waiter)| waiter).collect()
    };
    for waiter in waiters {
        let _ = waiter.send(Err(error.clone()));
    }
}

fn note_unrecognized(inner: &Inner, message: &str) {
    const MAX_KEPT: usize = 32;
    let message = structured_venue_message(message);
    if venue_reason(&message).is_some() {
        return;
    }
    let message = summarize(&message);
    let mut kept = lock(&inner.stats.unrecognized_errors);
    if kept.len() < MAX_KEPT && !kept.contains(&message) {
        kept.push(message);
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

fn force_reconnect(inner: &Inner) {
    // The current socket is condemned: a request queued on it could be dropped
    // unsent and still look delivered. Mark it before signalling, so that a
    // rebuilt socket can never be marked down by a late update.
    set_state(inner, ConnectionState::Disconnected);
    let generation = *inner.force_tx.borrow();
    let _ = inner.force_tx.send(generation.saturating_add(1));
}

/// Exponential backoff capped at `max`, derived from the attempt number.
pub fn backoff_delay(base: Duration, max: Duration, attempt: u32) -> Duration {
    let factor = 1_u64.checked_shl(attempt.min(31)).unwrap_or(u64::MAX);
    let base_ms = base.as_millis().min(u128::from(u64::MAX)) as u64;
    let max_ms = max.as_millis().min(u128::from(u64::MAX)) as u64;
    let scaled = base_ms.saturating_mul(factor).min(max_ms);
    Duration::from_millis(scaled)
}

/// Backoff with deterministic, bounded jitter (0-20% extra) to avoid a
/// synchronized retry wave after a venue degradation.
fn jittered_delay(base: Duration, max: Duration, attempt: u32, seed: u64) -> Duration {
    let delay_ms = backoff_delay(base, max, attempt)
        .as_millis()
        .min(u128::from(u64::MAX)) as u64;
    let jitter = delay_ms / 5;
    let extra = if jitter == 0 { 0 } else { seed % jitter };
    let max_ms = max.as_millis().min(u128::from(u64::MAX)) as u64;
    Duration::from_millis(delay_ms.saturating_add(extra).min(max_ms))
}

/// Unwrap the `{"type": ..., "data": ...}` envelope used by WS info replies.
fn unwrap_info(value: Value) -> Value {
    match value {
        Value::Object(mut map) => map.remove("data").unwrap_or(Value::Object(map)),
        other => other,
    }
}

fn parse_value<T: DeserializeOwned>(value: Value) -> Result<T, TransportError> {
    serde_json::from_value(value).map_err(|error| TransportError::Malformed {
        message: format!("unexpected response shape: {error}"),
    })
}

fn parse_order_status(
    value: Value,
) -> Result<Option<hypercore::OrderUpdate<BasicOrder>>, TransportError> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", tag = "status")]
    enum OrderStatusResponse {
        Order {
            order: hypercore::OrderUpdate<BasicOrder>,
        },
        UnknownOid,
    }
    match parse_value::<OrderStatusResponse>(value)? {
        OrderStatusResponse::Order { order } => Ok(Some(order)),
        OrderStatusResponse::UnknownOid => Ok(None),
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

fn classify_reqwest(error: reqwest::Error) -> TransportError {
    if error.is_timeout() {
        TransportError::Timeout { operation: "http" }
    } else {
        TransportError::Network {
            message: error.to_string(),
        }
    }
}

/// Classify a free-form library/venue message without trusting its shape.
fn classify_message(message: &str) -> TransportError {
    if let Some(status) = parse_http_status(message) {
        return TransportError::Http {
            status,
            body: message.to_string(),
        };
    }
    if looks_transient(message) {
        return TransportError::Network {
            message: message.to_string(),
        };
    }
    TransportError::Venue {
        message: message.to_string(),
    }
}

fn classify_http(status: u16, body: &str) -> ExchangeError {
    if status == 429 {
        return ExchangeError::RateLimit {
            message: body.to_string(),
        };
    }
    if status >= 500 {
        return ExchangeError::VenueServer {
            message: format!("HTTP {status}: {body}"),
        };
    }
    classify_venue(body)
}

/// Extract the venue's error text from a structured JSON reply when present.
fn structured_venue_message(message: &str) -> String {
    match serde_json::from_str::<Value>(message) {
        Ok(Value::String(text)) => text,
        Ok(Value::Object(map)) => map
            .get("error")
            .and_then(Value::as_str)
            .or_else(|| map.get("response").and_then(Value::as_str))
            .map_or_else(|| message.to_string(), str::to_string),
        _ => message.to_string(),
    }
}

/// Venue messages with a known meaning, matched in order as lowercase
/// fragments. Source: the "Error responses" and "Rate limits" pages of the
/// Hyperliquid API documentation, plus messages observed on testnet. Add a row
/// for each new message reported in [`ConnectionHealth::unrecognized_errors`].
const VENUE_MESSAGES: &[(&str, VenueReason)] = &[
    ("rate limit", VenueReason::RateLimit),
    ("rate-limit", VenueReason::RateLimit),
    ("too many requests", VenueReason::RateLimit),
    ("too many cumulative requests", VenueReason::RateLimit),
    ("request weight", VenueReason::RateLimit),
    ("place taker orders to free up", VenueReason::RateLimit),
    ("insufficient margin", VenueReason::Margin),
    ("not enough margin", VenueReason::Margin),
    ("margin is insufficient", VenueReason::Margin),
    ("insufficient spot balance", VenueReason::Margin),
    ("price must be divisible by tick size", VenueReason::Order),
    ("order must have minimum value", VenueReason::Order),
    (
        "reduce only order would increase position",
        VenueReason::Order,
    ),
    (
        "post only order would have immediately matched",
        VenueReason::Order,
    ),
    (
        "could not immediately match against any resting orders",
        VenueReason::Order,
    ),
    ("invalid tp/sl price", VenueReason::Order),
    (
        "no liquidity available for market order",
        VenueReason::Order,
    ),
    ("order would increase open interest", VenueReason::Order),
    (
        "order rejected due to price more aggressive than oracle",
        VenueReason::Order,
    ),
    ("order price too far from oracle", VenueReason::Order),
    (
        "order would cause position to exceed margin tier limit",
        VenueReason::Order,
    ),
    (
        "order was never placed, already canceled, or filled",
        VenueReason::Order,
    ),
    ("order has invalid", VenueReason::Order),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VenueReason {
    RateLimit,
    Margin,
    Order,
}

fn venue_reason(message: &str) -> Option<VenueReason> {
    let lower = message.to_ascii_lowercase();
    let is_status_429 = || {
        lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|token| token == "429")
    };
    VENUE_MESSAGES
        .iter()
        .find(|(fragment, _)| lower.contains(fragment))
        .map(|(_, reason)| *reason)
        .or_else(|| is_status_429().then_some(VenueReason::RateLimit))
}

/// An unlisted message is a plain, fatal refusal. Its wording is not guessed.
fn classify_venue(message: &str) -> ExchangeError {
    let message = structured_venue_message(message);
    match venue_reason(&message) {
        Some(VenueReason::RateLimit) => ExchangeError::RateLimit { message },
        Some(VenueReason::Margin) => ExchangeError::InsufficientMargin { message },
        Some(VenueReason::Order) => ExchangeError::InvalidOrder { message },
        None => ExchangeError::Http4xx { message },
    }
}

fn looks_transient(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("dns")
        || lower.contains("tcp")
        || lower.contains("network")
        || lower.contains("unreachable")
}

fn parse_http_status(message: &str) -> Option<u16> {
    // Socket `post` errors carry a bare status line, for example
    // `500 Internal Server Error`. Require the matching reason phrase so that
    // a venue message starting with a number is not mistaken for a status.
    if let Some((code, reason)) = message.split_once(' ') {
        let status = code
            .parse()
            .ok()
            .and_then(|code| reqwest::StatusCode::from_u16(code).ok())
            .filter(|status| {
                status
                    .canonical_reason()
                    .is_some_and(|expected| reason.starts_with(expected))
            });
        if let Some(status) = status {
            return Some(status.as_u16());
        }
    }
    let marker = message.find("HTTP ")?;
    let rest = message.get(marker + 5..)?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.len() != 3 {
        return None;
    }
    digits.parse().ok()
}

/// Base weight for an `/info` request. Response-size surcharges are not
/// included because they are known only after the venue has replied.
fn info_weight(body: &Value) -> f64 {
    match body.get("type").and_then(Value::as_str) {
        Some("clearinghouseState")
        | Some("spotClearinghouseState")
        | Some("exchangeStatus")
        | Some("orderStatus")
        | Some("l2Book")
        | Some("allMids") => 2.0,
        Some("userRole") => 60.0,
        _ => 20.0,
    }
}

/// Conservatively round response-size surcharges up to the next group. An
/// incomplete or lost response cannot be charged because its size is unknown.
fn info_response_weight(body: &Value, response: &Value) -> f64 {
    let group = match body.get("type").and_then(Value::as_str) {
        Some("candleSnapshot") => 60,
        Some(
            "recentTrades"
            | "historicalOrders"
            | "userFills"
            | "userFillsByTime"
            | "fundingHistory"
            | "userFunding"
            | "nonUserFundingUpdates"
            | "twapHistory"
            | "userTwapSliceFills"
            | "userTwapSliceFillsByTime"
            | "delegatorHistory"
            | "delegatorRewards"
            | "validatorStats",
        ) => 20,
        _ => return 0.0,
    };
    response
        .as_array()
        .map_or(0.0, |items| items.len().div_ceil(group) as f64)
}

/// Exchange requests cost one plus one per full group of 40 batch items.
fn action_weight(action: &Action) -> f64 {
    let length = match action {
        Action::Order(batch) => batch.orders.len(),
        Action::Cancel(batch) => batch.cancels.len(),
        Action::CancelByCloid(batch) => batch.cancels.len(),
        Action::BatchModify(batch) => batch.modifies.len(),
        _ => 0,
    };
    1.0 + (length / 40) as f64
}

fn subscription_matches(subscription: &Subscription, incoming: &Incoming) -> bool {
    match (subscription, incoming) {
        (Subscription::Candle { coin, interval }, Incoming::Candle(candle)) => {
            candle.coin == *coin && candle.interval == *interval
        }
        (Subscription::Bbo { coin }, Incoming::Bbo(bbo)) => bbo.coin == *coin,
        (Subscription::Trades { coin }, Incoming::Trades(trades)) => trades
            .first()
            .map(|trade| trade.coin == *coin)
            .unwrap_or(false),
        (Subscription::L2Book { coin, .. }, Incoming::L2Book(book)) => book.coin == *coin,
        (Subscription::AllMids { dex }, Incoming::AllMids { dex: incoming, .. }) => dex == incoming,
        (Subscription::OrderUpdates { .. }, Incoming::OrderUpdates(_)) => true,
        (Subscription::UserFills { user }, Incoming::UserFills { user: incoming, .. }) => {
            user == incoming
        }
        (Subscription::UserEvents { .. }, Incoming::UserEvents(_)) => true,
        (
            Subscription::ActiveAssetCtx { coin },
            Incoming::ActiveAssetCtx { coin: incoming, .. },
        ) => incoming == coin,
        _ => false,
    }
}

/// Channels whose payload does not carry enough identity to disambiguate
/// multiple subscriptions of the same kind are restricted to one shape.
fn subscription_conflicts(routes: &[Route], new: &Subscription) -> bool {
    routes.iter().any(|route| match (&route.subscription, new) {
        (
            Subscription::L2Book {
                coin: c1,
                n_sig_figs: n1,
                mantissa: m1,
                fast: f1,
            },
            Subscription::L2Book {
                coin: c2,
                n_sig_figs: n2,
                mantissa: m2,
                fast: f2,
            },
        ) => c1 == c2 && (n1, m1, f1) != (n2, m2, f2),
        (Subscription::OrderUpdates { user: u1 }, Subscription::OrderUpdates { user: u2 }) => {
            u1 != u2
        }
        (Subscription::UserEvents { user: u1 }, Subscription::UserEvents { user: u2 }) => u1 != u2,
        _ => false,
    })
}

/// Keep error/diagnostic strings bounded and single-line.
fn summarize(message: &str) -> String {
    const MAX: usize = 512;
    let normalized: String = message
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    if normalized.chars().count() <= MAX {
        normalized
    } else {
        let mut truncated: String = normalized.chars().take(MAX).collect();
        truncated.push_str("...");
        truncated
    }
}

/// Share a file description across local connections. Keep the inode in place
/// so a new process cannot lock a replacement while the old one is in use.
fn lock_signer(
    directory: &std::path::Path,
    chain: Chain,
    signer: Address,
) -> Result<Arc<std::fs::File>, ExchangeError> {
    use sha2::{Digest, Sha256};
    use std::{fs::File, path::PathBuf, sync::OnceLock};
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Weak<File>>>> = OnceLock::new();
    let digest = Sha256::new()
        .chain_update([u8::from(chain.is_mainnet())])
        .chain_update(signer.as_slice())
        .finalize();
    let path = directory.join(format!("{digest:x}.lock"));
    let mut locks = lock(LOCKS.get_or_init(|| Mutex::new(HashMap::new())));
    if let Some(file) = locks.get(&path).and_then(Weak::upgrade) {
        return Ok(file);
    }
    let unavailable = |_| ExchangeError::Transport {
        message: "cannot open signer lock directory or file".into(),
    };
    std::fs::create_dir_all(directory).map_err(unavailable)?;
    let file = File::options()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(unavailable)?;
    file.try_lock().map_err(|error| ExchangeError::Transport {
        message: match error {
            std::fs::TryLockError::WouldBlock => "signer already in use for this network",
            std::fs::TryLockError::Error(_) => "cannot acquire signer lock",
        }
        .into(),
    })?;
    let file = Arc::new(file);
    locks.insert(path, Arc::downgrade(&file));
    Ok(file)
}

/// One nonce allocator per (network, signer) for the whole process.
///
/// Hyperliquid keeps a nonce window per signer, not per connection: two
/// adapters created for the same agent must not allocate the same nonce.
fn shared_nonces(chain: Chain, signer: Address) -> Arc<hypercore::NonceHandler> {
    use std::sync::OnceLock;

    type NonceRegistry = Mutex<HashMap<(bool, Address), Arc<hypercore::NonceHandler>>>;
    static REGISTRY: OnceLock<NonceRegistry> = OnceLock::new();
    let registry = REGISTRY.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (chain.is_mainnet(), signer);
    let mut entries = lock(registry);
    entries
        .entry(key)
        .or_insert_with(|| Arc::new(hypercore::NonceHandler::default()))
        .clone()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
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
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_exponentially_and_caps() {
        let base = Duration::from_millis(100);
        let max = Duration::from_millis(1000);
        assert_eq!(backoff_delay(base, max, 1), Duration::from_millis(200));
        assert_eq!(backoff_delay(base, max, 2), Duration::from_millis(400));
        assert_eq!(backoff_delay(base, max, 3), Duration::from_millis(800));
        assert_eq!(backoff_delay(base, max, 4), Duration::from_millis(1000));
        assert_eq!(backoff_delay(base, max, 99), Duration::from_millis(1000));

        let jittered = jittered_delay(base, max, 2, 3);
        assert!(jittered >= Duration::from_millis(400));
        assert!(jittered <= max);
    }

    #[test]
    fn info_envelope_is_unwrapped_and_preserved_when_missing() {
        let wrapped = json!({ "type": "clearinghouseState", "data": { "withdrawable": "10" } });
        assert_eq!(unwrap_info(wrapped)["withdrawable"], json!("10"));
        let bare = json!([1, 2, 3]);
        assert_eq!(unwrap_info(bare), json!([1, 2, 3]));
    }

    fn offline(base: &str) -> HyperliquidConnection {
        HyperliquidConnection::connect(
            Chain::Testnet,
            Address::default(),
            None,
            Endpoints::new(
                base.parse().unwrap(),
                "ws://127.0.0.1:1/ws".parse().unwrap(),
            ),
            ConnectionConfig {
                reconnect_base_delay: Duration::from_millis(100),
                ..ConnectionConfig::default()
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_reconnect_requested_during_a_rebuild_is_not_repeated() {
        let connection = offline("http://127.0.0.1:1");
        let inner = &connection.inner;
        let until = |ready: fn(&Inner) -> bool| async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !ready(inner) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
        };
        until(|inner| lock(&inner.handle).is_some()).await;
        connection.force_reconnect();
        until(|inner| lock(&inner.handle).is_none()).await;
        connection.force_reconnect();
        until(|inner| lock(&inner.handle).is_some()).await;
        // Longer than another rebuild would need.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(inner.generation.load(Ordering::SeqCst), 2);
        assert!(lock(&inner.handle).is_some());
    }

    #[tokio::test]
    async fn requests_are_not_forwarded_by_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let location = other.local_addr().unwrap();
        let connection = offline(&format!("http://{}", origin.local_addr().unwrap()));
        tokio::spawn(async move {
            let (mut socket, _) = origin.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            let _ = socket.read(&mut request).await.unwrap();
            let reply = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{location}/info\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        });
        let body = json!({"type": "allMids"});
        tokio::select! {
            result = connection.info_http(&body) => assert!(matches!(
                result,
                Err(TransportError::Http { status: 307, .. })
            )),
            _ = other.accept() => panic!("the request followed a redirect"),
        }
    }

    #[test]
    fn http_status_is_extracted_from_library_messages() {
        assert_eq!(parse_http_status("500 Internal Server Error"), Some(500));
        assert_eq!(
            parse_http_status("422 Unprocessable Entity: bad order"),
            Some(422)
        );
        for text in ["500", "500 is not a valid size", "42900 Too Many Requests"] {
            assert_eq!(parse_http_status(text), None, "{text}");
        }
        assert_eq!(
            parse_http_status("[open_orders] HTTP 503 Service Unavailable body=x"),
            Some(503)
        );
        assert_eq!(parse_http_status("HTTP 429 Too Many Requests"), Some(429));
        assert_eq!(parse_http_status("no status here"), None);
        assert_eq!(parse_http_status("HTTP 99"), None);
    }

    #[test]
    fn venue_errors_are_classified_by_shape() {
        assert!(matches!(
            classify_venue("Insufficient margin to place order"),
            ExchangeError::InsufficientMargin { .. }
        ));
        assert!(matches!(
            classify_venue("Rate limit exceeded"),
            ExchangeError::RateLimit { .. }
        ));
        assert!(matches!(
            classify_venue("Order has invalid price"),
            ExchangeError::InvalidOrder { .. }
        ));
        assert!(matches!(
            classify_http(503, "unavailable"),
            ExchangeError::VenueServer { .. }
        ));
        assert!(matches!(
            classify_http(400, "Insufficient margin"),
            ExchangeError::InsufficientMargin { .. }
        ));
    }

    #[test]
    fn documented_rate_limit_messages_are_not_invalid_orders() {
        for message in [
            "Too many cumulative requests sent. Place taker orders to free up some of your rate limit.",
            "Too many requests",
            "Request weight exceeded",
            "Rate limit exceeded",
            "HTTP 429 Too Many Requests",
        ] {
            let error = classify_venue(message);
            assert!(
                matches!(error, ExchangeError::RateLimit { .. }),
                "{message}: {error:?}"
            );
            assert!(error.is_retryable());
        }
        // A price or size that merely contains the digits 429 is not a rate limit.
        assert!(matches!(
            classify_venue("Order has invalid price 64290.0"),
            ExchangeError::InvalidOrder { .. }
        ));
        let structured = json!({
            "error": "Too many cumulative requests sent. Place taker orders to free up some of your rate limit."
        })
        .to_string();
        let error = classify_http(400, &structured);
        assert!(
            matches!(error, ExchangeError::RateLimit { .. }),
            "{error:?}"
        );
        assert!(error.message().starts_with("Too many cumulative requests"));
    }

    #[test]
    fn transport_errors_map_onto_the_exchange_taxonomy() {
        let timeout = TransportError::Timeout { operation: "info" };
        assert!(timeout.is_retryable());
        assert!(matches!(
            timeout.clone().into_exchange_error(),
            ExchangeError::Transport { .. }
        ));
        assert!(TransportError::Http {
            status: 503,
            body: String::new()
        }
        .is_retryable());
        assert!(!TransportError::Http {
            status: 400,
            body: "bad".to_string()
        }
        .is_retryable());
        assert!(!TransportError::Signing {
            message: "bad key".to_string()
        }
        .is_retryable());
    }

    #[test]
    fn cloids_roundtrip_between_bot_and_venue_forms() {
        let text = "0x0123456789abcdef0123456789abcdef";
        let cloid = parse_cloid(text).unwrap();
        assert_eq!(format_cloid(&cloid), text);
        assert!(parse_cloid("not-a-cloid").is_err());
        assert!(parse_cloid("0x1234").is_err());
        // The generated client-order-id shape parses.
        let generated = crate::client_order_id("BTC:1:LONG:entry");
        assert!(parse_cloid(&generated).is_ok());
    }

    #[test]
    fn subscription_routing_matches_only_the_requested_channel() {
        let candle = Subscription::Candle {
            coin: "BTC".to_string(),
            interval: "5m".to_string(),
        };
        let message = Incoming::Candle(Candle {
            open_time: 1,
            close_time: 2,
            coin: "BTC".to_string(),
            interval: "5m".to_string(),
            open: domain::Decimal::ONE,
            high: domain::Decimal::ONE,
            low: domain::Decimal::ONE,
            close: domain::Decimal::ONE,
            volume: domain::Decimal::ONE,
            num_trades: 1,
        });
        assert!(subscription_matches(&candle, &message));

        let other_interval = Subscription::Candle {
            coin: "BTC".to_string(),
            interval: "15m".to_string(),
        };
        assert!(!subscription_matches(&other_interval, &message));

        let bbo = Subscription::Bbo {
            coin: "BTC".to_string(),
        };
        assert!(!subscription_matches(&bbo, &message));
    }

    #[test]
    fn token_bucket_enforces_weight_and_refills() {
        let mut bucket = TokenBucket::new(2.0, 1.0);
        assert!(bucket.try_take(2.0).is_none());
        let wait = bucket.try_take(1.0).expect("bucket must ask to wait");
        assert!(wait > Duration::ZERO);
        assert!(wait <= Duration::from_secs(2));
        let mut disabled = TokenBucket::new(0.0, 0.0);
        assert!(disabled.try_take(1_000.0).is_none());
        let mut debt = TokenBucket::new(2.0, 1.0);
        assert!(debt.try_take(2.0).is_none());
        debt.charge_response(3.0);
        assert!(debt.tokens < 0.0);
        assert!(debt.try_take(1.0).is_some());
        disabled.charge_response(100.0);
        assert!(disabled.try_take(1_000.0).is_none());
    }

    #[test]
    fn token_bucket_extreme_wait_returns_a_bounded_duration() {
        let mut bucket = TokenBucket::new(1.0, f64::MIN_POSITIVE);
        assert_eq!(bucket.try_take(2.0), Some(Duration::MAX));
    }

    #[test]
    fn hostile_input_sweep_rate_limit_refills_do_not_panic() {
        for refill in [
            f64::from_bits(1),
            f64::MIN_POSITIVE,
            0.0,
            f64::NAN,
            f64::INFINITY,
        ] {
            let mut bucket = TokenBucket::new(1.0, refill);
            let _ = bucket.try_take(2.0);
        }
    }

    #[test]
    fn info_weights_are_conservative() {
        use serde_json::json;
        assert_eq!(info_weight(&json!({ "type": "webData3" })), 20.0);
        assert_eq!(info_weight(&json!({ "type": "clearinghouseState" })), 2.0);
        assert_eq!(
            info_weight(&json!({ "type": "spotClearinghouseState" })),
            2.0
        );
        assert_eq!(info_weight(&json!({ "type": "userFillsByTime" })), 20.0);
        assert_eq!(info_weight(&json!({ "type": "candleSnapshot" })), 20.0);
        assert_eq!(info_weight(&json!({ "type": "userRole" })), 60.0);
        assert_eq!(info_weight(&json!({ "type": "unknown" })), 20.0);
    }

    #[test]
    fn action_weight_increases_at_documented_batch_boundaries() {
        use hypersdk::hypercore::types::{BatchCancel, Cancel};
        let batch = |count| {
            Action::Cancel(BatchCancel {
                cancels: vec![Cancel { asset: 0, oid: 1 }; count],
                fast: false,
            })
        };
        assert_eq!(action_weight(&Action::Noop), 1.0);
        assert_eq!(action_weight(&batch(1)), 1.0);
        assert_eq!(action_weight(&batch(39)), 1.0);
        assert_eq!(action_weight(&batch(40)), 2.0);
        assert_eq!(action_weight(&batch(79)), 2.0);
        assert_eq!(action_weight(&batch(80)), 3.0);
    }

    #[test]
    fn response_weight_charges_history_and_candle_groups() {
        use serde_json::json;
        let response = |count| Value::Array(vec![Value::Null; count]);
        let fills = json!({"type": "userFillsByTime"});
        assert_eq!(info_response_weight(&fills, &response(0)), 0.0);
        assert_eq!(info_response_weight(&fills, &response(20)), 1.0);
        assert_eq!(info_response_weight(&fills, &response(21)), 2.0);
        let candles = json!({"type": "candleSnapshot"});
        assert_eq!(info_response_weight(&candles, &response(60)), 1.0);
        assert_eq!(info_response_weight(&candles, &response(61)), 2.0);
        assert_eq!(
            info_response_weight(&json!({"type": "meta"}), &response(100)),
            0.0
        );
    }

    #[test]
    fn signer_lock_excludes_other_processes_until_last_holder_drops() {
        const PROBE: &str = "ROBOPER_TEST_LOCK_PROBE";
        let signer = Address::from([42; 20]);
        if let Some(path) = std::env::var_os(PROBE) {
            let path = std::path::PathBuf::from(path);
            let result = lock_signer(&path, Chain::Testnet, signer);
            assert_eq!(
                result.is_ok(),
                std::env::var("ROBOPER_TEST_AVAILABLE").unwrap() == "yes"
            );
            assert!(lock_signer(&path, Chain::Mainnet, signer).is_ok());
            assert!(lock_signer(&path, Chain::Testnet, Address::from([43; 20])).is_ok());
            return;
        }
        let path = std::env::temp_dir().join(format!("roboperp-probe-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        let probe = |available: &str| {
            let output=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","transport::tests::signer_lock_excludes_other_processes_until_last_holder_drops"])
                .env(PROBE,&path).env("ROBOPER_TEST_AVAILABLE",available).output().unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}"
            );
        };
        let first = lock_signer(&path, Chain::Testnet, signer).unwrap();
        let second = lock_signer(&path, Chain::Testnet, signer).unwrap();
        drop(first);
        probe("no");
        drop(second);
        probe("yes");
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn nonces_are_shared_per_network_and_signer() {
        let a: Address = "0x0000000000000000000000000000000000000001"
            .parse()
            .unwrap();
        let b: Address = "0x0000000000000000000000000000000000000002"
            .parse()
            .unwrap();
        let first = shared_nonces(Chain::Testnet, a);
        let second = shared_nonces(Chain::Testnet, a);
        assert!(Arc::ptr_eq(&first, &second));
        let mainnet = shared_nonces(Chain::Mainnet, a);
        assert!(!Arc::ptr_eq(&first, &mainnet));
        let other = shared_nonces(Chain::Testnet, b);
        assert!(!Arc::ptr_eq(&first, &other));

        let one = first.next();
        let two = second.next();
        assert!(two > one, "shared nonces must be unique and increasing");
    }

    #[test]
    fn long_diagnostics_are_truncated_and_single_line() {
        let message = "line1\nline2\u{0}".repeat(200);
        let summary = summarize(&message);
        assert!(summary.len() <= 515);
        assert!(!summary.contains('\n'));
    }

    #[test]
    fn config_defaults_are_bounded() {
        let config = ConnectionConfig::default();
        assert!(config.request_timeout <= Duration::from_secs(30));
        assert!(config.retry_attempts >= 1);
        assert!(
            backoff_delay(
                config.retry_base_delay,
                config.retry_max_delay,
                config.retry_attempts,
            ) <= config.retry_max_delay
        );
    }
}
