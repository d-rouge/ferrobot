//! Non-blocking admission gate and controller audit producer. Persistence
//! runs on its own thread, including all filesystem syncs and database waits.
mod decisions;
mod operations;
pub(crate) use operations::Order;
mod writer;
pub(crate) use decisions::Observed;

use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

use crate::qualification::Clock;
use ::audit::{
    AuditEvent, AuditScope, ConfigChange, ConfigChangedRecord, OperatorCommandRecord, SpoolConfig,
    StartupRecord,
};
use domain::trace::Mode;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use telemetry::PgStore;
use tokio::sync::{mpsc, oneshot};

pub const UNAVAILABLE: &str = "audit_unavailable";
type TimeSource = Arc<dyn Clock + Send + Sync>;

pub struct WallClock;
impl Clock for WallClock {
    fn now_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Keep account identifiers out of the venue evidence collection.
pub fn venue_scope(bot: &str, execution_scope: &str) -> String {
    format!("{bot}:{}", hash(execution_scope.as_bytes()))
}

pub fn scope(bot: &str, network: &str, market: &str, account: &str, mode: Mode) -> AuditScope {
    AuditScope {
        bot: bot.into(),
        network: network.into(),
        market: market.into(),
        account_ref: hash(account.as_bytes()),
        mode,
    }
}

#[derive(Default)]
struct Status {
    operations: std::sync::Mutex<operations::Changes>,
    force_anchor: AtomicBool,
    chain: std::sync::Mutex<Option<(String, chrono::NaiveDate, String)>>,
    ready_until: AtomicI64,
    lost: AtomicU64,
    queued: AtomicU64,
    bytes: AtomicU64,
    remaining: AtomicU64,
    oldest: AtomicI64,
    latency: AtomicU64,
    day_bytes: AtomicU64,
}

struct Observation {
    recorded: i64,
    observed: i64,
    signal: Option<String>,
    trade: Option<String>,
    intent: Option<String>,
    client: Option<String>,
    event: AuditEvent,
}

enum Message {
    Event(Box<Observation>),
    Close(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct Recorder {
    tx: mpsc::Sender<Message>,
    status: Arc<Status>,
    clock: TimeSource,
}

impl std::fmt::Debug for Recorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorder").finish_non_exhaustive()
    }
}

impl Recorder {
    pub fn start(
        scope: AuditScope,
        settings: &Value,
        store: Option<PgStore>,
    ) -> Result<Self, String> {
        let path = std::env::var_os("ROBOPER_AUDIT_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("audit-spool"));
        Self::spawn(
            scope,
            settings,
            store,
            path,
            SpoolConfig::default(),
            Arc::new(WallClock),
        )
    }

    pub fn spawn(
        scope: AuditScope,
        settings: &Value,
        store: Option<PgStore>,
        dir: PathBuf,
        limits: SpoolConfig,
        clock: TimeSource,
    ) -> Result<Self, String> {
        let key = telemetry::AuditStore::lease_id(&scope).map_err(|e| e.0)?;
        limits.validate().map_err(|e| e.0)?;
        let path = dir.join(format!("{}.ndjson", hash(key.as_bytes())));
        // The two history feeds and a full EMA warmup can deliver up to
        // 1,500 observations before the worker gets a scheduling turn.
        let (tx, rx) = mpsc::channel(2048);
        let recorder = Self {
            tx,
            status: Arc::default(),
            clock,
        };
        let startup = AuditEvent::Startup(StartupRecord {
            binary_version: env!("CARGO_PKG_VERSION").into(),
            config_hash: config_hash(settings),
            policy_version: None,
        });
        let status = recorder.status.clone();
        let clock = recorder.clock.clone();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| "audit runtime unavailable")?;
        std::thread::Builder::new()
            .name("audit-recorder".into())
            .spawn(move || {
                rt.block_on(async {
                    // This runtime needs its own connections: the caller's
                    // are driven by the trading loop.
                    let store = store.map(|store| store.reopen());
                    writer::Writer::new(scope, store, path, limits, clock, status)
                        .run(rx, startup)
                        .await;
                });
            })
            .map_err(|_| "audit worker unavailable")?;
        Ok(recorder)
    }

    pub fn blocked(&self) -> bool {
        self.tx.is_closed()
            || self.status.lost.load(Ordering::Acquire) > 0
            || self.status.ready_until.load(Ordering::Acquire) <= self.clock.now_ms()
    }

    pub fn metrics(&self) -> Value {
        let s = &self.status;
        let oldest = s.oldest.load(Ordering::Relaxed);
        json!({"available":!self.blocked(), "spoolRecords":s.queued.load(Ordering::Relaxed),
            "spoolBytes":s.bytes.load(Ordering::Relaxed), "remainingBytes":s.remaining.load(Ordering::Relaxed),
            "oldestMs":if oldest>0 {self.clock.now_ms().saturating_sub(oldest).max(0)} else {0},
            "lastWriteMs":s.latency.load(Ordering::Relaxed),"sessionBytesToday":s.day_bytes.load(Ordering::Relaxed)})
    }

    fn emit(&self, event: AuditEvent) {
        self.observe(event, self.clock.now_ms(), None, None);
    }

    pub(crate) fn observe(
        &self,
        event: AuditEvent,
        observed: i64,
        signal: Option<&str>,
        trade: Option<&str>,
    ) {
        self.linked(event, observed, signal, trade, None, None);
    }

    fn linked(
        &self,
        event: AuditEvent,
        observed: i64,
        signal: Option<&str>,
        trade: Option<&str>,
        intent: Option<&str>,
        client: Option<&str>,
    ) {
        let item = Observation {
            intent: intent.map(str::to_owned),
            client: client.map(str::to_owned),
            recorded: self.clock.now_ms(),
            observed,
            signal: signal.map(str::to_owned),
            trade: trade.map(str::to_owned),
            event,
        };
        if self.tx.try_send(Message::Event(Box::new(item))).is_err() {
            self.loss();
        }
    }

    pub(crate) fn loss(&self) {
        self.status.force_anchor.store(true, Ordering::Release);
        self.status.lost.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn command(&self, stop: bool, reason: Option<&str>) {
        // Never retain a client-supplied identity or arbitrary free text.
        let reason = match reason {
            Some(
                code @ ("maintenance" | "operator" | "risk_limit" | "emergency" | "manual"
                | "controller_stop" | "test"),
            ) => code,
            Some(_) => "redacted",
            None if stop => "controller_stop",
            None => "controller_start",
        };
        self.emit(AuditEvent::OperatorCommand(OperatorCommandRecord {
            command: if stop { "/stop" } else { "/start" }.into(),
            actor: None,
            reason: Some(reason.into()),
        }));
    }

    pub(crate) fn changed(&self, before: &Value, after: &Value) {
        let changes = FIELDS
            .iter()
            .filter_map(|field| {
                let a = number(before, field);
                let b = number(after, field);
                (a != b).then(|| ConfigChange {
                    field: (*field).into(),
                    before: a,
                    after: b,
                })
            })
            .collect();
        self.emit(AuditEvent::ConfigChanged(ConfigChangedRecord {
            config_hash: config_hash(after),
            previous_hash: Some(config_hash(before)),
            changes,
        }));
    }

    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if tokio::time::timeout(Duration::from_secs(5), async {
            self.tx.send(Message::Close(tx)).await.map_err(|_| ())?;
            rx.await.map_err(|_| ())
        })
        .await
            != Ok(Ok(()))
        {
            eprintln!("audit session closure unconfirmed");
        }
    }
}

// Explicit numeric settings only. Hash the entire configuration, never
// persist its JSON representation or arbitrary keys in a change record.
const FIELDS: &[&str] = &[
    "/risk/max_daily_trades",
    "/risk/max_daily_loss",
    "/risk/max_drawdown_pct",
    "/risk/max_spread_bps",
    "/risk/max_atr_pct",
    "/risk/cooldown_candles",
    "/risk/fee_bps",
    "/risk/slippage_bps",
    "/risk/stop_gap_bps",
    "/risk/thin_book_bps",
    "/risk/max_clock_skew_ms",
    "/risk/risk_per_trade",
    "/risk/leverage",
    "/risk/min_order_value_usd",
    "/risk/max_margin_utilization",
    "/risk/max_account_notional_usd",
    "/portfolio_limits/max_notional_usd",
    "/portfolio_limits/max_margin_utilization",
    "/portfolio_limits/max_open_positions",
    "/portfolio_limits/max_daily_loss_pct",
    "/strategy/fast_period",
    "/strategy/slow_period",
    "/strategy/signal_period",
    "/strategy/atr_period",
    "/strategy/stop_atr_multiple",
    "/strategy/take_profit_r",
    "/entryIntervalMs",
    "/paper/leverage",
    "/paper/feeBps",
    "/paper/slippageBps",
];
fn number(v: &Value, key: &str) -> Option<String> {
    v.pointer(key)
        .filter(|n| n.is_number())
        .map(Value::to_string)
}
fn config_hash(settings: &Value) -> String {
    hash(settings.to_string().as_bytes())
}
