//! PostgreSQL adapter for durable risk state, leases, safety publication and
//! operational events. The deterministic contracts live in the crate root;
//! this module is the storage edge.
//!
//! Every guarded write locks the row that proves ownership (`FOR UPDATE`) and
//! commits with it. Under READ COMMITTED a writer that waited for a takeover
//! re-evaluates its condition on the new row, so a stale owner matches nothing.

use core::fmt;
use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Postgres, Row, Transaction};

use crate::{BotDescription, BotLogEntry, ExecutionMode, Network};

mod audit_store;
pub use audit_store::{AuditAppend, AuditStore};
mod strategy_checkpoints;

static MIGRATIONS: Migrator = sqlx::migrate!("./migrations");

/// A caller must regain control well inside a 60 s execution lease, even when
/// the server disappears without closing the connection.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StoreError {}

impl From<sqlx::Error> for StoreError {
    fn from(value: sqlx::Error) -> Self {
        Self(format!("postgres: {value}"))
    }
}

fn error(message: &str) -> StoreError {
    StoreError(message.to_string())
}

fn time(ms: i64) -> Result<DateTime<Utc>, StoreError> {
    DateTime::from_timestamp_millis(ms).ok_or_else(|| error("timestamp out of range"))
}

fn signed(value: u64, message: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| error(message))
}

fn epoch(value: u64) -> Result<i64, StoreError> {
    signed(value, "lease epoch overflow")
}

/// PostgreSQL cannot store U+0000 inside jsonb. Replace it, so text from
/// outside cannot make a state impossible to save.
fn storable(value: &mut Value) {
    match value {
        Value::String(text) if text.contains('\0') => *text = text.replace('\0', "\u{fffd}"),
        Value::Array(items) => items.iter_mut().for_each(storable),
        Value::Object(fields) => {
            if fields.keys().any(|key| key.contains('\0')) {
                *fields = std::mem::take(fields)
                    .into_iter()
                    .map(|(key, value)| (key.replace('\0', "\u{fffd}"), value))
                    .collect();
            }
            fields.values_mut().for_each(storable);
        }
        _ => {}
    }
}

fn encode(value: &impl Serialize, what: &str) -> Result<Json<Value>, StoreError> {
    let mut value =
        serde_json::to_value(value).map_err(|e| StoreError(format!("encode {what}: {e}")))?;
    storable(&mut value);
    Ok(Json(value))
}

fn encode_object(value: &impl Serialize, what: &str) -> Result<Json<Value>, StoreError> {
    let value = encode(value, what)?;
    if !value.0.is_object() {
        return Err(StoreError(format!("encode {what}: expected an object")));
    }
    Ok(value)
}

fn decode<T: DeserializeOwned>(value: Value, what: &str) -> Result<T, StoreError> {
    serde_json::from_value(value).map_err(|e| StoreError(format!("decode {what}: {e}")))
}

async fn bounded<T>(
    operation: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .map_err(|_| error("postgres: operation timed out"))?
}

/// Lock the active lease row until the transaction ends.
async fn lock_owned_lease(
    tx: &mut PgConnection,
    scope_id: &str,
    owner: &str,
    fencing_epoch: u64,
    now_ms: i64,
) -> Result<bool, StoreError> {
    if scope_id.is_empty() || owner.is_empty() || now_ms < 0 {
        return Err(error("invalid checkpoint scope or timestamp"));
    }
    Ok(sqlx::query(
        "SELECT 1 FROM bot.execution_leases
         WHERE lease_id = $1 AND owner = $2 AND epoch = $3 AND expires_at > $4
         FOR UPDATE",
    )
    .bind(scope_id)
    .bind(owner)
    .bind(epoch(fencing_epoch)?)
    .bind(time(now_ms)?)
    .fetch_optional(tx)
    .await?
    .is_some())
}

/// Acquired ownership lease view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseRecord {
    pub lease_id: String,
    pub owner: String,
    pub epoch: u64,
    pub expires_at_ms: i64,
}

/// A durable execution checkpoint and the revision that was read with it.
pub struct ExchangeCheckpoint {
    pub revision: u64,
    pub state: Option<serde_json::Value>,
}

/// A bot's current exchange scope, independently of per-scope lease epochs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotExecutionScope {
    pub scope_id: String,
    pub owner: String,
    pub epoch: u64,
    pub expires_at_ms: i64,
}

/// A persisted in-flight account risk reservation (exchange-only guard).
#[derive(Debug, Clone, PartialEq)]
pub struct AccountReservationRecord {
    pub id: String,
    pub notional_usd: f64,
    pub margin_usd: f64,
    pub expires_at_ms: i64,
}

/// First verified account value of a UTC day and the venue time it was
/// observed at.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccountDailyBaseline {
    pub equity_usd: f64,
    pub as_of_ms: i64,
}

/// Ownership of one account-risk operation. Tokens are unique even when two
/// attempts concern the same reservation.
pub struct AccountRiskLock {
    account_key: String,
    token: String,
}

/// Raw read-only documents needed to build a daily audit bundle. Values are
/// JSON copies; the audit command never writes through this API.
#[derive(Debug, Clone, Default)]
pub struct AuditDocuments {
    pub venue_history: Vec<domain::model::VenueHistory>,
    pub audit_log: Vec<audit::AuditRecord>,
    pub audit_late: Vec<audit::AuditRecord>,
    pub audit_gaps: Vec<Value>,
    pub bot: Option<Value>,
    pub risk_states: Vec<Value>,
    pub safety_states: Vec<Value>,
    pub execution_leases: Vec<Value>,
    /// SampleBot journal, intents, allocations and candle cache. This engine
    /// never wrote them, so the PostgreSQL store has no such tables and leaves
    /// these four empty. The audit reports them as sources not read.
    pub execution_events: Vec<Value>,
    pub execution_intents: Vec<Value>,
    pub capital_allocations: Vec<Value>,
    pub market_candles: Vec<Value>,
}

/// Drop absent fields and give timestamps as epoch milliseconds.
fn object(fields: Vec<(&str, Option<Value>)>) -> Value {
    Value::Object(
        fields
            .into_iter()
            .filter_map(|(key, value)| Some((key.to_string(), value?)))
            .collect(),
    )
}

fn millis(row: &PgRow, column: &str) -> Result<Option<Value>, StoreError> {
    Ok(row
        .try_get::<Option<DateTime<Utc>>, _>(column)?
        .map(|at| at.timestamp_millis().into()))
}

fn field(row: &PgRow, column: &str) -> Result<Option<Value>, StoreError> {
    Ok(row.try_get(column)?)
}

fn text(row: &PgRow, column: &str) -> Result<Option<Value>, StoreError> {
    Ok(row.try_get::<Option<String>, _>(column)?.map(Value::String))
}

fn integer(row: &PgRow, column: &str) -> Result<Option<Value>, StoreError> {
    Ok(row.try_get::<Option<i64>, _>(column)?.map(Value::from))
}

fn bot_document(row: &PgRow) -> Result<Value, StoreError> {
    let id = text(row, "bot_id")?;
    Ok(object(vec![
        ("_id", id.clone()),
        ("name", id),
        ("settings", field(row, "settings")?),
        ("description", field(row, "description")?),
        ("network", text(row, "network")?),
        (
            "capabilities",
            text(row, "execution_mode")?.map(|mode| json!({"executionMode": mode})),
        ),
        ("runtime", field(row, "runtime")?),
        ("connectionHealth", field(row, "connection_health")?),
        ("safety", field(row, "safety")?),
        (
            "strategyEnabled",
            row.try_get::<Option<bool>, _>("strategy_enabled")?
                .map(Value::from),
        ),
        (
            "allocationPendingRestart",
            row.try_get::<Option<bool>, _>("allocation_pending_restart")?
                .map(Value::from),
        ),
        ("startedAt", millis(row, "started_at")?),
        ("lastSeenAt", millis(row, "last_seen_at")?),
        ("updatedAt", millis(row, "updated_at")?),
    ]))
}

fn lease_document(row: &PgRow) -> Result<Value, StoreError> {
    Ok(object(vec![
        ("_id", text(row, "lease_id")?),
        ("owner", text(row, "owner")?),
        ("epoch", integer(row, "epoch")?),
        ("expiresAt", millis(row, "expires_at")?),
        ("updatedAt", millis(row, "updated_at")?),
        ("checkpoint", field(row, "checkpoint")?),
        ("checkpointRevision", integer(row, "checkpoint_revision")?),
        ("checkpointUpdatedAt", millis(row, "checkpoint_updated_at")?),
    ]))
}

/// Byte range of the scopes that belong to one bot (`<bot>:...`).
fn scope_range(bot: &str) -> (String, String) {
    (format!("{bot}:"), format!("{bot};"))
}

/// PostgreSQL store used by the risk runtime and testnet qualification.
#[derive(Debug, Clone)]
pub struct PgStore {
    options: PgConnectOptions,
    pool: PgPool,
}

/// Apply pending migrations with a role that may create objects. Bots connect
/// with a narrower role and only check the result.
pub async fn migrate(uri: &str) -> Result<(), StoreError> {
    let options = PgConnectOptions::from_str(uri)?.options([("search_path", "bot")]);
    let mut connection = PgConnection::connect_with(&options).await?;
    // Serialize concurrent runs, including the schema creation. Closing the
    // connection releases the lock.
    sqlx::query("SELECT pg_advisory_lock(hashtext('roboperp-bot migrate'))")
        .execute(&mut connection)
        .await?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'bot')")
            .fetch_one(&mut connection)
            .await?;
    if !exists {
        sqlx::query("CREATE SCHEMA IF NOT EXISTS bot")
            .execute(&mut connection)
            .await?;
    }
    MIGRATIONS
        .run(&mut connection)
        .await
        .map_err(|e| StoreError(format!("postgres migration: {e}")))?;
    connection.close().await?;
    Ok(())
}

impl PgStore {
    /// Validate the URI and open connections on demand, so an unreachable
    /// server fails the first operation rather than the construction.
    pub async fn connect(uri: &str) -> Result<Self, StoreError> {
        // Server-side limits release row locks held by a stalled bot before
        // they can delay another owner. `synchronous_commit` keeps an
        // acknowledged write durable whatever the server default is.
        let options = PgConnectOptions::from_str(uri)?
            .application_name("roboperp-bot")
            .options([
                ("lock_timeout", "2s"),
                ("statement_timeout", "8s"),
                ("idle_in_transaction_session_timeout", "10s"),
                ("synchronous_commit", "on"),
                ("tcp_keepalives_idle", "10"),
                ("tcp_keepalives_interval", "5"),
                ("tcp_keepalives_count", "3"),
            ]);
        if options.get_database().is_none() {
            return Err(error("PostgreSQL URI must include a database name"));
        }
        Ok(Self::open(options))
    }

    fn open(options: PgConnectOptions) -> Self {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(ACQUIRE_TIMEOUT)
            .connect_lazy_with(options.clone());
        Self { options, pool }
    }

    /// Open a separate pool on the calling runtime. A connection is driven by
    /// the runtime that opened it, so threads with their own runtime must not
    /// share one.
    pub fn reopen(&self) -> Self {
        Self::open(self.options.clone())
    }

    /// Refuse to run on a database that lacks a migration this binary needs.
    pub async fn verify_schema(&self) -> Result<(), StoreError> {
        bounded(async {
            let applied: Option<i64> =
                sqlx::query_scalar("SELECT max(version) FROM bot._sqlx_migrations WHERE success")
                    .fetch_one(&self.pool)
                    .await
                    .map_err(|e| {
                        StoreError(format!(
                            "postgres schema unavailable, run `roboperp-bot migrate`: {e}"
                        ))
                    })?;
            let required = MIGRATIONS.iter().map(|migration| migration.version).max();
            if applied < required {
                return Err(error(
                    "postgres schema is out of date, run `roboperp-bot migrate`",
                ));
            }
            Ok(())
        })
        .await
    }

    pub async fn latest_venue_boundary(
        &self,
        scope: &str,
    ) -> Result<Option<domain::model::VenueBoundary>, StoreError> {
        bounded(async {
            let row: Option<Json<domain::model::VenueBoundary>> = sqlx::query_scalar(
                "SELECT history->'end' FROM bot.audit_venue_history
                 WHERE scope = $1 ORDER BY end_at DESC LIMIT 1",
            )
            .bind(scope)
            .fetch_optional(&self.pool)
            .await?;
            Ok(row.map(|boundary| boundary.0))
        })
        .await
    }

    pub async fn save_venue_history(
        &self,
        history: &domain::model::VenueHistory,
    ) -> Result<(), StoreError> {
        bounded(async {
            sqlx::query(
                "INSERT INTO bot.audit_venue_history (scope, end_at, history) VALUES ($1, $2, $3)",
            )
            .bind(&history.scope)
            .bind(time(history.end.at_ms)?)
            .bind(encode(history, "venue history")?)
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    pub async fn save_risk_state(
        &self,
        scope_id: &str,
        state: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if scope_id.is_empty() {
            return Err(error("risk state scope id is required"));
        }
        bounded(async {
            sqlx::query(
                "INSERT INTO bot.risk_states (scope_id, state, updated_at) VALUES ($1, $2, $3)
                 ON CONFLICT (scope_id)
                 DO UPDATE SET state = EXCLUDED.state, updated_at = EXCLUDED.updated_at",
            )
            .bind(scope_id)
            .bind(encode_object(state, "risk state")?)
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    /// Compare-and-swap a risk state row bound to an owner and fencing
    /// epoch. A stale writer (old revision, wrong owner or stale epoch) is
    /// rejected instead of overwriting the newer state.
    #[allow(clippy::too_many_arguments)]
    pub async fn save_risk_state_fenced(
        &self,
        scope_id: &str,
        state: &Value,
        expected_revision: u64,
        next_revision: u64,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if scope_id.is_empty()
            || owner.is_empty()
            || Some(next_revision) != expected_revision.checked_add(1)
        {
            return Err(error("invalid fenced risk state save"));
        }
        let next = signed(next_revision, "revision overflow")?;
        let state = encode_object(state, "risk state")?;
        bounded(async {
            let (query, rejected) = if expected_revision == 0 {
                (
                    "INSERT INTO bot.risk_states
                         (scope_id, state, revision, owner, fencing_epoch, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (scope_id) DO NOTHING",
                    "risk state was created concurrently",
                )
            } else {
                (
                    "UPDATE bot.risk_states SET state = $2, revision = $3, updated_at = $6
                     WHERE scope_id = $1 AND revision = $3 - 1
                       AND owner = $4 AND fencing_epoch = $5",
                    "stale or fenced risk state writer rejected",
                )
            };
            let result = sqlx::query(query)
                .bind(scope_id)
                .bind(state)
                .bind(next)
                .bind(owner)
                .bind(epoch(fencing_epoch)?)
                .bind(time(now_ms)?)
                .execute(&self.pool)
                .await?;
            if result.rows_affected() != 1 {
                return Err(error(rejected));
            }
            Ok(())
        })
        .await
    }

    /// Current revision/ownership metadata for a scope, if saved.
    pub async fn risk_state_revision(
        &self,
        scope_id: &str,
    ) -> Result<Option<(u64, String, u64)>, StoreError> {
        bounded(async {
            let row: Option<(Option<i64>, Option<String>, Option<i64>)> = sqlx::query_as(
                "SELECT revision, owner, fencing_epoch FROM bot.risk_states WHERE scope_id = $1",
            )
            .bind(scope_id)
            .fetch_optional(&self.pool)
            .await?;
            Ok(row.map(|(revision, owner, epoch)| {
                (
                    revision.unwrap_or(0).max(0) as u64,
                    owner.unwrap_or_default(),
                    epoch.unwrap_or(0).max(0) as u64,
                )
            }))
        })
        .await
    }

    pub async fn load_risk_state(&self, scope_id: &str) -> Result<Option<Value>, StoreError> {
        bounded(async {
            Ok(
                sqlx::query_scalar("SELECT state FROM bot.risk_states WHERE scope_id = $1")
                    .bind(scope_id)
                    .fetch_optional(&self.pool)
                    .await?,
            )
        })
        .await
    }

    /// Acquire or renew the scoped lease atomically. A live lease held by
    /// another owner fails closed (the conditional update returns no row).
    pub async fn acquire_lease(
        &self,
        lease_id: &str,
        owner: &str,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<LeaseRecord, StoreError> {
        if lease_id.is_empty() || owner.is_empty() || ttl_ms <= 0 || now_ms < 0 {
            return Err(error("invalid lease request"));
        }
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
        bounded(async {
            let epoch: Option<i64> = sqlx::query_scalar(
                "INSERT INTO bot.execution_leases AS lease
                     (lease_id, owner, epoch, expires_at, updated_at)
                 VALUES ($1, $2, 1, $3, $4)
                 ON CONFLICT (lease_id) DO UPDATE
                 SET owner = EXCLUDED.owner, epoch = lease.epoch + 1,
                     expires_at = EXCLUDED.expires_at, updated_at = EXCLUDED.updated_at
                 WHERE lease.owner = EXCLUDED.owner OR lease.expires_at <= EXCLUDED.updated_at
                 RETURNING epoch",
            )
            .bind(lease_id)
            .bind(owner)
            .bind(time(expires_at_ms)?)
            .bind(time(now_ms)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StoreError(format!("lease unavailable: {e}")))?;
            let epoch =
                epoch.ok_or_else(|| error("lease unavailable: held by another active owner"))?;
            Ok(LeaseRecord {
                lease_id: lease_id.to_string(),
                owner: owner.to_string(),
                epoch: u64::try_from(epoch).map_err(|_| error("lease epoch is out of range"))?,
                expires_at_ms,
            })
        })
        .await
    }

    /// Verify and extend an owned lease with its fencing epoch.
    pub async fn renew_lease(
        &self,
        lease_id: &str,
        owner: &str,
        fencing_epoch: u64,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if lease_id.is_empty() || owner.is_empty() || ttl_ms <= 0 || now_ms < 0 {
            return Err(error("invalid lease renewal"));
        }
        bounded(async {
            let result = sqlx::query(
                "UPDATE bot.execution_leases SET expires_at = $4, updated_at = $5
                 WHERE lease_id = $1 AND owner = $2 AND epoch = $3 AND expires_at > $5",
            )
            .bind(lease_id)
            .bind(owner)
            .bind(epoch(fencing_epoch)?)
            .bind(time(now_ms.saturating_add(ttl_ms))?)
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(result.rows_affected() == 1)
        })
        .await
    }

    pub async fn release_lease(
        &self,
        lease_id: &str,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        bounded(async {
            let epoch = epoch(fencing_epoch)?;
            let mut tx = self.pool.begin().await?;
            sqlx::query(
                "UPDATE bot.execution_leases SET expires_at = 'epoch', updated_at = $4
                 WHERE lease_id = $1 AND owner = $2 AND epoch = $3",
            )
            .bind(lease_id)
            .bind(owner)
            .bind(epoch)
            .bind(time(now_ms)?)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE bot.bot_execution_scopes SET expires_at = 'epoch'
                 WHERE scope_id = $1 AND owner = $2 AND epoch = $3",
            )
            .bind(lease_id)
            .bind(owner)
            .bind(epoch)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn bot_execution_scope(
        &self,
        bot: &str,
    ) -> Result<Option<BotExecutionScope>, StoreError> {
        bounded(async {
            let row: Option<(String, String, i64, DateTime<Utc>)> = sqlx::query_as(
                "SELECT scope_id, owner, epoch, expires_at
                 FROM bot.bot_execution_scopes WHERE bot_id = $1",
            )
            .bind(bot)
            .fetch_optional(&self.pool)
            .await?;
            row.map(|(scope_id, owner, epoch, expires_at)| {
                Ok(BotExecutionScope {
                    scope_id,
                    owner,
                    epoch: u64::try_from(epoch)
                        .map_err(|_| error("invalid bot execution scope"))?,
                    expires_at_ms: expires_at.timestamp_millis(),
                })
            })
            .transpose()
        })
        .await
    }

    /// Renew the bot binding or atomically replace the exact prior binding the
    /// caller checked. Two different scopes cannot claim the same bot together.
    pub async fn save_bot_execution_scope(
        &self,
        bot: &str,
        expected: Option<&BotExecutionScope>,
        scope: &BotExecutionScope,
    ) -> Result<bool, StoreError> {
        bounded(async {
            let query = if expected.is_some() {
                sqlx::query(
                    "UPDATE bot.bot_execution_scopes
                     SET scope_id = $2, owner = $3, epoch = $4, expires_at = $5
                     WHERE bot_id = $1
                       AND scope_id = $6 AND owner = $7 AND epoch = $8 AND expires_at = $9",
                )
            } else {
                sqlx::query(
                    "INSERT INTO bot.bot_execution_scopes
                         (bot_id, scope_id, owner, epoch, expires_at)
                     VALUES ($1, $2, $3, $4, $5) ON CONFLICT (bot_id) DO NOTHING",
                )
            };
            let mut query = query
                .bind(bot)
                .bind(&scope.scope_id)
                .bind(&scope.owner)
                .bind(epoch(scope.epoch)?)
                .bind(time(scope.expires_at_ms)?);
            if let Some(expected) = expected {
                query = query
                    .bind(&expected.scope_id)
                    .bind(&expected.owner)
                    .bind(epoch(expected.epoch)?)
                    .bind(time(expected.expires_at_ms)?);
            }
            Ok(query.execute(&self.pool).await?.rows_affected() == 1)
        })
        .await
    }

    /// Read the last durable checkpoint when verifying that a previous scope
    /// is flat. This read does not authorize actions in that scope.
    pub async fn previous_exchange_checkpoint(
        &self,
        scope_id: &str,
    ) -> Result<Option<Value>, StoreError> {
        bounded(async {
            let row: Option<Option<Value>> = sqlx::query_scalar(
                "SELECT checkpoint FROM bot.execution_leases WHERE lease_id = $1",
            )
            .bind(scope_id)
            .fetch_optional(&self.pool)
            .await?;
            Ok(row.flatten())
        })
        .await
    }

    /// Read the checkpoint and revision atomically from the active lease.
    pub async fn load_exchange_checkpoint(
        &self,
        scope_id: &str,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<ExchangeCheckpoint, StoreError> {
        if scope_id.is_empty() || owner.is_empty() || now_ms < 0 {
            return Err(error("invalid checkpoint scope or timestamp"));
        }
        bounded(async {
            let (state, revision): (Option<Value>, Option<i64>) = sqlx::query_as(
                "SELECT checkpoint, checkpoint_revision FROM bot.execution_leases
                 WHERE lease_id = $1 AND owner = $2 AND epoch = $3 AND expires_at > $4",
            )
            .bind(scope_id)
            .bind(owner)
            .bind(epoch(fencing_epoch)?)
            .bind(time(now_ms)?)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| error("execution checkpoint requires the current ownership lease"))?;
            Ok(ExchangeCheckpoint {
                revision: u64::try_from(revision.unwrap_or(0))
                    .map_err(|_| error("invalid execution checkpoint revision"))?,
                state,
            })
        })
        .await
    }

    /// Save a single risk and safety checkpoint using the writer's observed
    /// revision. The lease and checkpoint share a row, so takeover and
    /// writes cannot race between an ownership check and a separate upsert.
    pub async fn save_exchange_checkpoint(
        &self,
        scope_id: &str,
        owner: &str,
        fencing_epoch: u64,
        expected_revision: u64,
        checkpoint: &Value,
        now_ms: i64,
    ) -> Result<u64, StoreError> {
        if scope_id.is_empty() || owner.is_empty() || now_ms < 0 {
            return Err(error("invalid checkpoint scope or timestamp"));
        }
        let expected = signed(expected_revision, "checkpoint revision overflow")?;
        let next = expected
            .checked_add(1)
            .ok_or_else(|| error("checkpoint revision overflow"))?;
        let state = encode_object(checkpoint, "execution checkpoint")?;
        bounded(async {
            let result = sqlx::query(
                "UPDATE bot.execution_leases
                 SET checkpoint = $6, checkpoint_revision = $7, checkpoint_updated_at = $4
                 WHERE lease_id = $1 AND owner = $2 AND epoch = $3 AND expires_at > $4
                   AND coalesce(checkpoint_revision, 0) = $5",
            )
            .bind(scope_id)
            .bind(owner)
            .bind(epoch(fencing_epoch)?)
            .bind(time(now_ms)?)
            .bind(expected)
            .bind(state)
            .bind(next)
            .execute(&self.pool)
            .await?;
            if result.rows_affected() != 1 {
                return Err(error(
                    "stale execution checkpoint revision or ownership lease",
                ));
            }
            Ok(next as u64)
        })
        .await
    }

    /// Persist the durable safety state (intents, lease, reconciliation).
    pub async fn save_safety_state(
        &self,
        scope_id: &str,
        state: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if scope_id.is_empty() {
            return Err(error("safety state scope id is required"));
        }
        bounded(async {
            sqlx::query(
                "INSERT INTO bot.safety_states (scope_id, state, updated_at) VALUES ($1, $2, $3)
                 ON CONFLICT (scope_id)
                 DO UPDATE SET state = EXCLUDED.state, updated_at = EXCLUDED.updated_at",
            )
            .bind(scope_id)
            .bind(encode_object(state, "safety state")?)
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    pub async fn load_safety_state(&self, scope_id: &str) -> Result<Option<Value>, StoreError> {
        bounded(async {
            Ok(
                sqlx::query_scalar("SELECT state FROM bot.safety_states WHERE scope_id = $1")
                    .bind(scope_id)
                    .fetch_optional(&self.pool)
                    .await?,
            )
        })
        .await
    }

    /// Acquire a short-lived account-risk mutex scoped to venue/network/account.
    /// This serializes reservation checks across concurrent bots.
    pub async fn acquire_account_risk_lock(
        &self,
        account_key: &str,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<Option<AccountRiskLock>, StoreError> {
        if account_key.is_empty() || ttl_ms <= 0 || now_ms < 0 {
            return Err(error("invalid account risk lock request"));
        }
        bounded(async {
            let token: Option<String> = sqlx::query_scalar(
                "INSERT INTO bot.account_risk_mutex AS mutex
                     (account_key, token, expires_at, updated_at)
                 VALUES ($1, gen_random_uuid()::text, $2, $3)
                 ON CONFLICT (account_key) DO UPDATE
                 SET token = EXCLUDED.token, expires_at = EXCLUDED.expires_at,
                     updated_at = EXCLUDED.updated_at
                 WHERE mutex.expires_at <= EXCLUDED.updated_at
                 RETURNING token",
            )
            .bind(account_key)
            .bind(time(now_ms.saturating_add(ttl_ms))?)
            .bind(time(now_ms)?)
            .fetch_optional(&self.pool)
            .await?;
            Ok(token.map(|token| AccountRiskLock {
                account_key: account_key.to_string(),
                token,
            }))
        })
        .await
    }

    pub async fn release_account_risk_lock(
        &self,
        lock: &AccountRiskLock,
    ) -> Result<(), StoreError> {
        bounded(async {
            sqlx::query("DELETE FROM bot.account_risk_mutex WHERE account_key = $1 AND token = $2")
                .bind(&lock.account_key)
                .bind(&lock.token)
                .execute(&self.pool)
                .await?;
            Ok(())
        })
        .await
    }

    /// Lock the mutex row in the caller's transaction to exclude a concurrent
    /// takeover while the reservation change commits.
    async fn fenced_account_risk_write(
        &self,
        lock: &AccountRiskLock,
        now_ms: i64,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut tx = self.pool.begin().await?;
        let owned = sqlx::query(
            "SELECT 1 FROM bot.account_risk_mutex
             WHERE account_key = $1 AND token = $2 AND expires_at > $3 FOR UPDATE",
        )
        .bind(&lock.account_key)
        .bind(&lock.token)
        .bind(time(now_ms)?)
        .fetch_optional(&mut *tx)
        .await?;
        if owned.is_none() {
            return Err(error(
                "account risk lock expired before the reservation write",
            ));
        }
        Ok(tx)
    }

    /// List unexpired reservations for one venue/network/account.
    pub async fn list_account_reservations(
        &self,
        account_key: &str,
        now_ms: i64,
    ) -> Result<Vec<AccountReservationRecord>, StoreError> {
        bounded(async {
            let rows: Vec<(String, f64, f64, DateTime<Utc>)> = sqlx::query_as(
                "SELECT reservation_id, notional_usd, margin_usd, expires_at
                 FROM bot.account_reservations WHERE account_key = $1 AND expires_at > $2",
            )
            .bind(account_key)
            .bind(time(now_ms)?)
            .fetch_all(&self.pool)
            .await?;
            Ok(rows
                .into_iter()
                .map(
                    |(id, notional_usd, margin_usd, expires_at)| AccountReservationRecord {
                        id,
                        notional_usd,
                        margin_usd,
                        expires_at_ms: expires_at.timestamp_millis(),
                    },
                )
                .collect())
        })
        .await
    }

    /// Record, once per account and UTC day, the first verified account value
    /// and the venue time it was observed at. All bots on the account share
    /// it across restarts, and later calls return the stored baseline
    /// unchanged. Account transfers must be measured from `as_of_ms` onward:
    /// earlier movements are already part of the baseline.
    pub async fn account_daily_equity(
        &self,
        lock: &AccountRiskLock,
        utc_day: &str,
        equity: f64,
        observed_at_ms: i64,
        now_ms: i64,
    ) -> Result<AccountDailyBaseline, StoreError> {
        let day =
            NaiveDate::from_str(utc_day).map_err(|_| error("invalid account daily equity"))?;
        if !equity.is_finite() || equity <= 0.0 || observed_at_ms < 0 {
            return Err(error("invalid account daily equity"));
        }
        bounded(async {
            let mut tx = self.fenced_account_risk_write(lock, now_ms).await?;
            sqlx::query(
                "INSERT INTO bot.account_risk_daily
                     (account_key, utc_day, starting_equity_usd, observed_at, verified_at)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (account_key, utc_day) DO NOTHING",
            )
            .bind(&lock.account_key)
            .bind(day)
            .bind(equity)
            .bind(time(observed_at_ms)?)
            .bind(time(now_ms)?)
            .execute(&mut *tx)
            .await?;
            let (equity_usd, observed_at): (f64, DateTime<Utc>) = sqlx::query_as(
                "SELECT starting_equity_usd, observed_at FROM bot.account_risk_daily
                 WHERE account_key = $1 AND utc_day = $2",
            )
            .bind(&lock.account_key)
            .bind(day)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(AccountDailyBaseline {
                equity_usd,
                as_of_ms: observed_at.timestamp_millis(),
            })
        })
        .await
    }

    /// Insert an expiring reservation idempotently by reservation id. A retry
    /// with the same values returns `Ok(false)`; conflicting values fail closed.
    #[allow(clippy::too_many_arguments)]
    pub async fn insert_account_reservation(
        &self,
        lock: &AccountRiskLock,
        scope_id: &str,
        reservation_id: &str,
        notional_usd: f64,
        margin_usd: f64,
        expires_at_ms: i64,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if reservation_id.is_empty()
            || !notional_usd.is_finite()
            || !margin_usd.is_finite()
            || notional_usd < 0.0
            || margin_usd < 0.0
            || expires_at_ms <= now_ms
        {
            return Err(error("invalid account reservation"));
        }
        bounded(async {
            let mut tx = self.fenced_account_risk_write(lock, now_ms).await?;
            // Expired rows never count. Clear them here, under the account lock.
            sqlx::query(
                "DELETE FROM bot.account_reservations WHERE account_key = $1 AND expires_at <= $2",
            )
            .bind(&lock.account_key)
            .bind(time(now_ms)?)
            .execute(&mut *tx)
            .await?;
            let existing: Option<(String, f64, f64)> = sqlx::query_as(
                "SELECT scope_id, notional_usd, margin_usd FROM bot.account_reservations
                 WHERE account_key = $1 AND reservation_id = $2",
            )
            .bind(&lock.account_key)
            .bind(reservation_id)
            .fetch_optional(&mut *tx)
            .await?;
            let installed = match existing {
                Some((scope, notional, margin)) => {
                    if scope != scope_id
                        || (notional - notional_usd).abs() > 1e-9
                        || (margin - margin_usd).abs() > 1e-9
                    {
                        return Err(error("conflicting account reservation with the same id"));
                    }
                    false
                }
                None => {
                    sqlx::query(
                        "INSERT INTO bot.account_reservations
                             (account_key, reservation_id, scope_id, notional_usd, margin_usd,
                              created_at, expires_at)
                         VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    )
                    .bind(&lock.account_key)
                    .bind(reservation_id)
                    .bind(scope_id)
                    .bind(notional_usd)
                    .bind(margin_usd)
                    .bind(time(now_ms)?)
                    .bind(time(expires_at_ms)?)
                    .execute(&mut *tx)
                    .await?;
                    true
                }
            };
            tx.commit().await?;
            Ok(installed)
        })
        .await
    }

    /// Release a reservation idempotently (fill, rejection, expiry or retry).
    pub async fn release_account_reservation(
        &self,
        lock: &AccountRiskLock,
        reservation_id: &str,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        bounded(async {
            let mut tx = self.fenced_account_risk_write(lock, now_ms).await?;
            let result = sqlx::query(
                "DELETE FROM bot.account_reservations
                 WHERE account_key = $1 AND reservation_id = $2 AND expires_at > $3",
            )
            .bind(&lock.account_key)
            .bind(reservation_id)
            .bind(time(now_ms)?)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(result.rows_affected() == 1)
        })
        .await
    }

    /// Load a bot record for controller/settings reads.
    pub async fn load_bot_document(&self, bot_name: &str) -> Result<Option<Value>, StoreError> {
        bounded(async {
            sqlx::query("SELECT * FROM bot.bots WHERE bot_id = $1")
                .bind(bot_name)
                .fetch_optional(&self.pool)
                .await?
                .as_ref()
                .map(bot_document)
                .transpose()
        })
        .await
    }

    /// Register a bot's initial editable settings. Existing settings are
    /// never overwritten by startup registration.
    pub async fn register_bot_settings(
        &self,
        bot_name: &str,
        settings: &Value,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if bot_name.is_empty() {
            return Err(error("bot name is required"));
        }
        bounded(async {
            let result = sqlx::query(
                "INSERT INTO bot.bots AS bot (bot_id, settings, started_at, last_seen_at)
                 VALUES ($1, $2::text::json, $3, $3)
                 ON CONFLICT (bot_id) DO UPDATE
                 SET settings = EXCLUDED.settings, started_at = EXCLUDED.started_at,
                     last_seen_at = EXCLUDED.last_seen_at
                 WHERE bot.settings IS NULL",
            )
            .bind(bot_name)
            .bind(encode_object(settings, "bot settings")?.0.to_string())
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(result.rows_affected() == 1)
        })
        .await
    }

    /// Whole-settings compare-and-swap guard against the settings the caller
    /// read. Key order and number formatting do not cause a false conflict.
    pub async fn update_bot_settings_guarded(
        &self,
        bot_name: &str,
        original_settings: &Value,
        new_settings: &Value,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if bot_name.is_empty() {
            return Err(error("bot name is required"));
        }
        bounded(async {
            let result = sqlx::query(
                "UPDATE bot.bots SET settings = $3::text::json, updated_at = $4
                 WHERE bot_id = $1 AND settings::jsonb = $2",
            )
            .bind(bot_name)
            .bind(encode_object(original_settings, "original settings")?)
            .bind(
                encode_object(new_settings, "replacement settings")?
                    .0
                    .to_string(),
            )
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(result.rows_affected() == 1)
        })
        .await
    }

    /// Publish the effective runtime/controller state without overwriting the
    /// operator's editable settings or exchange-provided read-only values.
    pub async fn publish_runtime_state(
        &self,
        bot_name: &str,
        runtime_state: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let mut runtime = encode_object(runtime_state, "runtime state")?;
        // Connection health has its own column. Preserve key order.
        let health = runtime
            .0
            .as_object_mut()
            .and_then(|fields| fields.shift_remove("connectionHealth"));
        bounded(async {
            sqlx::query(
                "UPDATE bot.bots SET runtime = runtime || $2, last_seen_at = $4,
                     connection_health = coalesce($3, connection_health)
                 WHERE bot_id = $1",
            )
            .bind(bot_name)
            .bind(runtime)
            .bind(health.map(Json))
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    /// Publish an independent portfolio decision without replacing heartbeat,
    /// reconciliation, or other runtime fields.
    pub async fn publish_portfolio_state(
        &self,
        bot_name: &str,
        portfolio: &Value,
    ) -> Result<(), StoreError> {
        if bot_name.is_empty() {
            return Err(error("bot name is required"));
        }
        bounded(async {
            sqlx::query(
                "INSERT INTO bot.bots AS bot (bot_id, runtime)
                 VALUES ($1, jsonb_build_object('portfolio', $2))
                 ON CONFLICT (bot_id) DO UPDATE SET runtime = bot.runtime || EXCLUDED.runtime",
            )
            .bind(bot_name)
            .bind(encode_object(portfolio, "portfolio decision")?)
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    /// Update only controller metadata. Registration must never manufacture a
    /// heartbeat, replace a safety snapshot or edit the operator's settings.
    pub async fn publish_bot_description(
        &self,
        bot: &str,
        network: Network,
        mode: ExecutionMode,
        description: &BotDescription,
    ) -> Result<(), StoreError> {
        if bot.is_empty() {
            return Err(error("bot name is required"));
        }
        bounded(async {
            sqlx::query(
                "INSERT INTO bot.bots (bot_id, description, network, execution_mode)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (bot_id) DO UPDATE
                 SET description = EXCLUDED.description, network = EXCLUDED.network,
                     execution_mode = EXCLUDED.execution_mode",
            )
            .bind(bot)
            .bind(encode(description, "description")?)
            .bind(network.as_str())
            .bind(mode_name(mode))
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    /// Publish the computed description and safety readiness on the bot record.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_bot_state(
        &self,
        bot_name: &str,
        network: &str,
        mode: &str,
        market: &str,
        description: &Value,
        safety: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if bot_name.is_empty() || network.is_empty() || mode.is_empty() || market.is_empty() {
            return Err(error("invalid bot publication scope"));
        }
        bounded(async {
            let mut tx = self.pool.begin().await?;
            // The upsert locks the row until the settings below are written.
            let settings: Option<Json<Value>> = sqlx::query_scalar(
                "INSERT INTO bot.bots
                     (bot_id, description, network, execution_mode, safety,
                      started_at, last_seen_at, strategy_enabled, allocation_pending_restart)
                 VALUES ($1, $2, $3, $4, $5, $6, $6, false, false)
                 ON CONFLICT (bot_id) DO UPDATE
                 SET description = EXCLUDED.description, network = EXCLUDED.network,
                     execution_mode = EXCLUDED.execution_mode, safety = EXCLUDED.safety,
                     last_seen_at = EXCLUDED.last_seen_at
                 RETURNING settings",
            )
            .bind(bot_name)
            .bind(encode_object(description, "description")?)
            .bind(network)
            .bind(mode)
            .bind(encode_object(safety, "safety")?)
            .bind(time(now_ms)?)
            .fetch_one(&mut *tx)
            .await?;
            // Merged here because `jsonb` would reorder the keys, and their
            // order feeds the configuration hash.
            let mut settings = settings.map_or_else(|| json!({}), |Json(value)| value);
            let execution = settings
                .as_object_mut()
                .map(|fields| fields.entry("execution").or_insert_with(|| json!({})))
                .and_then(Value::as_object_mut)
                .ok_or_else(|| error("invalid stored execution settings"))?;
            if execution.get("mode").and_then(Value::as_str) != Some(mode) {
                execution.insert("mode".into(), json!(mode));
                sqlx::query("UPDATE bot.bots SET settings = $2::text::json WHERE bot_id = $1")
                    .bind(bot_name)
                    .bind(encode_object(&settings, "bot settings")?.0.to_string())
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    pub async fn append_bot_event(&self, entry: &BotLogEntry) -> Result<(), StoreError> {
        let at = signed(entry.timestamp, "bot event timestamp overflow")?;
        let level = encode(&entry.level, "log level")?;
        let level = level
            .0
            .as_str()
            .ok_or_else(|| error("invalid log level"))?
            .to_string();
        bounded(async {
            insert_bot_event(
                &mut *self.pool.acquire().await?,
                BotEvent {
                    bot: &entry.bot_name,
                    network: entry.network.as_str(),
                    mode: mode_name(entry.mode),
                    at: time(at)?,
                    level: &level,
                    event: &entry.event,
                    payload: encode(&entry.payload, "bot event payload")?,
                },
            )
            .await
        })
        .await
    }

    pub async fn publish_connection_health(
        &self,
        bot_name: &str,
        health: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        bounded(async {
            sqlx::query(
                "INSERT INTO bot.bots (bot_id, connection_health, last_seen_at)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (bot_id) DO UPDATE
                 SET connection_health = EXCLUDED.connection_health,
                     last_seen_at = EXCLUDED.last_seen_at",
            )
            .bind(bot_name)
            .bind(encode_object(health, "connection health")?)
            .bind(time(now_ms)?)
            .execute(&self.pool)
            .await?;
            Ok(())
        })
        .await
    }

    /// Read the records for a daily audit from one read-only snapshot. The
    /// scope prefix matches the bot's risk, safety and lease records.
    pub async fn load_audit_documents(
        &self,
        bot: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<AuditDocuments, StoreError> {
        if bot.is_empty() || from_ms < 0 || to_ms <= from_ms {
            return Err(error("invalid audit document request"));
        }
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        // A whole day of evidence can outlast the limit for bot operations.
        sqlx::query("SET LOCAL statement_timeout = '5min'")
            .execute(&mut *tx)
            .await?;
        let bot_row = sqlx::query("SELECT * FROM bot.bots WHERE bot_id = $1")
            .bind(bot)
            .fetch_optional(&mut *tx)
            .await?;
        let (first, last) = scope_range(bot);
        let risk_states = sqlx::query(
            "SELECT * FROM bot.risk_states
             WHERE scope_id >= $1 AND scope_id < $2 ORDER BY scope_id",
        )
        .bind(&first)
        .bind(&last)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(|row| {
            Ok(object(vec![
                ("_id", text(row, "scope_id")?),
                ("state", field(row, "state")?),
                ("revision", integer(row, "revision")?),
                ("owner", text(row, "owner")?),
                ("fencingEpoch", integer(row, "fencing_epoch")?),
                ("updatedAt", millis(row, "updated_at")?),
            ]))
        })
        .collect::<Result<_, StoreError>>()?;
        let safety_states = sqlx::query(
            "SELECT * FROM bot.safety_states
             WHERE scope_id >= $1 AND scope_id < $2 ORDER BY scope_id",
        )
        .bind(&first)
        .bind(&last)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(|row| {
            Ok(object(vec![
                ("_id", text(row, "scope_id")?),
                ("state", field(row, "state")?),
                ("updatedAt", millis(row, "updated_at")?),
            ]))
        })
        .collect::<Result<_, StoreError>>()?;
        let execution_leases = sqlx::query(
            "SELECT * FROM bot.execution_leases
             WHERE lease_id >= $1 AND lease_id < $2 AND checkpoint IS NOT NULL
             ORDER BY lease_id",
        )
        .bind(&first)
        .bind(&last)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(lease_document)
        .collect::<Result<_, StoreError>>()?;
        let audit_gaps = sqlx::query_scalar(
            "SELECT jsonb_build_object(
                 'scope', jsonb_build_object('network', network, 'mode', mode), 'gap', gap)
             FROM bot.audit_log
             WHERE bot_id = $1 AND gap IS NOT NULL
               AND (gap->>'from_ms')::bigint < $3 AND (gap->>'to_ms')::bigint > $2
             ORDER BY late, recorded_at, record_id",
        )
        .bind(bot)
        .bind(from_ms)
        .bind(to_ms)
        .fetch_all(&mut *tx)
        .await?;
        // Later batches can carry late funding for the requested period.
        let venue_history: Vec<Json<domain::model::VenueHistory>> = sqlx::query_scalar(
            "SELECT history FROM bot.audit_venue_history
             WHERE scope >= $1 AND scope < $2 AND end_at BETWEEN $3 AND $4
             ORDER BY scope, end_at",
        )
        .bind(&first)
        .bind(&last)
        .bind(time(from_ms)?)
        .bind(time(to_ms.saturating_add(86_400_000))?)
        .fetch_all(&mut *tx)
        .await?;
        let audit_log = audit_store::audit_window(&mut tx, bot, from_ms, to_ms, false).await?;
        let audit_late = audit_store::audit_window(&mut tx, bot, from_ms, to_ms, true).await?;
        tx.commit().await?;
        Ok(AuditDocuments {
            venue_history: venue_history.into_iter().map(|row| row.0).collect(),
            audit_log,
            audit_late,
            audit_gaps,
            bot: bot_row.as_ref().map(bot_document).transpose()?,
            risk_states,
            safety_states,
            execution_leases,
            ..AuditDocuments::default()
        })
    }
}

fn mode_name(mode: ExecutionMode) -> &'static str {
    match mode {
        ExecutionMode::Paper => "paper",
        ExecutionMode::Exchange => "exchange",
    }
}

struct BotEvent<'a> {
    bot: &'a str,
    network: &'a str,
    mode: &'a str,
    at: DateTime<Utc>,
    level: &'a str,
    event: &'a str,
    payload: Json<Value>,
}

async fn insert_bot_event(
    connection: &mut PgConnection,
    row: BotEvent<'_>,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO bot.bot_events (bot_id, network, mode, at, level, event, payload)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(row.bot)
    .bind(row.network)
    .bind(row.mode)
    .bind(row.at)
    .bind(row.level)
    .bind(row.event)
    .bind(row.payload)
    .execute(connection)
    .await?;
    Ok(())
}
