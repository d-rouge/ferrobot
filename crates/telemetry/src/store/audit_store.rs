//! Immutable audit evidence. The indexed log tail is the durable cursor, so a
//! crash cannot leave a separate counter ahead of (or behind) the last insert.

use audit::{AuditEvent, AuditRecord, AuditScope};
use chrono::{DateTime, Utc};
use domain::trace::Mode;
use domain::{Decimal, Timestamp};
use futures::TryStreamExt;
use market_data::dataset::CandleRecord;
use sqlx::postgres::PgRow;
use sqlx::{FromRow, PgConnection, Postgres, Transaction};

use super::{
    bounded, decode, encode, epoch, error, insert_bot_event, signed, time, BotEvent, LeaseRecord,
    PgStore, StoreError,
};

pub struct AuditStore(PgStore);

#[derive(Debug, PartialEq, Eq)]
pub enum AuditAppend {
    Committed,
    /// Recovered by the current owner from a previous epoch. Does not
    /// consume a sequence in the live log.
    Late,
}

impl PgStore {
    /// Require the unique constraints before exposing any append operation.
    pub async fn audit_store(&self) -> Result<AuditStore, StoreError> {
        self.verify_schema().await?;
        Ok(AuditStore(self.clone()))
    }
}

fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Paper => "paper",
        Mode::Exchange => "exchange",
    }
}

fn valid(scope: &AuditScope) -> Result<(), StoreError> {
    scope.validate().map_err(|e| StoreError(e.0))
}

/// Last live sequence of a scope and when it was recorded.
async fn tail(
    connection: &mut PgConnection,
    scope: &AuditScope,
) -> Result<(u64, Option<i64>), StoreError> {
    let row: Option<(i64, DateTime<Utc>)> = sqlx::query_as(
        "SELECT seq, recorded_at FROM bot.audit_log
         WHERE bot_id = $1 AND account_ref = $2 AND network = $3 AND mode = $4 AND market = $5
           AND NOT late
         ORDER BY seq DESC LIMIT 1",
    )
    .bind(&scope.bot)
    .bind(&scope.account_ref)
    .bind(&scope.network)
    .bind(mode_name(scope.mode))
    .bind(&scope.market)
    .fetch_optional(connection)
    .await?;
    let Some((seq, recorded_at)) = row else {
        return Ok((0, None));
    };
    Ok((
        u64::try_from(seq).map_err(|_| error("invalid audit cursor"))?,
        Some(recorded_at.timestamp_millis()),
    ))
}

impl AuditStore {
    /// Zero means an empty scope. Append rechecks this value under the lease.
    pub async fn cursor(&self, scope: &AuditScope) -> Result<u64, StoreError> {
        valid(scope)?;
        bounded(async { Ok(tail(&mut *self.0.pool.acquire().await?, scope).await?.0) }).await
    }

    /// Key for PgStore::acquire_lease. Only use the opaque account reference.
    pub fn lease_id(scope: &AuditScope) -> Result<String, StoreError> {
        valid(scope)?;
        Ok(format!(
            "{}:{}:{}:{}:{}",
            scope.bot,
            scope.network,
            scope.market,
            mode_name(scope.mode),
            scope.account_ref
        ))
    }

    /// Persist the open session on the lease, independently of local disk.
    /// Keep the previous marker through failed starts and lost acknowledgments.
    pub async fn begin_session(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
        now: i64,
    ) -> Result<(u64, Option<i64>), StoreError> {
        bounded(async {
            let mut tx = self.fence(scope, lease).await?;
            let prior: Option<DateTime<Utc>> = sqlx::query_scalar(
                "SELECT audit_open_since FROM bot.execution_leases WHERE lease_id = $1",
            )
            .bind(&lease.lease_id)
            .fetch_one(&mut *tx)
            .await?;
            // LEAST ignores a missing marker.
            sqlx::query(
                "UPDATE bot.execution_leases SET audit_open_since = least(audit_open_since, $2)
                 WHERE lease_id = $1",
            )
            .bind(&lease.lease_id)
            .bind(time(now)?)
            .execute(&mut *tx)
            .await?;
            let (cursor, confirmed) = tail(&mut tx, scope).await?;
            let unfinished = prior.map(|since| {
                let since = since.timestamp_millis();
                confirmed.unwrap_or(since).max(since)
            });
            tx.commit().await?;
            Ok((cursor, unfinished))
        })
        .await
    }

    /// Called only after every queued record and any recovery gap are durable.
    pub async fn finish_session(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
    ) -> Result<(), StoreError> {
        bounded(async {
            let mut tx = self.fence(scope, lease).await?;
            sqlx::query(
                "UPDATE bot.execution_leases SET audit_open_since = NULL WHERE lease_id = $1",
            )
            .bind(&lease.lease_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    /// Lock the lease row until the caller commits, so no takeover can happen
    /// in between. Expiry uses the server clock, read after any lock wait.
    async fn fence(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let id = Self::lease_id(scope)?;
        if lease.lease_id != id || lease.owner.is_empty() {
            return Err(error("audit lease scope mismatch"));
        }
        let mut tx = self.0.pool.begin().await?;
        let owned = sqlx::query(
            "SELECT 1 FROM bot.execution_leases
             WHERE lease_id = $1 AND owner = $2 AND epoch = $3 AND expires_at > clock_timestamp()
             FOR UPDATE",
        )
        .bind(id)
        .bind(&lease.owner)
        .bind(epoch(lease.epoch)?)
        .fetch_optional(&mut *tx)
        .await?;
        if owned.is_none() {
            tx.rollback().await?;
            return Err(error("audit requires active lease"));
        }
        Ok(tx)
    }

    /// Record IDs must be unique across accounts and epochs, including
    /// recovered spool entries. Use AuditRecord::with_record_id when a
    /// sequence might be reused by a different account or after takeover.
    pub async fn append(
        &self,
        lease: &LeaseRecord,
        record: &AuditRecord,
    ) -> Result<AuditAppend, StoreError> {
        let line = record.to_json_line().map_err(|e| StoreError(e.0))?;
        let env = &record.envelope;
        let seq = signed(env.seq, "audit sequence overflow")?;
        if env.fencing_epoch > lease.epoch {
            return Err(error("audit epoch ahead of lease"));
        }
        bounded(async {
            let mut tx = self.fence(&env.scope, lease).await?;
            // Release the lease row before the caller can submit another
            // record: dropping a transaction rolls back asynchronously.
            match self.append_locked(&mut tx, lease, record, seq, line).await {
                Ok(outcome) => {
                    tx.commit().await?;
                    Ok(outcome)
                }
                Err(error) => {
                    let _ = tx.rollback().await;
                    Err(error)
                }
            }
        })
        .await
    }

    async fn append_locked(
        &self,
        tx: &mut PgConnection,
        lease: &LeaseRecord,
        record: &AuditRecord,
        seq: i64,
        line: String,
    ) -> Result<AuditAppend, StoreError> {
        let env = &record.envelope;
        // An acknowledgement may have been lost before the previous owner
        // stopped, so look for the record even after a takeover.
        let existing: Option<(bool, String)> =
            sqlx::query_as("SELECT late, record FROM bot.audit_log WHERE record_id = $1")
                .bind(&env.record_id)
                .fetch_optional(&mut *tx)
                .await?;
        if let Some((late, stored)) = existing {
            if stored != line {
                return Err(error("conflicting audit record_id"));
            }
            return Ok(if late {
                AuditAppend::Late
            } else {
                AuditAppend::Committed
            });
        }
        let late = env.fencing_epoch < lease.epoch;
        if !late && tail(tx, &env.scope).await?.0.checked_add(1) != Some(env.seq) {
            return Err(error("duplicate or non-contiguous audit sequence"));
        }
        // A crash cannot acknowledge the observation without archiving
        // the corresponding candle, including during old-epoch recovery.
        if let AuditEvent::CandleObserved(c) = &record.event {
            let candle = CandleRecord::from_perp_snapshot(&env.scope.network, c);
            insert_candle(tx, &env.scope, &candle, true).await?;
        }
        insert_operational_log(tx, record).await?;
        let gap = match &record.event {
            AuditEvent::AuditGap(gap) => Some(encode(gap, "audit gap")?),
            _ => None,
        };
        sqlx::query(
            "INSERT INTO bot.audit_log
                 (record_id, late, bot_id, account_ref, network, mode, market, seq, kind,
                  recorded_at, gap, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind(&env.record_id)
        .bind(late)
        .bind(&env.scope.bot)
        .bind(&env.scope.account_ref)
        .bind(&env.scope.network)
        .bind(mode_name(env.scope.mode))
        .bind(&env.scope.market)
        .bind(seq)
        .bind(record.event.kind())
        .bind(time(env.recorded_at_ms)?)
        .bind(gap)
        .bind(line)
        .execute(tx)
        .await?;
        Ok(if late {
            AuditAppend::Late
        } else {
            AuditAppend::Committed
        })
    }

    pub async fn append_candle(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
        candle: &CandleRecord,
    ) -> Result<(), StoreError> {
        bounded(async {
            let mut tx = self.fence(scope, lease).await?;
            if let Err(error) = insert_candle(&mut tx, scope, candle, false).await {
                let _ = tx.rollback().await;
                return Err(error);
            }
            tx.commit().await?;
            Ok(())
        })
        .await
    }
}

#[derive(FromRow)]
struct StoredCandle {
    close_time: DateTime<Utc>,
    observed_at: DateTime<Utc>,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: Decimal,
}

fn candle_time(at: Timestamp) -> Result<DateTime<Utc>, StoreError> {
    time(signed(at.0, "invalid candle time")?)
}

async fn insert_candle(
    tx: &mut PgConnection,
    scope: &AuditScope,
    candle: &CandleRecord,
    observation: bool,
) -> Result<(), StoreError> {
    candle
        .validate()
        .map_err(|_| error("invalid audit candle"))?;
    let stream = &candle.stream;
    if stream.network != scope.network || stream.market != scope.market {
        return Err(error("audit candle scope mismatch"));
    }
    let close_time = candle_time(candle.close_time)?;
    let observed_at = candle_time(candle.observed_at)?;
    // Bots on the same market share the archive. The conflict clause waits
    // for a concurrent insert, then the stored row decides.
    let inserted = sqlx::query(
        "INSERT INTO bot.audit_candles
             (network, product, market, source, timeframe, open_time,
              close_time, observed_at, open, high, low, close, volume)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
         ON CONFLICT DO NOTHING",
    )
    .bind(&stream.network)
    .bind(&stream.product)
    .bind(&stream.market)
    .bind(&stream.source)
    .bind(&stream.timeframe)
    .bind(candle_time(candle.open_time)?)
    .bind(close_time)
    .bind(observed_at)
    .bind(candle.open)
    .bind(candle.high)
    .bind(candle.low)
    .bind(candle.close)
    .bind(candle.volume)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if inserted == 1 {
        return Ok(());
    }
    let stored: StoredCandle = sqlx::query_as(
        "SELECT close_time, observed_at, open, high, low, close, volume FROM bot.audit_candles
         WHERE network = $1 AND product = $2 AND market = $3 AND source = $4
           AND timeframe = $5 AND open_time = $6",
    )
    .bind(&stream.network)
    .bind(&stream.product)
    .bind(&stream.market)
    .bind(&stream.source)
    .bind(&stream.timeframe)
    .bind(candle_time(candle.open_time)?)
    .fetch_one(tx)
    .await?;
    // The archive keeps the first observation. Subsequent observations
    // have their own immutable timestamp in the log.
    let same = stored.close_time == close_time
        && (observation || stored.observed_at == observed_at)
        && stored.open == candle.open
        && stored.high == candle.high
        && stored.low == candle.low
        && stored.close == candle.close
        && stored.volume == candle.volume;
    if !same {
        return Err(error("conflicting audit candle"));
    }
    Ok(())
}

// Project only operational events. The log insert and its projection share
// the fence, transaction and retry check, including old-epoch recovery.
async fn insert_operational_log(
    tx: &mut PgConnection,
    record: &AuditRecord,
) -> Result<(), StoreError> {
    let level = match &record.event {
        AuditEvent::ErrorClassified(_) => "error",
        AuditEvent::OrderOutcome(outcome) if outcome.error_class.is_some() => "warn",
        AuditEvent::ReadinessChanged(state) if !state.ready => "warn",
        AuditEvent::ProtectionChanged(state) if !state.venue_verified => "warn",
        AuditEvent::ConnectionObserved {
            snapshot: Some(s), ..
        } if !s.connected || s.last_error.is_some() => "warn",
        AuditEvent::ConnectionObserved { .. }
        | AuditEvent::OrderSubmitted(_)
        | AuditEvent::OrderOutcome(_)
        | AuditEvent::ProtectionChanged(_)
        | AuditEvent::IntentTransition(_)
        | AuditEvent::ReconStateChanged(_)
        | AuditEvent::ReadinessChanged(_) => "info",
        _ => return Ok(()),
    };
    let env = &record.envelope;
    let mut payload =
        serde_json::to_value(&record.event).map_err(|_| error("invalid operational event"))?;
    // Venue identifiers can exceed the integers a JSON reader keeps exactly.
    if let Some(id) = payload.get_mut("exchange_order_id") {
        if let Some(value) = id.as_u64() {
            *id = serde_json::Value::String(value.to_string());
        }
    }
    let fields = payload
        .as_object_mut()
        .ok_or_else(|| error("invalid operational payload"))?;
    fields.insert("record_id".into(), env.record_id.as_str().into());
    fields.insert("market".into(), env.scope.market.as_str().into());
    for (field, id) in [
        ("signal_id", &env.signal_id),
        ("intent_id", &env.intent_id),
        ("trade_id", &env.trade_id),
        ("client_order_id", &env.client_order_id),
    ] {
        if let Some(id) = id {
            fields.insert(field.into(), id.as_str().into());
        }
    }
    insert_bot_event(
        tx,
        BotEvent {
            bot: &env.scope.bot,
            network: &env.scope.network,
            mode: mode_name(env.scope.mode),
            at: time(env.observed_at_ms)?,
            level,
            event: record.event.kind(),
            payload: encode(&payload, "operational payload")?,
        },
    )
    .await
}

#[derive(FromRow)]
struct LogRow {
    record_id: String,
    seq: i64,
    recorded_at: DateTime<Utc>,
    record: String,
}

fn validated_record(row: &PgRow, scope: &AuditScope) -> Result<AuditRecord, StoreError> {
    let bad = || error("invalid or inconsistent audit log row");
    let row = LogRow::from_row(row)?;
    let record = AuditRecord::from_json_line(&row.record).map_err(|_| bad())?;
    let env = &record.envelope;
    if row.record_id != env.record_id
        || row.recorded_at.timestamp_millis() != env.recorded_at_ms
        || u64::try_from(row.seq).ok() != Some(env.seq)
        || &env.scope != scope
    {
        return Err(bad());
    }
    Ok(record)
}

/// Rows of one scope. The caller appends its own condition from `$7` on.
macro_rules! scope_rows {
    ($condition:literal) => {
        concat!(
            "SELECT record_id, seq, recorded_at, record FROM bot.audit_log
             WHERE bot_id = $1 AND account_ref = $2 AND network = $3 AND mode = $4
               AND market = $5 AND late = $6 AND ",
            $condition
        )
    };
}

/// Read rows in the caller's read-only transaction. The reporting process
/// never acquires a recorder lease. Boundary rows are witnesses, not activity
/// in the requested window.
pub(super) async fn audit_window(
    connection: &mut PgConnection,
    bot: &str,
    from: i64,
    to: i64,
    late: bool,
) -> Result<Vec<AuditRecord>, StoreError> {
    let (from, to) = (time(from)?, time(to)?);
    let scopes: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT DISTINCT account_ref, network, mode, market FROM bot.audit_log
         WHERE bot_id = $1 AND late = $2 AND recorded_at < $3
         ORDER BY account_ref, network, mode, market",
    )
    .bind(bot)
    .bind(late)
    .bind(to)
    .fetch_all(&mut *connection)
    .await?;
    let mut result = Vec::new();
    for (account_ref, network, mode, market) in scopes {
        let scope = AuditScope {
            bot: bot.to_string(),
            account_ref,
            network,
            mode: decode(mode.into(), "audit mode")?,
            market,
        };
        let rows = |sql: &'static str| {
            sqlx::query(sql)
                .bind(&scope.bot)
                .bind(&scope.account_ref)
                .bind(&scope.network)
                .bind(mode_name(scope.mode))
                .bind(&scope.market)
                .bind(late)
        };
        if !late {
            let prior = rows(scope_rows!("recorded_at < $7 ORDER BY seq DESC LIMIT 1"))
                .bind(from)
                .fetch_optional(&mut *connection)
                .await?;
            if let Some(row) = prior {
                let previous = validated_record(&row, &scope)?;
                let before = signed(previous.envelope.seq, "invalid audit sequence")?;
                // Keep operational state across midnight without loading old book reviews.
                let history = rows(scope_rows!(
                    "seq < $7 AND kind IN ('startup', 'config_changed', 'operator_command',
                         'readiness_changed', 'intent_transition', 'order_submitted',
                         'order_outcome', 'protection_changed', 'audit_gap')
                     ORDER BY seq"
                ))
                .bind(before)
                .fetch_all(&mut *connection)
                .await?;
                let mut earlier = Vec::new();
                for row in &history {
                    earlier.push(validated_record(row, &scope)?);
                }
                // A sub-day report can start between two archived states.
                // Read back to the most recent independent strategy anchor.
                if !is_anchor(&previous) {
                    let mut steps = rows(scope_rows!(
                        "seq < $7 AND kind = 'strategy_evaluated' ORDER BY seq DESC"
                    ))
                    .bind(before)
                    .fetch(&mut *connection);
                    while let Some(row) = steps.try_next().await? {
                        let step = validated_record(&row, &scope)?;
                        let anchor = is_anchor(&step);
                        earlier.push(step);
                        if anchor {
                            break;
                        }
                    }
                }
                earlier.sort_by_key(|record| record.envelope.seq);
                result.append(&mut earlier);
                result.push(previous);
            }
        }
        let window = rows(scope_rows!(
            "recorded_at >= $7 AND recorded_at < $8 ORDER BY seq, record_id"
        ))
        .bind(from)
        .bind(to)
        .fetch_all(&mut *connection)
        .await?;
        for row in &window {
            result.push(validated_record(row, &scope)?);
        }
        if !late {
            let next = rows(scope_rows!("recorded_at >= $7 ORDER BY seq LIMIT 1"))
                .bind(to)
                .fetch_optional(&mut *connection)
                .await?;
            if let Some(row) = next {
                result.push(validated_record(&row, &scope)?);
            }
        }
    }
    Ok(result)
}

fn is_anchor(record: &AuditRecord) -> bool {
    matches!(&record.event, AuditEvent::StrategyEvaluated(step) if step.canonical_state_before.is_some())
}
