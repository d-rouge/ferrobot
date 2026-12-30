//! Immutable audit evidence. The indexed log tail is the durable cursor, so a
//! crash cannot leave a separate counter ahead of (or behind) the last insert.

use audit::{AuditEvent, AuditRecord, AuditScope};
use domain::trace::Mode;
use market_data::dataset::CandleRecord;
use mongodb::bson::{self, doc, Document};
use mongodb::options::{IndexOptions, ReadConcern, WriteConcern};
use mongodb::{ClientSession, IndexModel};

use super::{error, LeaseRecord, MongoStore, StoreError, EXECUTION_LEASES};

pub(super) const LOG: &str = "audit_log";
pub(super) const LATE: &str = "audit_late";
const CANDLES: &str = "audit_candles";

pub struct AuditStore(MongoStore);

#[derive(Debug, PartialEq, Eq)]
pub enum AuditAppend {
    Committed,
    /// Recovered by the current owner from a previous epoch. Does not
    /// consume a sequence in the live log.
    Late,
}

impl MongoStore {
    /// Require the unique indexes before exposing any append operation.
    pub async fn audit_store(&self) -> Result<AuditStore, StoreError> {
        for (name, keys) in [
            (LOG, doc! { "scope": 1, "seq": 1 }),
            (CANDLES, doc! { "stream": 1, "open_time": 1 }),
        ] {
            self.majority_collection::<Document>(name)
                .create_index(
                    IndexModel::builder()
                        .keys(keys)
                        .options(IndexOptions::builder().unique(true).build())
                        .build(),
                )
                .await?;
        }
        Ok(AuditStore(self.clone()))
    }
}

fn scope_key(scope: &AuditScope) -> Result<Document, StoreError> {
    scope.validate().map_err(|e| StoreError(e.0))?;
    bson::to_document(scope).map_err(|_| error("invalid audit scope"))
}

fn sequence(tail: Option<Document>) -> Result<u64, StoreError> {
    match tail {
        None => Ok(0),
        Some(row) => row
            .get_i64("seq")
            .ok()
            .and_then(|n| u64::try_from(n).ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| error("invalid audit cursor")),
    }
}

impl AuditStore {
    /// Zero means an empty scope. Append rechecks this value under the lease.
    pub async fn cursor(&self, scope: &AuditScope) -> Result<u64, StoreError> {
        sequence(
            self.0
                .database
                .collection::<Document>(LOG)
                .find_one(doc! {"scope": scope_key(scope)?})
                .read_concern(ReadConcern::majority())
                .sort(doc! {"seq": -1})
                .projection(doc! {"seq": 1})
                .await?,
        )
    }

    /// Key for MongoStore::acquire_lease. Only use the opaque account reference.
    pub fn lease_id(scope: &AuditScope) -> Result<String, StoreError> {
        scope.validate().map_err(|e| StoreError(e.0))?;
        let mode = match scope.mode {
            Mode::Paper => "paper",
            Mode::Exchange => "exchange",
        };
        Ok(format!(
            "{}:{}:{}:{mode}:{}",
            scope.bot, scope.network, scope.market, scope.account_ref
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
        let mut session = self.fence(scope, lease).await?;
        let prior = self
            .0
            .database
            .collection::<Document>(EXECUTION_LEASES)
            .find_one_and_update(
                doc! {"_id": &lease.lease_id},
                doc! {"$min":{"auditOpenSince":now}},
            )
            .session(&mut session)
            .await?
            .ok_or_else(|| error("missing audit lease"))?;
        let tail = self
            .0
            .database
            .collection::<Document>(LOG)
            .find_one(doc! {"scope":scope_key(scope)?})
            .sort(doc! {"seq":-1})
            .projection(doc! {"seq":1,"recordedAt":1})
            .session(&mut session)
            .await?;
        let confirmed = tail.as_ref().and_then(|row| row.get_i64("recordedAt").ok());
        let unfinished = if prior.contains_key("auditOpenSince") {
            let since = prior
                .get_i64("auditOpenSince")
                .map_err(|_| error("invalid audit session"))?;
            Some(confirmed.unwrap_or(since).max(since))
        } else {
            None
        };
        let cursor = sequence(tail)?;
        session.commit_transaction().await?;
        Ok((cursor, unfinished))
    }

    /// Called only after every queued record and any recovery gap are durable.
    pub async fn finish_session(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
    ) -> Result<(), StoreError> {
        let mut session = self.fence(scope, lease).await?;
        self.0
            .database
            .collection::<Document>(EXECUTION_LEASES)
            .update_one(
                doc! {"_id":&lease.lease_id},
                doc! {"$unset":{"auditOpenSince":""}},
            )
            .session(&mut session)
            .await?;
        session.commit_transaction().await?;
        Ok(())
    }

    async fn fence(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
    ) -> Result<ClientSession, StoreError> {
        let id = Self::lease_id(scope)?;
        if lease.lease_id != id || lease.owner.is_empty() {
            return Err(error("audit lease scope mismatch"));
        }
        let epoch = i64::try_from(lease.epoch).map_err(|_| error("lease epoch overflow"))?;
        let mut session = self.0._client.start_session().await?;
        session
            .start_transaction()
            .write_concern(WriteConcern::majority())
            .await?;
        // A read alone would allow a concurrent takeover under snapshot
        // isolation. Write the same lease document and use the server clock.
        let result = self
            .0
            .database
            .collection::<Document>(EXECUTION_LEASES)
            .update_one(
                doc! {
                    "_id": id, "owner": &lease.owner, "epoch": epoch,
                    "$expr": {"$gt": ["$expiresAt", "$$NOW"]},
                },
                doc! {"$inc": {"auditRevision": 1_i64}},
            )
            .session(&mut session)
            .await?;
        if result.matched_count != 1 {
            session.abort_transaction().await?;
            return Err(error("audit requires active lease"));
        }
        Ok(session)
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
        let scope = scope_key(&env.scope)?;
        let seq = i64::try_from(env.seq).map_err(|_| error("audit sequence overflow"))?;
        if env.fencing_epoch > lease.epoch {
            return Err(error("audit epoch ahead of lease"));
        }
        let mut session = self.fence(&env.scope, lease).await?;
        let log = self.0.database.collection::<Document>(LOG);
        let late = self.0.database.collection::<Document>(LATE);
        let key = doc! {"_id": &env.record_id};
        // Check the live log first even after takeover: an acknowledgement
        // may have been lost before the previous owner stopped.
        for (collection, outcome) in [(&log, AuditAppend::Committed), (&late, AuditAppend::Late)] {
            if let Some(existing) = collection
                .find_one(key.clone())
                .session(&mut session)
                .await?
            {
                // Dropping a session aborts asynchronously. Release the
                // lease write before the caller can submit another record.
                if existing.get_str("record").ok() != Some(line.as_str()) {
                    session.abort_transaction().await?;
                    return Err(error("conflicting audit record_id"));
                }
                session.commit_transaction().await?;
                return Ok(outcome);
            }
        }
        let (target, outcome) = if env.fencing_epoch < lease.epoch {
            (late, AuditAppend::Late)
        } else {
            let tail = log
                .find_one(doc! {"scope": &scope})
                .sort(doc! {"seq": -1})
                .projection(doc! {"seq": 1})
                .session(&mut session)
                .await?;
            if sequence(tail)?.checked_add(1) != Some(env.seq) {
                session.abort_transaction().await?;
                return Err(error("duplicate or non-contiguous audit sequence"));
            }
            (log, AuditAppend::Committed)
        };
        // Preserve the validated D2 wire representation, including unsigned
        // payload values outside BSON's signed integer range.
        let mut row = doc! {"_id": &env.record_id, "scope": scope, "seq": seq, "record": line, "recordedAt":env.recorded_at_ms};
        if let AuditEvent::AuditGap(gap) = &record.event {
            row.insert(
                "gap",
                bson::to_document(gap).map_err(|_| error("invalid audit gap"))?,
            );
        }
        // A crash cannot acknowledge the observation without archiving
        // the corresponding candle, including during old-epoch recovery.
        if let AuditEvent::CandleObserved(c) = &record.event {
            let candle = CandleRecord::from_perp_snapshot(&env.scope.network, c);
            self.insert_candle(&env.scope, &candle, &mut session, true)
                .await?;
        }
        if let Some(event) = operational_log(record)? {
            self.0
                .database
                .collection::<Document>(super::BOT_EVENTS)
                .insert_one(event)
                .session(&mut session)
                .await?;
        }
        target.insert_one(row).session(&mut session).await?;
        session.commit_transaction().await?;
        Ok(outcome)
    }

    pub async fn append_candle(
        &self,
        scope: &AuditScope,
        lease: &LeaseRecord,
        candle: &CandleRecord,
    ) -> Result<(), StoreError> {
        let mut session = self.fence(scope, lease).await?;
        self.insert_candle(scope, candle, &mut session, false)
            .await?;
        session.commit_transaction().await?;
        Ok(())
    }

    async fn insert_candle(
        &self,
        scope: &AuditScope,
        candle: &CandleRecord,
        session: &mut ClientSession,
        observation: bool,
    ) -> Result<(), StoreError> {
        candle
            .validate()
            .map_err(|_| error("invalid audit candle"))?;
        if candle.stream.network != scope.network || candle.stream.market != scope.market {
            return Err(error("audit candle scope mismatch"));
        }
        let row = bson::to_document(candle).map_err(|_| error("cannot encode audit candle"))?;
        let key = doc! {
            "stream": row.get_document("stream").map_err(|_| error("invalid candle stream"))?,
            "open_time": row.get_i64("open_time").map_err(|_| error("invalid candle time"))?,
        };

        let candles = self.0.database.collection::<Document>(CANDLES);
        if let Some(mut existing) = candles
            .find_one(key)
            .projection(doc! {"_id": 0})
            .session(&mut *session)
            .await?
        {
            // The archive keeps the first observation. Subsequent observations
            // have their own immutable timestamp in the log.
            if observation {
                existing.insert(
                    "observed_at",
                    row.get_i64("observed_at")
                        .map_err(|_| error("invalid candle observation"))?,
                );
            }
            if existing != row {
                session.abort_transaction().await?;
                return Err(error("conflicting audit candle"));
            }
        } else {
            candles.insert_one(row).session(&mut *session).await?;
        }

        Ok(())
    }
}

// Project only operational events. The log insert and its projection share
// the fence, transaction and retry check, including old-epoch recovery.
fn operational_log(record: &AuditRecord) -> Result<Option<Document>, StoreError> {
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
        _ => return Ok(None),
    };
    let env = &record.envelope;
    let mut payload =
        serde_json::to_value(&record.event).map_err(|_| error("invalid operational event"))?;
    // BSON integers are signed. Venue identifiers must round-trip losslessly.
    if let Some(id) = payload.get_mut("exchange_order_id") {
        if let Some(value) = id.as_u64() {
            *id = serde_json::Value::String(value.to_string());
        }
    }
    let mut payload =
        bson::to_document(&payload).map_err(|_| error("invalid operational payload"))?;
    payload.insert("record_id", &env.record_id);
    payload.insert("market", &env.scope.market);
    for (field, id) in [
        ("signal_id", &env.signal_id),
        ("intent_id", &env.intent_id),
        ("trade_id", &env.trade_id),
        ("client_order_id", &env.client_order_id),
    ] {
        if let Some(id) = id {
            payload.insert(field, id);
        }
    }
    Ok(Some(doc! {
        "botName": &env.scope.bot,
        "network": &env.scope.network,
        "mode": match env.scope.mode {Mode::Paper=>"paper",Mode::Exchange=>"exchange"},
        "timestamp": bson::DateTime::from_millis(env.observed_at_ms),
        "level":level, "event":record.event.kind(), "payload":payload,
    }))
}

fn validated_record(row: Document) -> Result<AuditRecord, StoreError> {
    let bad = || error("invalid or inconsistent audit log row");
    let r = AuditRecord::from_json_line(row.get_str("record").map_err(|_| bad())?)
        .map_err(|_| bad())?;
    let env = &r.envelope;
    if row.get_str("_id").ok() != Some(env.record_id.as_str())
        || row.get_i64("recordedAt").ok() != Some(env.recorded_at_ms)
        || row.get_i64("seq").ok() != i64::try_from(env.seq).ok()
        || row.get_document("scope").ok() != Some(&scope_key(&env.scope)?)
    {
        return Err(bad());
    }
    Ok(r)
}

impl MongoStore {
    /// Read via majority cursors only. Do not initialize indexes or acquire a
    /// recorder lease in the reporting process. Boundary rows are witnesses,
    /// not activity in the requested window.
    pub(super) async fn audit_window(
        &self,
        bot: &str,
        from: i64,
        to: i64,
        late: bool,
    ) -> Result<Vec<AuditRecord>, StoreError> {
        use futures::TryStreamExt;
        let collection = self.majority_collection::<Document>(if late { LATE } else { LOG });
        let mut result = Vec::new();
        let scopes = collection
            .distinct("scope", doc! {"scope.bot":bot,"recordedAt":{"$lt":to}})
            .await?;
        for scope in scopes {
            if !late {
                let prior = collection
                    .find_one(doc! {"scope":&scope,"recordedAt":{"$lt":from}})
                    .sort(doc! {"seq":-1})
                    .await?;
                if let Some(row) = prior {
                    let previous = validated_record(row)?;
                    // Keep operational state across midnight without loading old book reviews.
                    let mut history=collection.find(doc!{"scope":&scope,"seq":{"$lt":i64::try_from(previous.envelope.seq).map_err(|_|error("invalid audit sequence"))?},
                        "record":{"$regex":r#""event":\{"kind":"(startup|config_changed|operator_command|readiness_changed|intent_transition|order_submitted|order_outcome|protection_changed|audit_gap)""#}
                    }).sort(doc!{"seq":1}).await?;
                    while let Some(row) = history.try_next().await? {
                        result.push(validated_record(row)?);
                    }
                    // A sub-day report can start between two archived states.
                    // Read back to the most recent independent strategy anchor.
                    if !matches!(&previous.event,AuditEvent::StrategyEvaluated(r) if r.canonical_state_before.is_some())
                    {
                        let mut steps = collection.find(doc!{"scope":&scope,"seq":{"$lt":i64::try_from(previous.envelope.seq).map_err(|_|error("invalid audit sequence"))?},
                            "record":{"$regex":r#""event":\{"kind":"strategy_evaluated""#}
                        }).sort(doc!{"seq":-1}).await?;
                        while let Some(row) = steps.try_next().await? {
                            let step = validated_record(row)?;
                            let anchor = matches!(&step.event,AuditEvent::StrategyEvaluated(r) if r.canonical_state_before.is_some());
                            result.push(step);
                            if anchor {
                                break;
                            }
                        }
                        result.sort_by_key(|r| r.envelope.seq);
                    }
                    result.push(previous);
                }
            }
            let mut rows = collection
                .find(doc! {"scope":&scope,"recordedAt":{"$gte":from,"$lt":to}})
                .sort(doc! {"seq":1})
                .await?;
            while let Some(row) = rows.try_next().await? {
                result.push(validated_record(row)?);
            }
            if !late {
                if let Some(row) = collection
                    .find_one(doc! {"scope":&scope,"recordedAt":{"$gte":to}})
                    .sort(doc! {"seq":1})
                    .await?
                {
                    result.push(validated_record(row)?);
                }
            }
        }
        Ok(result)
    }
}
