//! MongoDB adapter for durable risk state, leases, safety publication and
//! operational events. The deterministic contracts live in the crate root;
//! this module is the storage edge.

use core::fmt;
use std::time::Duration;

use mongodb::bson::{doc, oid::ObjectId, Bson, DateTime, Document};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{
    CollectionOptions, FindOneAndUpdateOptions, IndexOptions, ReturnDocument, WriteConcern,
};
use mongodb::{Client, ClientSession, IndexModel};

use crate::{BotDescription, BotLogEntry, ExecutionMode, Network};

mod audit_store;
pub use audit_store::{AuditAppend, AuditStore};
mod strategy_checkpoints;

const RISK_STATES: &str = "risk_states";
const SAFETY_STATES: &str = "safety_states";
const BOTS: &str = "bots";
const BOT_EVENTS: &str = "bot_events";
const EXECUTION_LEASES: &str = "execution_leases";
const BOT_EXECUTION_SCOPES: &str = "bot_execution_scopes";
const ACCOUNT_RESERVATIONS: &str = "account_reservations";
const ACCOUNT_RISK_MUTEX: &str = "account_risk_mutex";
const ACCOUNT_RISK_DAILY: &str = "account_risk_daily";
const EXECUTION_EVENTS: &str = "execution_events";
const EXECUTION_INTENTS: &str = "execution_intents";
const CAPITAL_ALLOCATIONS: &str = "capital_allocations";
const MARKET_CANDLES: &str = "market_candles";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StoreError {}

impl From<mongodb::error::Error> for StoreError {
    fn from(value: mongodb::error::Error) -> Self {
        Self(format!("mongodb: {value}"))
    }
}

fn error(message: &str) -> StoreError {
    StoreError(message.to_string())
}

fn duplicate_key(error: &mongodb::error::Error) -> bool {
    match error.kind.as_ref() {
        ErrorKind::Write(WriteFailure::WriteError(error)) => error.code == 11000,
        ErrorKind::Command(error) => error.code == 11000,
        _ => false,
    }
}

fn owned_lease_filter(
    scope_id: &str,
    owner: &str,
    epoch: u64,
    now_ms: i64,
) -> Result<Document, StoreError> {
    if scope_id.is_empty() || owner.is_empty() || now_ms < 0 {
        return Err(error("invalid checkpoint scope or timestamp"));
    }
    Ok(doc! {
        "_id": scope_id,
        "owner": owner,
        "epoch": i64::try_from(epoch).map_err(|_| error("lease epoch overflow"))?,
        "expiresAt": { "$gt": DateTime::from_millis(now_ms) },
    })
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
    token: ObjectId,
}

/// Raw read-only documents needed to build a daily audit bundle. Values are
/// JSON-normalized copies; the audit command never writes through this API.
#[derive(Debug, Clone, Default)]
pub struct AuditDocuments {
    pub venue_history: Vec<domain::model::VenueHistory>,
    pub audit_log: Vec<audit::AuditRecord>,
    pub audit_late: Vec<audit::AuditRecord>,
    pub audit_gaps: Vec<serde_json::Value>,
    pub bot: Option<serde_json::Value>,
    pub risk_states: Vec<serde_json::Value>,
    pub safety_states: Vec<serde_json::Value>,
    pub execution_leases: Vec<serde_json::Value>,
    pub execution_events: Vec<serde_json::Value>,
    pub execution_intents: Vec<serde_json::Value>,
    pub capital_allocations: Vec<serde_json::Value>,
    pub market_candles: Vec<serde_json::Value>,
}

fn bson_document_to_json(document: Document) -> Result<serde_json::Value, StoreError> {
    let mut object = serde_json::Map::new();
    for (key, value) in document {
        object.insert(key, bson_to_json(value)?);
    }
    Ok(serde_json::Value::Object(object))
}

fn bson_to_json(value: Bson) -> Result<serde_json::Value, StoreError> {
    use serde_json::Value;
    Ok(match value {
        Bson::Double(value) => serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| error("non-finite BSON double in audit input"))?,
        Bson::String(value) => Value::String(value),
        Bson::Array(values) => Value::Array(
            values
                .into_iter()
                .map(bson_to_json)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Bson::Document(document) => bson_document_to_json(document)?,
        Bson::Boolean(value) => Value::Bool(value),
        Bson::Null | Bson::Undefined => Value::Null,
        Bson::Int32(value) => Value::from(value),
        Bson::Int64(value) => Value::from(value),
        Bson::Timestamp(value) => Value::from(value.time),
        Bson::ObjectId(value) => Value::String(value.to_hex()),
        Bson::DateTime(value) => Value::from(value.timestamp_millis()),
        Bson::Decimal128(value) => Value::String(value.to_string()),
        Bson::Symbol(value) => Value::String(value),
        other => {
            return Err(error(&format!(
                "unsupported BSON value in audit input: {other:?}"
            )))
        }
    })
}

async fn collect_audit_documents(
    cursor: mongodb::Cursor<Document>,
) -> Result<Vec<serde_json::Value>, StoreError> {
    use futures::StreamExt;
    let mut cursor = cursor;
    let mut documents = Vec::new();
    while let Some(document) = cursor.next().await {
        documents.push(bson_document_to_json(document?)?);
    }
    Ok(documents)
}

/// Thin MongoDB store used by the risk runtime and testnet qualification.
#[derive(Debug, Clone)]
pub struct MongoStore {
    _client: Client,
    database: mongodb::Database,
}

impl MongoStore {
    pub async fn latest_venue_boundary(
        &self,
        scope: &str,
    ) -> Result<Option<domain::model::VenueBoundary>, StoreError> {
        let row = self
            .majority_collection::<domain::model::VenueHistory>("audit_venue_history")
            .find_one(
                doc! {"_id":{"$gte":format!("{scope}:"),"$lt":format!("{scope};")},"scope":scope},
            )
            .sort(doc! {"_id":-1})
            .await?;
        Ok(row.map(|h| h.end))
    }

    pub async fn save_venue_history(
        &self,
        history: &domain::model::VenueHistory,
    ) -> Result<(), StoreError> {
        let mut row =
            mongodb::bson::to_document(history).map_err(|_| error("invalid venue history"))?;
        row.insert(
            "_id",
            format!("{}:{:020}", history.scope, history.end.at_ms),
        );
        self.majority_collection::<Document>("audit_venue_history")
            .insert_one(row)
            .await?;
        Ok(())
    }

    pub async fn connect(uri: &str) -> Result<Self, StoreError> {
        let client = Client::with_uri_str(uri).await?;
        let database = client
            .default_database()
            .ok_or_else(|| error("MongoDB URI must include a database name"))?;
        Ok(Self {
            _client: client,
            database,
        })
    }

    fn majority_collection<T: Send + Sync>(&self, name: &str) -> mongodb::Collection<T> {
        let options = CollectionOptions::builder()
            .write_concern(WriteConcern::majority())
            .build();
        self.database.collection_with_options(name, options)
    }

    /// Keep the storage TTL as a backstop. Admission still evaluates expiry
    /// explicitly because MongoDB cleans expired rows asynchronously.
    pub async fn install_account_reservation_ttl(&self) -> Result<(), StoreError> {
        self.majority_collection::<Document>(ACCOUNT_RESERVATIONS)
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "expiresAt": 1 })
                    .options(IndexOptions::builder().expire_after(Duration::ZERO).build())
                    .build(),
            )
            .await?;
        Ok(())
    }

    pub async fn save_risk_state(
        &self,
        scope_id: &str,
        state: &serde_json::Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if scope_id.is_empty() {
            return Err(error("risk state scope id is required"));
        }
        let state_doc = mongodb::bson::to_document(state)
            .map_err(|e| StoreError(format!("encode risk state: {e}")))?;
        self.majority_collection::<Document>(RISK_STATES)
            .update_one(
                doc! { "_id": scope_id },
                doc! {
                    "$set": {
                        "state": state_doc,
                        "updatedAt": DateTime::from_millis(now_ms),
                    }
                },
            )
            .upsert(true)
            .await?;
        Ok(())
    }

    /// Compare-and-swap a risk state document bound to an owner and fencing
    /// epoch. A stale writer (old revision, wrong owner or stale epoch) is
    /// rejected instead of overwriting the newer state.
    #[allow(clippy::too_many_arguments)]
    pub async fn save_risk_state_fenced(
        &self,
        scope_id: &str,
        state: &serde_json::Value,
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
        let epoch = i64::try_from(fencing_epoch).map_err(|_| error("lease epoch overflow"))?;
        let state_doc = mongodb::bson::to_document(state)
            .map_err(|e| StoreError(format!("encode risk state: {e}")))?;
        let collection = self.majority_collection::<Document>(RISK_STATES);
        if expected_revision == 0 {
            let document = doc! {
                "_id": scope_id,
                "state": state_doc,
                "revision": i64::try_from(next_revision).map_err(|_| error("revision overflow"))?,
                "owner": owner,
                "fencingEpoch": epoch,
                "updatedAt": DateTime::from_millis(now_ms),
            };
            match collection.insert_one(document).await {
                Ok(_) => Ok(()),
                Err(_) => Err(error(
                    "risk state was created concurrently or write not acknowledged",
                )),
            }
        } else {
            let result = collection
                .update_one(
                    doc! {
                        "_id": scope_id,
                        "revision": i64::try_from(expected_revision)
                            .map_err(|_| error("revision overflow"))?,
                        "owner": owner,
                        "fencingEpoch": epoch,
                    },
                    doc! {
                        "$set": {
                            "state": state_doc,
                            "owner": owner,
                            "fencingEpoch": epoch,
                            "updatedAt": DateTime::from_millis(now_ms),
                        },
                        "$inc": { "revision": 1_i64 },
                    },
                )
                .await?;
            if result.matched_count != 1 {
                return Err(error("stale or fenced risk state writer rejected"));
            }
            Ok(())
        }
    }

    /// Current document revision/ownership metadata for a scope, if saved.
    pub async fn risk_state_revision(
        &self,
        scope_id: &str,
    ) -> Result<Option<(u64, String, u64)>, StoreError> {
        let Some(document) = self
            .majority_collection::<Document>(RISK_STATES)
            .find_one(doc! { "_id": scope_id })
            .await?
        else {
            return Ok(None);
        };
        let revision = document.get_i64("revision").unwrap_or(0).max(0) as u64;
        let owner = document.get_str("owner").unwrap_or("").to_string();
        let epoch = document.get_i64("fencingEpoch").unwrap_or(0).max(0) as u64;
        Ok(Some((revision, owner, epoch)))
    }

    pub async fn load_risk_state(
        &self,
        scope_id: &str,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        let Some(document) = self
            .majority_collection::<Document>(RISK_STATES)
            .find_one(doc! { "_id": scope_id })
            .await?
        else {
            return Ok(None);
        };
        let Some(state) = document.get("state") else {
            return Ok(None);
        };
        let value = mongodb::bson::from_bson::<serde_json::Value>(state.clone())
            .map_err(|e| StoreError(format!("decode risk state: {e}")))?;
        Ok(Some(value))
    }

    /// Acquire or renew the scoped lease atomically. A live lease held by
    /// another owner fails closed (duplicate key or unmatched upsert).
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
        let now = DateTime::from_millis(now_ms);
        let expires = DateTime::from_millis(now_ms.saturating_add(ttl_ms));
        let options = FindOneAndUpdateOptions::builder()
            .upsert(true)
            .return_document(ReturnDocument::After)
            .build();
        let document = self
            .majority_collection::<Document>(EXECUTION_LEASES)
            .find_one_and_update(
                doc! {
                    "_id": lease_id,
                    "$or": [
                        { "owner": owner },
                        { "expiresAt": { "$lte": now } },
                    ],
                },
                doc! {
                    "$inc": { "epoch": 1_i64 },
                    "$set": {
                        "owner": owner,
                        "expiresAt": expires,
                        "updatedAt": now,
                    },
                },
            )
            .with_options(options)
            .await
            .map_err(|e| StoreError(format!("lease unavailable: {e}")))?;
        let document = document.ok_or_else(|| error("lease acquisition returned no document"))?;
        // Preserve the full BSON i64 epoch. Do not narrow through i32.
        let epoch = document
            .get_i64("epoch")
            .map_err(|_| error("lease record has no valid 64-bit epoch"))?
            .try_into()
            .map_err(|_| error("lease epoch is negative or out of range"))?;
        Ok(LeaseRecord {
            lease_id: lease_id.to_string(),
            owner: owner.to_string(),
            epoch,
            expires_at_ms: document
                .get_datetime("expiresAt")
                .map(|value| value.timestamp_millis())
                .unwrap_or(now_ms.saturating_add(ttl_ms)),
        })
    }

    /// Verify and extend an owned lease with its fencing epoch.
    pub async fn renew_lease(
        &self,
        lease_id: &str,
        owner: &str,
        epoch: u64,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if lease_id.is_empty() || owner.is_empty() || ttl_ms <= 0 || now_ms < 0 {
            return Err(error("invalid lease renewal"));
        }
        let result = self
            .majority_collection::<Document>(EXECUTION_LEASES)
            .update_one(
                doc! {
                    "_id": lease_id,
                    "owner": owner,
                    "epoch": i64::try_from(epoch).map_err(|_| error("lease epoch overflow"))?,
                    "expiresAt": { "$gt": DateTime::from_millis(now_ms) },
                },
                doc! {
                    "$set": {
                        "expiresAt": DateTime::from_millis(now_ms.saturating_add(ttl_ms)),
                        "updatedAt": DateTime::from_millis(now_ms),
                    }
                },
            )
            .await?;
        Ok(result.matched_count == 1)
    }

    pub async fn release_lease(
        &self,
        lease_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let _ = self
            .majority_collection::<Document>(EXECUTION_LEASES)
            .update_one(
                doc! {
                    "_id": lease_id,
                    "owner": owner,
                    "epoch": i64::try_from(epoch).map_err(|_| error("lease epoch overflow"))?,
                },
                doc! {
                    "$set": {
                        "expiresAt": DateTime::from_millis(0),
                        "updatedAt": DateTime::from_millis(now_ms),
                    }
                },
            )
            .await?;
        self.majority_collection::<Document>(BOT_EXECUTION_SCOPES)
            .update_many(
                doc! {
                    "scopeId": lease_id,
                    "owner": owner,
                    "epoch": i64::try_from(epoch).map_err(|_| error("lease epoch overflow"))?,
                },
                doc! { "$set": { "expiresAt": DateTime::from_millis(0) } },
            )
            .await?;
        Ok(())
    }

    pub async fn bot_execution_scope(
        &self,
        bot: &str,
    ) -> Result<Option<BotExecutionScope>, StoreError> {
        let Some(record) = self
            .majority_collection::<Document>(BOT_EXECUTION_SCOPES)
            .find_one(doc! { "_id": bot })
            .await?
        else {
            return Ok(None);
        };
        let invalid = || error("invalid bot execution scope");
        Ok(Some(BotExecutionScope {
            scope_id: record
                .get_str("scopeId")
                .map_err(|_| invalid())?
                .to_string(),
            owner: record.get_str("owner").map_err(|_| invalid())?.to_string(),
            epoch: u64::try_from(record.get_i64("epoch").map_err(|_| invalid())?)
                .map_err(|_| invalid())?,
            expires_at_ms: record
                .get_datetime("expiresAt")
                .map_err(|_| invalid())?
                .timestamp_millis(),
        }))
    }

    /// Renew the bot binding or atomically replace the exact prior binding the
    /// caller checked. Two different scopes cannot claim the same bot together.
    pub async fn save_bot_execution_scope(
        &self,
        bot: &str,
        expected: Option<&BotExecutionScope>,
        scope: &BotExecutionScope,
    ) -> Result<bool, StoreError> {
        let epoch = |value| i64::try_from(value).map_err(|_| error("lease epoch overflow"));
        let collection = self.majority_collection::<Document>(BOT_EXECUTION_SCOPES);
        let value = doc! {
            "_id": bot,
            "scopeId": &scope.scope_id,
            "owner": &scope.owner,
            "epoch": epoch(scope.epoch)?,
            "expiresAt": DateTime::from_millis(scope.expires_at_ms),
        };
        if let Some(expected) = expected {
            let result = collection
                .replace_one(
                    doc! {
                        "_id": bot,
                        "scopeId": &expected.scope_id,
                        "owner": &expected.owner,
                        "epoch": epoch(expected.epoch)?,
                        "expiresAt": DateTime::from_millis(expected.expires_at_ms),
                    },
                    value,
                )
                .await?;
            Ok(result.matched_count == 1)
        } else {
            match collection.insert_one(value).await {
                Ok(_) => Ok(true),
                Err(error) if duplicate_key(&error) => Ok(false),
                Err(error) => Err(error.into()),
            }
        }
    }

    /// Read the last durable checkpoint when verifying that a previous scope
    /// is flat. This read does not authorize actions in that scope.
    pub async fn previous_exchange_checkpoint(
        &self,
        scope_id: &str,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        let record = self
            .majority_collection::<Document>(EXECUTION_LEASES)
            .find_one(doc! { "_id": scope_id })
            .await?;
        record
            .and_then(|mut record| record.remove("checkpoint"))
            .map(|state| {
                mongodb::bson::from_bson(state)
                    .map_err(|error| StoreError(format!("decode exchange checkpoint: {error}")))
            })
            .transpose()
    }

    /// Read the checkpoint and revision atomically from the active lease.
    pub async fn load_exchange_checkpoint(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
    ) -> Result<ExchangeCheckpoint, StoreError> {
        let lease = self
            .majority_collection::<Document>(EXECUTION_LEASES)
            .find_one(owned_lease_filter(scope_id, owner, epoch, now_ms)?)
            .await?
            .ok_or_else(|| error("execution checkpoint requires the current ownership lease"))?;
        let Some(state) = lease.get("checkpoint") else {
            return Ok(ExchangeCheckpoint {
                revision: 0,
                state: None,
            });
        };
        let revision = lease
            .get_i64("checkpointRevision")
            .ok()
            .and_then(|revision| u64::try_from(revision).ok())
            .filter(|revision| *revision > 0)
            .ok_or_else(|| error("invalid execution checkpoint revision"))?;
        let state = mongodb::bson::from_bson(state.clone())
            .map_err(|error| StoreError(format!("decode execution checkpoint: {error}")))?;
        Ok(ExchangeCheckpoint {
            revision,
            state: Some(state),
        })
    }

    /// Save a single risk and safety checkpoint using the writer's observed
    /// revision. The lease and checkpoint share a document, so takeover and
    /// writes cannot race between an ownership check and a separate upsert.
    pub async fn save_exchange_checkpoint(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        expected_revision: u64,
        checkpoint: &serde_json::Value,
        now_ms: i64,
    ) -> Result<u64, StoreError> {
        let mut filter = owned_lease_filter(scope_id, owner, epoch, now_ms)?;
        let expected =
            i64::try_from(expected_revision).map_err(|_| error("checkpoint revision overflow"))?;
        let next = expected
            .checked_add(1)
            .ok_or_else(|| error("checkpoint revision overflow"))?;
        if expected == 0 {
            filter.insert("checkpointRevision", doc! { "$exists": false });
        } else {
            filter.insert("checkpointRevision", expected);
        }
        let state = mongodb::bson::to_document(checkpoint)
            .map_err(|error| StoreError(format!("encode execution checkpoint: {error}")))?;
        let result = self
            .majority_collection::<Document>(EXECUTION_LEASES)
            .update_one(
                filter,
                doc! { "$set": {
                    "checkpointRevision": next,
                    "checkpoint": state,
                    "checkpointUpdatedAt": DateTime::from_millis(now_ms),
                } },
            )
            .await?;
        if result.matched_count != 1 {
            return Err(error(
                "stale execution checkpoint revision or ownership lease",
            ));
        }
        Ok(next as u64)
    }

    /// Persist the durable safety state (intents, lease, reconciliation).
    pub async fn save_safety_state(
        &self,
        scope_id: &str,
        state: &serde_json::Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if scope_id.is_empty() {
            return Err(error("safety state scope id is required"));
        }
        let state_doc = mongodb::bson::to_document(state)
            .map_err(|e| StoreError(format!("encode safety state: {e}")))?;
        self.majority_collection::<Document>(SAFETY_STATES)
            .update_one(
                doc! { "_id": scope_id },
                doc! {
                    "$set": {
                        "state": state_doc,
                        "updatedAt": DateTime::from_millis(now_ms),
                    }
                },
            )
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn load_safety_state(
        &self,
        scope_id: &str,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        let Some(document) = self
            .majority_collection::<Document>(SAFETY_STATES)
            .find_one(doc! { "_id": scope_id })
            .await?
        else {
            return Ok(None);
        };
        let Some(state) = document.get("state") else {
            return Ok(None);
        };
        mongodb::bson::from_bson::<serde_json::Value>(state.clone())
            .map(Some)
            .map_err(|e| StoreError(format!("decode safety state: {e}")))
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
        let token = ObjectId::new();
        let now = DateTime::from_millis(now_ms);
        let expires = DateTime::from_millis(now_ms.saturating_add(ttl_ms));
        let options = FindOneAndUpdateOptions::builder()
            .upsert(true)
            .return_document(ReturnDocument::After)
            .build();
        let result = self
            .majority_collection::<Document>(ACCOUNT_RISK_MUTEX)
            .find_one_and_update(
                doc! {
                    "_id": account_key,
                    "expiresAt": { "$lte": now },
                },
                doc! {
                    "$set": {
                        "token": token,
                        "expiresAt": expires,
                        "updatedAt": now,
                    }
                },
            )
            .with_options(options)
            .await;
        match result {
            Ok(Some(_)) => Ok(Some(AccountRiskLock {
                account_key: account_key.to_string(),
                token,
            })),
            Ok(None) => Ok(None),
            Err(error) if duplicate_key(&error) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn release_account_risk_lock(
        &self,
        lock: &AccountRiskLock,
    ) -> Result<(), StoreError> {
        let _ = self
            .majority_collection::<Document>(ACCOUNT_RISK_MUTEX)
            .delete_one(doc! { "_id": &lock.account_key, "token": lock.token })
            .await?;
        Ok(())
    }

    async fn fenced_account_risk_write(
        &self,
        lock: &AccountRiskLock,
        now_ms: i64,
    ) -> Result<ClientSession, StoreError> {
        let mut session = self._client.start_session().await?;
        session
            .start_transaction()
            .write_concern(WriteConcern::majority())
            .await?;
        // Write the mutex in this transaction to exclude a concurrent
        // takeover while the reservation mutation commits.
        let result = self
            .database
            .collection::<Document>(ACCOUNT_RISK_MUTEX)
            .update_one(
                doc! {
                    "_id": &lock.account_key,
                    "token": lock.token,
                    "expiresAt": { "$gt": DateTime::from_millis(now_ms) },
                },
                doc! { "$inc": { "revision": 1_i64 } },
            )
            .session(&mut session)
            .await?;
        if result.matched_count != 1 {
            return Err(error(
                "account risk lock expired before the reservation write",
            ));
        }
        Ok(session)
    }

    /// List unexpired reservations for one venue/network/account.
    pub async fn list_account_reservations(
        &self,
        account_key: &str,
        now_ms: i64,
    ) -> Result<Vec<AccountReservationRecord>, StoreError> {
        use futures::StreamExt;
        let mut cursor = self
            .majority_collection::<Document>(ACCOUNT_RESERVATIONS)
            .find(doc! {
                "accountKey": account_key,
                "expiresAt": { "$gt": DateTime::from_millis(now_ms) },
                "releasedAt": { "$exists": false },
            })
            .await?;
        let mut records = Vec::new();
        while let Some(document) = cursor.next().await {
            let document = document?;
            let id = document.get_str("reservationId").unwrap_or("").to_string();
            let notional = document
                .get_f64("notionalUsd")
                .or_else(|_| document.get_i32("notionalUsd").map(f64::from))
                .map_err(|_| error("reservation has no notional"))?;
            let margin = document
                .get_f64("marginUsd")
                .or_else(|_| document.get_i32("marginUsd").map(f64::from))
                .map_err(|_| error("reservation has no margin"))?;
            let expires_at_ms = document
                .get_datetime("expiresAt")
                .map(|value| value.timestamp_millis())
                .unwrap_or(0);
            records.push(AccountReservationRecord {
                id,
                notional_usd: notional,
                margin_usd: margin,
                expires_at_ms,
            });
        }
        Ok(records)
    }

    /// Keep the first verified account equity for each UTC day, shared across
    /// all bots on the account and preserved across process restarts.
    /// Record, once per account and UTC day, the first verified account value
    /// and the venue time it was observed at. Later calls return the stored
    /// baseline unchanged. Account transfers must be measured from
    /// `as_of_ms` onward: earlier movements are already part of the baseline.
    pub async fn account_daily_equity(
        &self,
        lock: &AccountRiskLock,
        utc_day: &str,
        equity: f64,
        observed_at_ms: i64,
        now_ms: i64,
    ) -> Result<AccountDailyBaseline, StoreError> {
        if utc_day.is_empty() || !equity.is_finite() || equity <= 0.0 || observed_at_ms < 0 {
            return Err(error("invalid account daily equity"));
        }
        let mut session = self.fenced_account_risk_write(lock, now_ms).await?;
        let key = format!("{}:{utc_day}", lock.account_key);
        let record = self
            .database
            .collection::<Document>(ACCOUNT_RISK_DAILY)
            .find_one_and_update(
                doc! { "_id": key },
                doc! { "$setOnInsert": {
                    "startingEquityUsd": equity,
                    "observedAt": DateTime::from_millis(observed_at_ms),
                    "verifiedAt": DateTime::from_millis(now_ms),
                } },
            )
            .return_document(ReturnDocument::After)
            .upsert(true)
            .session(&mut session)
            .await?
            .ok_or_else(|| error("account daily equity is unavailable"))?;
        let equity_usd = record
            .get_f64("startingEquityUsd")
            .map_err(|_| error("account daily equity is invalid"))?;
        // Baselines written before `observedAt` existed only carry the write
        // time, which is at or after the snapshot they were taken from.
        let as_of_ms = record
            .get_datetime("observedAt")
            .or_else(|_| record.get_datetime("verifiedAt"))
            .map_err(|_| error("account daily equity time is invalid"))?
            .timestamp_millis();
        session.commit_transaction().await?;
        Ok(AccountDailyBaseline {
            equity_usd,
            as_of_ms,
        })
    }

    /// Insert a TTL reservation idempotently by reservation id. A retry with
    /// the same values returns `Ok(false)`; conflicting values fail closed.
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
        let mut session = self.fenced_account_risk_write(lock, now_ms).await?;
        let id = format!("{}:{reservation_id}", lock.account_key);
        let collection = self.database.collection::<Document>(ACCOUNT_RESERVATIONS);
        let document = doc! {
            "_id": &id,
            "accountKey": &lock.account_key,
            "scopeId": scope_id,
            "reservationId": reservation_id,
            "notionalUsd": notional_usd,
            "marginUsd": margin_usd,
            "count": 1_i32,
            "createdAt": DateTime::from_millis(now_ms),
            "expiresAt": DateTime::from_millis(expires_at_ms),
        };
        let existing = collection
            .find_one(doc! { "_id": &id })
            .session(&mut session)
            .await?;
        if let Some(existing) = existing.filter(|existing| {
            !existing.contains_key("releasedAt")
                && existing
                    .get_datetime("expiresAt")
                    .is_ok_and(|value| value.timestamp_millis() > now_ms)
        }) {
            if existing.get_str("scopeId").ok() != Some(scope_id)
                || !existing
                    .get_f64("notionalUsd")
                    .is_ok_and(|value| (value - notional_usd).abs() <= 1e-9)
                || !existing
                    .get_f64("marginUsd")
                    .is_ok_and(|value| (value - margin_usd).abs() <= 1e-9)
            {
                return Err(error("conflicting account reservation with the same id"));
            }
            session.commit_transaction().await?;
            return Ok(false);
        }
        collection
            .replace_one(doc! { "_id": &id }, document)
            .upsert(true)
            .session(&mut session)
            .await?;
        session.commit_transaction().await?;
        Ok(true)
    }

    /// Release a reservation idempotently (fill, rejection, expiry or retry).
    pub async fn release_account_reservation(
        &self,
        lock: &AccountRiskLock,
        reservation_id: &str,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        let mut session = self.fenced_account_risk_write(lock, now_ms).await?;
        let id = format!("{}:{reservation_id}", lock.account_key);
        let result = self
            .database
            .collection::<Document>(ACCOUNT_RESERVATIONS)
            .update_one(
                doc! {
                    "_id": &id,
                    "accountKey": &lock.account_key,
                    "expiresAt": { "$gt": DateTime::from_millis(now_ms) },
                    "releasedAt": { "$exists": false },
                },
                doc! {
                    "$set": {
                        "expiresAt": DateTime::from_millis(now_ms),
                        "releasedAt": DateTime::from_millis(now_ms),
                    }
                },
            )
            .session(&mut session)
            .await?;
        session.commit_transaction().await?;
        Ok(result.matched_count == 1)
    }

    /// Load a raw bot document for controller/settings reads.
    pub async fn load_bot_document(
        &self,
        bot_name: &str,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        let Some(document) = self
            .majority_collection::<Document>(BOTS)
            .find_one(doc! { "_id": bot_name })
            .await?
        else {
            return Ok(None);
        };
        let value = mongodb::bson::from_document::<serde_json::Value>(document)
            .map_err(|e| StoreError(format!("decode bot document: {e}")))?;
        Ok(Some(value))
    }

    /// Register a bot's initial editable settings document. Existing
    /// settings are never overwritten by startup registration.
    pub async fn register_bot_settings(
        &self,
        bot_name: &str,
        settings: &serde_json::Value,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if bot_name.is_empty() {
            return Err(error("bot name is required"));
        }
        let settings_doc = mongodb::bson::to_document(settings)
            .map_err(|e| StoreError(format!("encode bot settings: {e}")))?;
        let now = DateTime::from_millis(now_ms);
        let result = self
            .majority_collection::<Document>(BOTS)
            .update_one(
                doc! { "_id": bot_name, "settings": { "$exists": false } },
                doc! {
                    "$set": {
                        "name": bot_name,
                        "settings": settings_doc,
                        "startedAt": now,
                        "lastSeenAt": now,
                    }
                },
            )
            .upsert(true)
            .await;
        match result {
            Ok(result) => Ok(result.upserted_id.is_some() || result.matched_count == 1),
            Err(error) if duplicate_key(&error) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Whole-settings compare-and-swap guard using the original typed raw
    /// document (not embedded-document equality against a re-encoded view).
    pub async fn update_bot_settings_guarded(
        &self,
        bot_name: &str,
        original_settings: &serde_json::Value,
        new_settings: &serde_json::Value,
        now_ms: i64,
    ) -> Result<bool, StoreError> {
        if bot_name.is_empty() {
            return Err(error("bot name is required"));
        }
        let original = mongodb::bson::to_document(original_settings)
            .map_err(|e| StoreError(format!("encode original settings: {e}")))?;
        let replacement = mongodb::bson::to_document(new_settings)
            .map_err(|e| StoreError(format!("encode replacement settings: {e}")))?;
        let result = self
            .majority_collection::<Document>(BOTS)
            .update_one(
                doc! { "_id": bot_name, "settings": original },
                doc! {
                    "$set": {
                        "settings": replacement,
                        "updatedAt": DateTime::from_millis(now_ms),
                    }
                },
            )
            .await?;
        Ok(result.matched_count == 1)
    }

    /// Publish the effective runtime/controller state without overwriting the
    /// operator's editable settings or exchange-provided read-only values.
    pub async fn publish_runtime_state(
        &self,
        bot_name: &str,
        runtime_state: &serde_json::Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let runtime_doc = mongodb::bson::to_document(runtime_state)
            .map_err(|e| StoreError(format!("encode runtime state: {e}")))?;
        let mut fields = doc! { "lastSeenAt": DateTime::from_millis(now_ms) };
        for (field, value) in runtime_doc {
            if field.is_empty() || field.starts_with('$') || field.contains('.') {
                return Err(error("invalid runtime field name"));
            }
            if field == "connectionHealth" {
                fields.insert(field, value);
            } else {
                fields.insert(format!("runtime.{field}"), value);
            }
        }
        self.majority_collection::<Document>(BOTS)
            .update_one(doc! { "_id": bot_name }, doc! { "$set": fields })
            .await?;
        Ok(())
    }

    /// Publish an independent portfolio decision without replacing heartbeat,
    /// reconciliation, or other runtime fields.
    pub async fn publish_portfolio_state(
        &self,
        bot_name: &str,
        portfolio: &serde_json::Value,
    ) -> Result<(), StoreError> {
        if bot_name.is_empty() {
            return Err(error("bot name is required"));
        }
        let portfolio = mongodb::bson::to_document(portfolio)
            .map_err(|error| StoreError(format!("encode portfolio decision: {error}")))?;
        self.majority_collection::<Document>(BOTS)
            .update_one(
                doc! { "_id": bot_name },
                doc! { "$set": { "runtime.portfolio": portfolio }, "$setOnInsert": { "name": bot_name } },
            )
            .upsert(true)
            .await?;
        Ok(())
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
        let description = mongodb::bson::to_document(description)
            .map_err(|e| StoreError(format!("encode description: {e}")))?;
        let mode = mongodb::bson::to_bson(&mode)
            .map_err(|e| StoreError(format!("encode execution mode: {e}")))?;
        self.majority_collection::<Document>(BOTS)
            .update_one(
                doc! { "_id": bot },
                doc! { "$set": {
                    "description": description,
                    "network": network.as_str(),
                    "capabilities.executionMode": mode,
                }, "$setOnInsert": { "name": bot } },
            )
            .upsert(true)
            .await?;
        Ok(())
    }

    /// Publish the computed description and safety readiness on the bot record.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_bot_state(
        &self,
        bot_name: &str,
        network: &str,
        mode: &str,
        market: &str,
        description: &serde_json::Value,
        safety: &serde_json::Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if bot_name.is_empty() || network.is_empty() || mode.is_empty() || market.is_empty() {
            return Err(error("invalid bot publication scope"));
        }
        let description = mongodb::bson::to_document(description)
            .map_err(|e| StoreError(format!("encode description: {e}")))?;
        let safety_doc = mongodb::bson::to_document(safety)
            .map_err(|e| StoreError(format!("encode safety: {e}")))?;
        let now = DateTime::from_millis(now_ms);
        self.database
            .collection::<Document>(BOTS)
            .update_one(
                doc! { "_id": bot_name },
                doc! {
                    "$set": {
                        "name": bot_name,
                        "lastSeenAt": now,
                        "description": description,
                        "network": network,
                        "capabilities.executionMode": mode,
                        "settings.execution.mode": mode,
                        "safety": safety_doc,
                    },
                    "$setOnInsert": {
                        "startedAt": now,
                        "strategyEnabled": false,
                        "allocationPendingRestart": false,
                    },
                },
            )
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn append_bot_event(&self, entry: &BotLogEntry) -> Result<(), StoreError> {
        let timestamp =
            i64::try_from(entry.timestamp).map_err(|_| error("bot event timestamp overflow"))?;
        let payload = mongodb::bson::to_bson(&entry.payload)
            .map_err(|e| StoreError(format!("encode bot event payload: {e}")))?;
        let mode = match entry.mode {
            crate::ExecutionMode::Paper => "paper",
            crate::ExecutionMode::Exchange => "exchange",
        };
        let document = doc! {
            "botName": &entry.bot_name,
            "network": entry.network.as_str(),
            "mode": mode,
            "timestamp": DateTime::from_millis(timestamp),
            "level": mongodb::bson::to_bson(&entry.level)
                .map_err(|e| StoreError(format!("encode log level: {e}")))?,
            "event": &entry.event,
            "payload": payload,
        };
        self.database
            .collection::<Document>(BOT_EVENTS)
            .insert_one(document)
            .await?;
        Ok(())
    }

    pub async fn publish_connection_health(
        &self,
        bot_name: &str,
        health: &serde_json::Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let health = mongodb::bson::to_document(health)
            .map_err(|e| StoreError(format!("encode connection health: {e}")))?;
        self.database
            .collection::<Document>(BOTS)
            .update_one(
                doc! { "_id": bot_name },
                doc! { "$set": {
                    "connectionHealth": health,
                    "lastSeenAt": DateTime::from_millis(now_ms),
                } },
            )
            .upsert(true)
            .await?;
        Ok(())
    }

    /// Read the documents for a daily audit without mutating any collection.
    /// The scope prefix matches the bot's risk/safety records, while the
    /// legacy event, intent, allocation and candle collections are filtered by
    /// bot and by the audit window.
    pub async fn load_audit_documents(
        &self,
        bot: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<AuditDocuments, StoreError> {
        if bot.is_empty() || from_ms < 0 || to_ms <= from_ms {
            return Err(error("invalid audit document request"));
        }
        let bot_document = self
            .majority_collection::<Document>(BOTS)
            .find_one(doc! { "_id": bot })
            .await?
            .map(bson_document_to_json)
            .transpose()?;
        let prefix = format!("{bot}:");
        let next = format!("{bot};");
        let scope = doc! { "_id": { "$gte": &prefix, "$lt": &next } };
        let risk_states = collect_audit_documents(
            self.majority_collection::<Document>(RISK_STATES)
                .find(scope.clone())
                .await?,
        )
        .await?;
        let safety_states = collect_audit_documents(
            self.majority_collection::<Document>(SAFETY_STATES)
                .find(scope.clone())
                .await?,
        )
        .await?;
        let mut lease_filter = scope;
        lease_filter.insert("checkpoint", doc! { "$exists": true });
        let execution_leases = collect_audit_documents(
            self.majority_collection::<Document>(EXECUTION_LEASES)
                .find(lease_filter)
                .await?,
        )
        .await?;
        let candle_start = from_ms.saturating_sub(3_600_000);
        let execution_events = collect_audit_documents(
            self.majority_collection::<Document>(EXECUTION_EVENTS)
                .find(doc! {
                    "botName": bot,
                    "timestamp": { "$lt": to_ms },
                })
                .await?,
        )
        .await?;
        let execution_intents = collect_audit_documents(
            self.majority_collection::<Document>(EXECUTION_INTENTS)
                .find(doc! { "botName": bot })
                .await?,
        )
        .await?;
        let capital_allocations = collect_audit_documents(
            self.majority_collection::<Document>(CAPITAL_ALLOCATIONS)
                .find(doc! { "botName": bot })
                .await?,
        )
        .await?;
        let market_candles = collect_audit_documents(
            self.majority_collection::<Document>(MARKET_CANDLES)
                .find(doc! {
                    "openTime": { "$gte": candle_start, "$lt": to_ms },
                })
                .await?,
        )
        .await?;
        let mut audit_gaps = Vec::new();
        for name in [audit_store::LOG, audit_store::LATE] {
            let rows = self
                .database
                .collection::<Document>(name)
                .find(doc! {
                    "scope.bot":bot, "gap.from_ms":{"$lt":to_ms}, "gap.to_ms":{"$gt":from_ms}
                })
                .projection(doc! {"scope.network":1,"scope.mode":1,"gap":1,"_id":0})
                .read_concern(mongodb::options::ReadConcern::majority())
                .await?;
            audit_gaps.extend(collect_audit_documents(rows).await?);
        }
        use futures::TryStreamExt;
        // Later batches can carry late funding for the requested period.
        let venue_history = self.majority_collection::<domain::model::VenueHistory>("audit_venue_history")
            .find(doc! {"_id":{"$gte":prefix,"$lt":next}, "end.at_ms":{"$gte":from_ms,"$lte":to_ms.saturating_add(86_400_000)}})
            .read_concern(mongodb::options::ReadConcern::majority()).await?.try_collect().await?;
        Ok(AuditDocuments {
            venue_history,
            audit_log: self.audit_window(bot, from_ms, to_ms, false).await?,
            audit_late: self.audit_window(bot, from_ms, to_ms, true).await?,
            audit_gaps,
            bot: bot_document,
            risk_states,
            safety_states,
            execution_leases,
            execution_events,
            execution_intents,
            capital_allocations,
            market_candles,
        })
    }
}
