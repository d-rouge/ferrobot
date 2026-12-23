use domain::strategy::{StrategyActivation, StrategyCheckpoint, STRATEGY_CHECKPOINT_RETENTION};
use futures::TryStreamExt;
use mongodb::bson::{self, doc, Document};
use mongodb::options::WriteConcern;
use mongodb::{ClientSession, IndexModel};

use super::{error, owned_lease_filter, MongoStore, StoreError, EXECUTION_LEASES};

const STRATEGY_ACTIVATIONS: &str = "strategy_activations";
const STRATEGY_CHECKPOINTS: &str = "strategy_checkpoints";

impl MongoStore {
    pub async fn strategy_activation(
        &self,
        scope_id: &str,
        id: &str,
    ) -> Result<Option<StrategyActivation>, StoreError> {
        self.majority_collection::<Document>(STRATEGY_ACTIVATIONS)
            .find_one(doc! { "_id": { "scope_id": scope_id, "id": id } })
            .await?
            .map(|record| {
                bson::from_document(record)
                    .map_err(|error| StoreError(format!("decode strategy activation: {error}")))
            })
            .transpose()
    }

    pub async fn load_strategy_checkpoints(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
        activation: &StrategyActivation,
    ) -> Result<Vec<StrategyCheckpoint>, StoreError> {
        let collection = self.database.collection::<Document>(STRATEGY_CHECKPOINTS);
        collection
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "_id.activation_id": 1, "candle_open": -1, "_id": -1 })
                    .build(),
            )
            .await?;
        let mut session = self
            .fence_strategy_write(scope_id, owner, epoch, now_ms)
            .await?;
        let key = self
            .pin_strategy_activation(&mut session, scope_id, activation)
            .await?;
        let mut cursor = collection
            .find(doc! { "_id.activation_id": &key })
            .sort(doc! { "candle_open": -1, "_id": -1 })
            .limit(STRATEGY_CHECKPOINT_RETENTION as i64)
            .session(&mut session)
            .await?;
        let records: Vec<Document> = cursor.stream(&mut session).try_collect().await?;
        session.commit_transaction().await?;
        Ok(records
            .into_iter()
            .filter_map(|record| bson::from_document(record).ok())
            .collect())
    }

    pub async fn save_strategy_checkpoint(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
        activation: &StrategyActivation,
        checkpoint: &StrategyCheckpoint,
    ) -> Result<(), StoreError> {
        if checkpoint.engine_version != activation.identity.engine_version
            || checkpoint.candle_id.0.is_empty()
        {
            return Err(error("checkpoint does not match the strategy activation"));
        }
        let mut session = self
            .fence_strategy_write(scope_id, owner, epoch, now_ms)
            .await?;
        let activation_id = self
            .pin_strategy_activation(&mut session, scope_id, activation)
            .await?;
        let id = doc! { "activation_id": &activation_id, "candle_id": &checkpoint.candle_id.0 };
        let mut value = bson::to_document(checkpoint)
            .map_err(|error| StoreError(format!("encode strategy checkpoint: {error}")))?;
        value.insert("_id", id.clone());
        let collection = self.database.collection::<Document>(STRATEGY_CHECKPOINTS);
        collection
            .replace_one(doc! { "_id": id }, value)
            .upsert(true)
            .session(&mut session)
            .await?;
        let mut older = collection
            .find(doc! { "_id.activation_id": activation_id })
            .sort(doc! { "candle_open": -1, "_id": -1 })
            .skip(STRATEGY_CHECKPOINT_RETENTION as u64)
            .projection(doc! { "_id": 1 })
            .session(&mut session)
            .await?;
        let older: Vec<Document> = older.stream(&mut session).try_collect().await?;
        let ids: Vec<_> = older
            .into_iter()
            .filter_map(|mut row| row.remove("_id"))
            .collect();
        if !ids.is_empty() {
            collection
                .delete_many(doc! { "_id": { "$in": ids } })
                .session(&mut session)
                .await?;
        }
        session.commit_transaction().await?;
        Ok(())
    }

    async fn pin_strategy_activation(
        &self,
        session: &mut ClientSession,
        scope_id: &str,
        activation: &StrategyActivation,
    ) -> Result<Document, StoreError> {
        if activation.activation_id.is_empty() || activation.identity.engine_version.is_empty() {
            return Err(error("invalid strategy activation"));
        }
        let key = doc! { "scope_id": scope_id, "id": &activation.activation_id };
        let collection = self.database.collection::<Document>(STRATEGY_ACTIVATIONS);
        let value = bson::to_document(activation)
            .map_err(|error| StoreError(format!("encode strategy activation: {error}")))?;
        let filter = doc! { "_id": &key };
        if let Some(record) = collection
            .find_one(filter.clone())
            .session(&mut *session)
            .await?
        {
            let mut pinned: StrategyActivation = bson::from_document(record)
                .map_err(|error| StoreError(format!("decode strategy activation: {error}")))?;
            // Engine upgrades replay under the new version from the same
            // settings and anchor. The original activation record stays pinned.
            pinned
                .identity
                .engine_version
                .clone_from(&activation.identity.engine_version);
            if &pinned != activation {
                return Err(error(
                    "strategy activation settings differ from the pinned record",
                ));
            }
        } else {
            let mut record = value;
            record.insert("_id", key.clone());
            collection.insert_one(record).session(&mut *session).await?;
        }
        Ok(key)
    }

    async fn fence_strategy_write(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
    ) -> Result<ClientSession, StoreError> {
        let filter = owned_lease_filter(scope_id, owner, epoch, now_ms)?;
        let mut session = self._client.start_session().await?;
        session
            .start_transaction()
            .write_concern(WriteConcern::majority())
            .await?;
        // Taking over the lease changes the same document. The state and
        // retention writes therefore commit together under one lease epoch.
        let result = self
            .database
            .collection::<Document>(EXECUTION_LEASES)
            .update_one(
                filter,
                doc! { "$inc": { "strategyCheckpointRevision": 1_i64 } },
            )
            .session(&mut session)
            .await?;
        if result.matched_count != 1 {
            return Err(error(
                "strategy checkpoints require the current ownership lease",
            ));
        }
        Ok(session)
    }
}
