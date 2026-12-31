use domain::strategy::{StrategyActivation, StrategyCheckpoint, STRATEGY_CHECKPOINT_RETENTION};
use sqlx::{PgConnection, Postgres, Transaction};

use super::{bounded, decode, encode, error, lock_owned_lease, signed, time, PgStore, StoreError};

impl PgStore {
    pub async fn strategy_activation(
        &self,
        scope_id: &str,
        id: &str,
    ) -> Result<Option<StrategyActivation>, StoreError> {
        bounded(async { read_activation(&mut *self.pool.acquire().await?, scope_id, id).await })
            .await
    }

    pub async fn load_strategy_checkpoints(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
        activation: &StrategyActivation,
    ) -> Result<Vec<StrategyCheckpoint>, StoreError> {
        bounded(async {
            let mut tx = self
                .fence_strategy_write(scope_id, owner, epoch, now_ms)
                .await?;
            pin_strategy_activation(&mut tx, scope_id, activation).await?;
            let rows: Vec<serde_json::Value> = sqlx::query_scalar(
                "SELECT checkpoint FROM bot.strategy_checkpoints
                 WHERE scope_id = $1 AND activation_id = $2
                 ORDER BY candle_open DESC, candle_id DESC LIMIT $3",
            )
            .bind(scope_id)
            .bind(&activation.activation_id)
            .bind(STRATEGY_CHECKPOINT_RETENTION as i64)
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(rows
                .into_iter()
                .filter_map(|row| serde_json::from_value(row).ok())
                .collect())
        })
        .await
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
        let candle_open = time(signed(
            checkpoint.candle_open.0,
            "strategy candle timestamp overflow",
        )?)?;
        bounded(async {
            let mut tx = self
                .fence_strategy_write(scope_id, owner, epoch, now_ms)
                .await?;
            pin_strategy_activation(&mut tx, scope_id, activation).await?;
            sqlx::query(
                "INSERT INTO bot.strategy_checkpoints
                     (scope_id, activation_id, candle_id, candle_open, checkpoint)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (scope_id, activation_id, candle_id) DO UPDATE
                 SET candle_open = EXCLUDED.candle_open, checkpoint = EXCLUDED.checkpoint",
            )
            .bind(scope_id)
            .bind(&activation.activation_id)
            .bind(&checkpoint.candle_id.0)
            .bind(candle_open)
            .bind(encode(checkpoint, "strategy checkpoint")?)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "DELETE FROM bot.strategy_checkpoints
                 WHERE scope_id = $1 AND activation_id = $2 AND candle_id IN (
                     SELECT candle_id FROM bot.strategy_checkpoints
                     WHERE scope_id = $1 AND activation_id = $2
                     ORDER BY candle_open DESC, candle_id DESC OFFSET $3)",
            )
            .bind(scope_id)
            .bind(&activation.activation_id)
            .bind(STRATEGY_CHECKPOINT_RETENTION as i64)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    /// Taking over the lease changes the same row. The state and retention
    /// writes therefore commit together under one lease epoch.
    async fn fence_strategy_write(
        &self,
        scope_id: &str,
        owner: &str,
        epoch: u64,
        now_ms: i64,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut tx = self.pool.begin().await?;
        if !lock_owned_lease(&mut tx, scope_id, owner, epoch, now_ms).await? {
            return Err(error(
                "strategy checkpoints require the current ownership lease",
            ));
        }
        Ok(tx)
    }
}

async fn read_activation(
    connection: &mut PgConnection,
    scope_id: &str,
    id: &str,
) -> Result<Option<StrategyActivation>, StoreError> {
    sqlx::query_scalar(
        "SELECT activation FROM bot.strategy_activations
         WHERE scope_id = $1 AND activation_id = $2",
    )
    .bind(scope_id)
    .bind(id)
    .fetch_optional(connection)
    .await?
    .map(|value| decode(value, "strategy activation"))
    .transpose()
}

async fn pin_strategy_activation(
    connection: &mut PgConnection,
    scope_id: &str,
    activation: &StrategyActivation,
) -> Result<(), StoreError> {
    if activation.activation_id.is_empty() || activation.identity.engine_version.is_empty() {
        return Err(error("invalid strategy activation"));
    }
    let id = &activation.activation_id;
    if let Some(mut pinned) = read_activation(connection, scope_id, id).await? {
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
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO bot.strategy_activations (scope_id, activation_id, activation)
         VALUES ($1, $2, $3)",
    )
    .bind(scope_id)
    .bind(id)
    .bind(encode(activation, "strategy activation")?)
    .execute(connection)
    .await?;
    Ok(())
}
