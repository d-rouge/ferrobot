//! Connects the common strategy runtime to the bot's active execution lease.

use domain::strategy::{StrategyActivation, StrategyCheckpoint};
use strategies::{runtime::CheckpointStore, StrategyError};
use telemetry::{MongoStore, StoreError};

use crate::qualification::Clock;

pub struct MongoStrategyCheckpoints<'a, T> {
    pub store: &'a MongoStore,
    pub lease_id: &'a str,
    pub owner: &'a str,
    pub epoch: u64,
    pub clock: &'a T,
}

impl<T: Clock + Sync> CheckpointStore for MongoStrategyCheckpoints<'_, T> {
    async fn load(
        &self,
        activation: &StrategyActivation,
    ) -> Result<Vec<StrategyCheckpoint>, StrategyError> {
        self.store
            .load_strategy_checkpoints(
                self.lease_id,
                self.owner,
                self.epoch,
                self.clock.now_ms(),
                activation,
            )
            .await
            .map_err(storage_error)
    }

    async fn save(
        &self,
        activation: &StrategyActivation,
        checkpoint: &StrategyCheckpoint,
    ) -> Result<(), StrategyError> {
        self.store
            .save_strategy_checkpoint(
                self.lease_id,
                self.owner,
                self.epoch,
                self.clock.now_ms(),
                activation,
                checkpoint,
            )
            .await
            .map_err(storage_error)
    }
}

fn storage_error(error: StoreError) -> StrategyError {
    StrategyError::new(error.0)
}

mod ema_atr;
mod exit_replay;
pub(crate) use ema_atr::{configuration_hash, entry_evaluation};
pub use ema_atr::{
    ema_content_hash, evaluate_ema_atr, EmaAtrCache, EmaAtrEvaluation, LocalCheckpoints,
    LocalStrategyState, StrategyExecutionSettings, ENGINE_VERSION as EMA_ENGINE_VERSION,
};
pub(crate) use exit_replay::{ExitReplayInput, EXIT_REPLAY_VERSION};
