//! Deterministic step execution and restart from a pinned activation.

mod actions;
mod candles;

use std::future::Future;

use domain::strategy::{
    ActionRejection, Decision, Readiness, StepInput, StrategyActivation, StrategyCheckpoint,
    StrategyDescriptor,
};
use domain::Timestamp;
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use crate::StrategyError;
use candles::CandlePlan;

pub use candles::strategy_anchor;

/// Apply the same candle grid, identity and secondary-history checks to an
/// archived step as to a live step, without writing operational checkpoints.
pub fn validate_archived_input(
    descriptor: &StrategyDescriptor,
    activation: &StrategyActivation,
    input: &StepInput,
) -> Result<bool, StrategyError> {
    CandlePlan::from_activation(descriptor, activation)?
        .validate_input(input.candle.open_time, input)
}

const CHECKPOINT_INTERVAL: u64 = 12;

/// A pure fold over closed candles and execution feedback.
pub trait Strategy {
    type Params;
    /// State must round-trip through canonical JSON. Encode values whose exact
    /// representation matters (such as signed zero) explicitly.
    type State: Serialize + DeserializeOwned;

    fn descriptor(&self) -> &StrategyDescriptor;
    fn init(&self, params: &Self::Params) -> Result<Self::State, StrategyError>;
    fn step(
        &self,
        state: &Self::State,
        input: &StepInput,
        params: &Self::Params,
    ) -> Result<(Self::State, Decision), StrategyError>;
}

/// Durable storage for one execution owner. Loading pins the activation on
/// first use and must reject a different activation record for the same ID.
pub trait CheckpointStore {
    fn load(
        &self,
        activation: &StrategyActivation,
    ) -> impl Future<Output = Result<Vec<StrategyCheckpoint>, StrategyError>> + Send;

    fn save(
        &self,
        activation: &StrategyActivation,
        checkpoint: &StrategyCheckpoint,
    ) -> impl Future<Output = Result<(), StrategyError>> + Send;
}

pub struct StepOutcome {
    pub decision: Decision,
    /// The caller includes these with execution rejections in the next StepInput.
    pub rejections: Vec<ActionRejection>,
    /// Available for trace recording once the checkpoint has been persisted.
    pub checkpoint: Option<StrategyCheckpoint>,
}

pub struct StepRuntime<S: Strategy, C> {
    strategy: S,
    params: S::Params,
    store: C,
    activation: StrategyActivation,
    plan: CandlePlan,
    state: S::State,
    last_open: Option<Timestamp>,
    missing_history: bool,
}

enum Recovery {
    Through(Option<Timestamp>),
    BeforeLiveStep(Timestamp),
}

impl<S: Strategy, C: CheckpointStore> StepRuntime<S, C> {
    /// Restore through the last already processed primary candle, inclusive.
    /// The history reader supplies the original inputs, including execution
    /// context and rejections. Recovery folds state without emitting actions.
    pub async fn restore(
        strategy: S,
        params: S::Params,
        store: C,
        activation: StrategyActivation,
        through: Option<Timestamp>,
        mut history: impl FnMut(Timestamp) -> Option<StepInput>,
    ) -> Result<Self, StrategyError> {
        Self::restore_with_history(strategy, params, store, activation, through, |open| {
            Ok(history(open))
        })
        .await
    }

    pub async fn restore_with_history(
        strategy: S,
        params: S::Params,
        store: C,
        activation: StrategyActivation,
        through: Option<Timestamp>,
        history: impl FnMut(Timestamp) -> Result<Option<StepInput>, StrategyError>,
    ) -> Result<Self, StrategyError> {
        Self::recover(
            strategy,
            params,
            store,
            activation,
            Recovery::Through(through),
            history,
        )
        .await
    }

    /// Live feeds can redeliver the latest candle after restart. Never rewind
    /// past a verified checkpoint to dispatch the same decision again.
    pub async fn resume_before(
        strategy: S,
        params: S::Params,
        store: C,
        activation: StrategyActivation,
        open: Timestamp,
        history: impl FnMut(Timestamp) -> Result<Option<StepInput>, StrategyError>,
    ) -> Result<Option<Self>, StrategyError> {
        let runtime = Self::recover(
            strategy,
            params,
            store,
            activation,
            Recovery::BeforeLiveStep(open),
            history,
        )
        .await?;
        Ok((runtime.last_open.is_none_or(|last| last.0 < open.0)).then_some(runtime))
    }

    async fn recover(
        strategy: S,
        params: S::Params,
        store: C,
        activation: StrategyActivation,
        recovery: Recovery,
        mut history: impl FnMut(Timestamp) -> Result<Option<StepInput>, StrategyError>,
    ) -> Result<Self, StrategyError> {
        let plan = CandlePlan::from_activation(strategy.descriptor(), &activation)?;
        let through = match recovery {
            Recovery::Through(through) => through,
            Recovery::BeforeLiveStep(open) => {
                plan.validate_open(open)?;
                open.0
                    .checked_sub(plan.primary_duration)
                    .filter(|time| *time >= plan.primary_anchor.0)
                    .map(Timestamp)
            }
        };
        if let Some(through) = through {
            plan.validate_open(through)?;
        }
        let mut checkpoints = store.load(&activation).await?;
        checkpoints.sort_by_key(|checkpoint| std::cmp::Reverse(checkpoint.candle_open.0));
        let restored = checkpoints.into_iter().find_map(|checkpoint| {
            if matches!(recovery, Recovery::Through(_))
                && through.is_none_or(|end| checkpoint.candle_open.0 > end.0)
            {
                return None;
            }
            restore_state(&activation, &plan, &checkpoint)
                .map(|state| (checkpoint.candle_open, state))
        });
        let (last_open, state) = match restored {
            Some((open, state)) => (Some(open), state),
            None => (None, strategy.init(&params)?),
        };
        let mut runtime = Self {
            strategy,
            params,
            store,
            activation,
            plan,
            state,
            last_open,
            missing_history: false,
        };
        if let Some(through) = through {
            while runtime.last_open.is_none_or(|last| last.0 < through.0) {
                let open = runtime.next_open()?;
                let Some(input) = history(open)? else {
                    runtime.missing_history = true;
                    break;
                };
                if !runtime.plan.validate_input(open, &input)? {
                    runtime.missing_history = true;
                    break;
                }
                (runtime.state, _) =
                    runtime
                        .strategy
                        .step(&runtime.state, &input, &runtime.params)?;
                runtime.last_open = Some(open);
            }
        }
        Ok(runtime)
    }

    /// Readiness of the history fold. Strategy-specific readiness is carried
    /// by each step's decision.
    pub fn history_readiness(&self) -> Readiness {
        if self.missing_history {
            not_ready("missing_strategy_history")
        } else if self
            .last_open
            .is_none_or(|open| open.0 < self.activation.activation_open.0)
        {
            not_ready("strategy_warmup")
        } else {
            Readiness::Ready
        }
    }

    pub fn activation(&self) -> &StrategyActivation {
        &self.activation
    }

    /// The execution caller handles risk and protection independently, and
    /// dispatches the returned actions through those paths. On a failed write
    /// the in-memory state stays on the preceding candle so the step can retry.
    pub async fn step(&mut self, input: &StepInput) -> Result<StepOutcome, StrategyError> {
        if self.missing_history {
            return Ok(blocked(self.history_readiness()));
        }
        let open = self.next_open()?;
        if !self.plan.validate_input(open, input)? {
            return Ok(blocked(not_ready("missing_strategy_history")));
        }
        let (state, mut decision) = self.strategy.step(&self.state, input, &self.params)?;
        if open.0 < self.activation.activation_open.0 {
            decision = Decision {
                actions: Vec::new(),
                readiness: not_ready("strategy_warmup"),
                ..decision
            };
        }
        let rejections = actions::validate(&mut decision, input);
        let steps = self.plan.steps_through(open)?;
        let checkpoint =
            if !decision.actions.is_empty() || steps.is_multiple_of(CHECKPOINT_INTERVAL) {
                let checkpoint = make_checkpoint(&self.activation, &self.plan, open, &state)?;
                self.store.save(&self.activation, &checkpoint).await?;
                Some(checkpoint)
            } else {
                None
            };
        self.last_open = Some(open);
        self.state = state;
        Ok(StepOutcome {
            decision,
            rejections,
            checkpoint,
        })
    }

    pub async fn shutdown(&self) -> Result<Option<StrategyCheckpoint>, StrategyError> {
        let Some(checkpoint) = self.current_checkpoint()? else {
            return Ok(None);
        };
        self.store.save(&self.activation, &checkpoint).await?;
        Ok(Some(checkpoint))
    }

    /// Capture the current fold for an in-process restart without writing the
    /// durable store outside its checkpoint cadence.
    pub fn current_checkpoint(&self) -> Result<Option<StrategyCheckpoint>, StrategyError> {
        self.last_open
            .filter(|_| !self.missing_history)
            .map(|open| make_checkpoint(&self.activation, &self.plan, open, &self.state))
            .transpose()
    }

    fn next_open(&self) -> Result<Timestamp, StrategyError> {
        self.last_open.map_or(Ok(self.plan.primary_anchor), |open| {
            open.0
                .checked_add(self.plan.primary_duration)
                .map(Timestamp)
                .ok_or_else(|| StrategyError::new("primary candle time overflow"))
        })
    }
}

fn not_ready(reason: &str) -> Readiness {
    Readiness::NotReady {
        reason: reason.into(),
    }
}

fn blocked(readiness: Readiness) -> StepOutcome {
    StepOutcome {
        rejections: Vec::new(),
        decision: Decision {
            actions: Vec::new(),
            diagnostics: Default::default(),
            readiness,
        },
        checkpoint: None,
    }
}

fn canonical(state: &impl Serialize) -> Result<String, StrategyError> {
    serde_json_canonicalizer::to_string(state)
        .map_err(|error| StrategyError::new(format!("encode strategy state: {error}")))
}

fn make_checkpoint(
    activation: &StrategyActivation,
    plan: &CandlePlan,
    open: Timestamp,
    state: &impl Serialize,
) -> Result<StrategyCheckpoint, StrategyError> {
    let canonical_state = canonical(state)?;
    Ok(StrategyCheckpoint {
        candle_id: plan.primary_id(open),
        candle_open: open,
        engine_version: activation.identity.engine_version.clone(),
        state_hash: format!("{:x}", Sha256::digest(canonical_state.as_bytes())),
        canonical_state,
    })
}

fn restore_state<S: Serialize + DeserializeOwned>(
    activation: &StrategyActivation,
    plan: &CandlePlan,
    checkpoint: &StrategyCheckpoint,
) -> Option<S> {
    if checkpoint.engine_version != activation.identity.engine_version
        || plan.validate_open(checkpoint.candle_open).is_err()
        || checkpoint.candle_id != plan.primary_id(checkpoint.candle_open)
        || checkpoint.state_hash
            != format!(
                "{:x}",
                Sha256::digest(checkpoint.canonical_state.as_bytes())
            )
    {
        return None;
    }
    let state: S = serde_json::from_str(&checkpoint.canonical_state).ok()?;
    (canonical(&state).ok()? == checkpoint.canonical_state).then_some(state)
}
