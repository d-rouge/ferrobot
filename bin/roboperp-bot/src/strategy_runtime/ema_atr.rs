use std::collections::BTreeMap;
use std::sync::Mutex;

use domain::strategy::{
    Action, Readiness, StepInput, StopSpec, StrategyActivation, StrategyAnchor, StrategyCandle,
    StrategyCheckpoint, StrategyIdentity, TargetSpec, STRATEGY_CHECKPOINT_RETENTION,
};
use domain::trace::{CursorId, Direction, MarketId, Timeframe};
use domain::Timestamp;
use risk_engine::{Direction as RiskDirection, RiskSignal, StopLoss, TakeProfit};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use strategies::ema_atr::{EmaAtrBlock, EmaAtrState, MISSING_WARMUP};
use strategies::runtime::{strategy_anchor, CheckpointStore, StepRuntime, Strategy};
use strategies::{descriptor_hash, Candle, EmaAtrPullback, StrategyError, STRATEGY_ID};

use super::{storage_error, MongoStrategyCheckpoints};
use crate::qualification::Clock;

pub const ENGINE_VERSION: &str = "ema-atr-step/v1";

pub fn ema_content_hash() -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{STRATEGY_ID}/ema-v1/atr-v1/window-v1"))
    )
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StrategyExecutionSettings {
    pub stop_atr_multiple: f64,
    pub target_r_multiple: Option<f64>,
    pub entry_history_bars: usize,
    pub trend_history_bars: usize,
}

impl Default for StrategyExecutionSettings {
    fn default() -> Self {
        Self {
            stop_atr_multiple: 1.0,
            target_r_multiple: None,
            entry_history_bars: 500,
            trend_history_bars: 500,
        }
    }
}

impl StrategyExecutionSettings {
    pub fn validate_for(self, strategy: &EmaAtrPullback) -> Result<Self, String> {
        self.validate()?;
        let (entry, trend) = strategy.minimum_history();
        if self.entry_history_bars < entry || self.trend_history_bars < trend {
            return Err(format!(
                "EMA/ATR requires at least {entry} entry bars and {trend} trend bars"
            ));
        }
        Ok(self)
    }

    pub fn validate(self) -> Result<Self, String> {
        if !self.stop_atr_multiple.is_finite()
            || self.stop_atr_multiple <= 0.0
            || self
                .target_r_multiple
                .is_some_and(|ratio| !ratio.is_finite() || ratio <= 0.0)
            || !(1..=500).contains(&self.entry_history_bars)
            || !(1..=500).contains(&self.trend_history_bars)
        {
            return Err("invalid strategy execution settings".into());
        }
        Ok(self)
    }
}

pub trait EmaAtrCheckpointStore: CheckpointStore {
    fn find_activation(
        &self,
        id: &str,
    ) -> impl std::future::Future<Output = Result<Option<StrategyActivation>, StrategyError>> + Send;
}

impl<T: Clock + Sync> EmaAtrCheckpointStore for MongoStrategyCheckpoints<'_, T> {
    async fn find_activation(&self, id: &str) -> Result<Option<StrategyActivation>, StrategyError> {
        self.store
            .strategy_activation(self.lease_id, id)
            .await
            .map_err(storage_error)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LocalStrategyState(BTreeMap<String, LocalActivation>);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LocalActivation {
    activation: StrategyActivation,
    checkpoints: Vec<StrategyCheckpoint>,
}

/// Paper persists this store in its existing atomic state file. Replay uses it
/// only for the lifetime of a fixture.
#[derive(Default)]
pub struct LocalCheckpoints(Mutex<LocalStrategyState>);

impl LocalCheckpoints {
    pub fn from_snapshot(state: LocalStrategyState) -> Self {
        Self(Mutex::new(state))
    }

    pub fn snapshot(&self) -> Result<LocalStrategyState, StrategyError> {
        Ok(self.lock()?.clone())
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, LocalStrategyState>, StrategyError> {
        self.0
            .lock()
            .map_err(|_| StrategyError::new("local strategy checkpoint lock poisoned"))
    }
}

impl CheckpointStore for LocalCheckpoints {
    async fn load(
        &self,
        activation: &StrategyActivation,
    ) -> Result<Vec<StrategyCheckpoint>, StrategyError> {
        let mut state = self.lock()?;
        let current = state
            .0
            .entry(activation.activation_id.clone())
            .or_insert_with(|| LocalActivation {
                activation: activation.clone(),
                checkpoints: Vec::new(),
            });
        let mut pinned = current.activation.clone();
        pinned
            .identity
            .engine_version
            .clone_from(&activation.identity.engine_version);
        if &pinned != activation {
            return Err(StrategyError::new(
                "strategy activation settings differ from the pinned record",
            ));
        }
        Ok(current.checkpoints.clone())
    }

    async fn save(
        &self,
        activation: &StrategyActivation,
        checkpoint: &StrategyCheckpoint,
    ) -> Result<(), StrategyError> {
        let mut state = self.lock()?;
        let current = state
            .0
            .get_mut(&activation.activation_id)
            .ok_or_else(|| StrategyError::new("strategy activation changed before checkpoint"))?;
        current
            .checkpoints
            .retain(|record| record.candle_id != checkpoint.candle_id);
        current.checkpoints.push(checkpoint.clone());
        current
            .checkpoints
            .sort_by_key(|record| std::cmp::Reverse(record.candle_open.0));
        current.checkpoints.truncate(STRATEGY_CHECKPOINT_RETENTION);
        Ok(())
    }
}

impl EmaAtrCheckpointStore for LocalCheckpoints {
    async fn find_activation(&self, id: &str) -> Result<Option<StrategyActivation>, StrategyError> {
        Ok(self.lock()?.0.get(id).map(|local| local.activation.clone()))
    }
}

/// Most recent in-process fold, including candles between durable checkpoints.
#[derive(Default)]
pub struct EmaAtrCache {
    latest: Option<(StrategyActivation, StrategyCheckpoint)>,
    audit: Option<crate::recorder::Recorder>,
}

impl EmaAtrCache {
    pub fn set_audit(&mut self, recorder: Option<crate::recorder::Recorder>) {
        self.audit = recorder;
    }

    pub(crate) fn snapshot(&self) -> Option<(StrategyActivation, StrategyCheckpoint)> {
        self.latest.clone()
    }

    pub async fn shutdown(&self, store: &impl CheckpointStore) -> Result<(), StrategyError> {
        if let Some((activation, checkpoint)) = &self.latest {
            store.save(activation, checkpoint).await?;
        }
        Ok(())
    }
}

struct CachedStore<'a, S> {
    store: &'a S,
    previous: Option<&'a StrategyCheckpoint>,
}

impl<S: CheckpointStore + Sync> CheckpointStore for CachedStore<'_, S> {
    async fn load(
        &self,
        activation: &StrategyActivation,
    ) -> Result<Vec<StrategyCheckpoint>, StrategyError> {
        match self.previous {
            Some(previous) => Ok(vec![previous.clone()]),
            None => self.store.load(activation).await,
        }
    }

    async fn save(
        &self,
        activation: &StrategyActivation,
        checkpoint: &StrategyCheckpoint,
    ) -> Result<(), StrategyError> {
        self.store.save(activation, checkpoint).await
    }
}

pub struct EmaAtrEvaluation {
    pub readiness: Readiness,
    pub signal: Option<RiskSignal>,
}

fn not_ready(reason: &str) -> EmaAtrEvaluation {
    EmaAtrEvaluation {
        readiness: Readiness::NotReady {
            reason: reason.into(),
        },
        signal: None,
    }
}

/// Evaluate the newest closed candle. Historical candles build strategy state
/// without emitting entries. Candle windows must be sorted oldest first.
pub async fn evaluate_ema_atr(
    strategy: &EmaAtrPullback,
    execution: StrategyExecutionSettings,
    trend: &[Candle],
    entry: &[Candle],
    now: i64,
    store: &(impl EmaAtrCheckpointStore + Sync),
    cache: &mut EmaAtrCache,
) -> Result<EmaAtrEvaluation, StrategyError> {
    let execution = execution
        .validate_for(strategy)
        .map_err(StrategyError::new)?;
    let entry = closed_before(entry, now, strategy.entry_duration_ms());
    let Some(current) = entry.last() else {
        return Ok(not_ready("missing_strategy_history"));
    };
    strategy.validate_history(&[], std::slice::from_ref(current), now)?;
    let trend = closed_before(trend, current.close_time, strategy.trend_duration_ms());
    if now - current.close_time >= strategy.entry_duration_ms() {
        return Err(StrategyError::new(
            "Strategy candles are not synchronized or are stale",
        ));
    }
    let id = configuration_hash(strategy, execution)?;
    let cached = cache
        .latest
        .as_ref()
        .filter(|(activation, _)| activation.activation_id == id);
    let known = match cached {
        Some((activation, _)) => Some(activation.clone()),
        None => store.find_activation(&id).await?,
    };
    let history = History::new(strategy, entry, trend);
    let (activation, block) = match known {
        Some(mut activation) => {
            activation.identity.engine_version = ENGINE_VERSION.into();
            let anchor = cursor_open(&activation.identity.anchor.primary)?;
            let bars = (activation.activation_open.0.checked_sub(anchor.0))
                .and_then(|duration| {
                    u32::try_from(duration / strategy.entry_duration_ms() as u64).ok()
                })
                .ok_or_else(|| StrategyError::new("invalid EMA/ATR activation history"))?;
            (activation, block(strategy, execution, bars)?)
        }
        None => {
            strategy.validate_history(
                tail(trend, execution.trend_history_bars),
                tail(entry, execution.entry_history_bars),
                now,
            )?;
            let (min_entry, min_trend) = strategy.minimum_history();
            if entry.len() < min_entry || trend.len() < min_trend {
                return Ok(not_ready(MISSING_WARMUP));
            }
            if trend.last().is_none_or(|bar| {
                current.close_time - bar.close_time >= strategy.trend_duration_ms()
            }) {
                return Ok(not_ready("missing_strategy_history"));
            }
            let Some((activation, block)) = history.activate(&id, execution, current)? else {
                return Ok(not_ready("missing_strategy_history"));
            };
            (activation, block)
        }
    };
    let current_open = timestamp(current.open_time)?;
    if current_open.0 < activation.activation_open.0 {
        return Ok(not_ready("before_strategy_activation"));
    }
    let anchor = cursor_open(&activation.identity.anchor.primary)?;
    let seed = history.seed(&activation, anchor);
    let store = CachedStore {
        store,
        previous: cached.map(|(_, checkpoint)| checkpoint),
    };
    let observed = crate::recorder::Observed::new(
        block,
        cache.audit.as_ref(),
        &activation,
        || configuration(strategy, execution),
        Some(current_open),
        now,
    );
    let mut runtime = match StepRuntime::resume_before(
        observed,
        seed,
        store,
        activation.clone(),
        current_open,
        |open| history.input(anchor, open),
    )
    .await
    {
        Ok(Some(runtime)) => runtime,
        Ok(None) => return Ok(not_ready("strategy_candle_already_processed")),
        Err(error) if error.0 == MISSING_WARMUP => return Ok(not_ready(MISSING_WARMUP)),
        Err(error) => return Err(error),
    };
    let Some(input) = history.input(anchor, current_open)? else {
        return Ok(not_ready("missing_strategy_history"));
    };
    let outcome = runtime.step(&input).await?;
    if !matches!(
        outcome.decision.actions.as_slice(),
        [] | [Action::Enter {
            execution: domain::strategy::EntryExecution::ProtectedIoc,
            ..
        }]
    ) {
        return Err(StrategyError::new("unsupported EMA/ATR execution action"));
    }
    let checkpoint = match outcome.checkpoint {
        Some(checkpoint) => Some(checkpoint),
        None => runtime.current_checkpoint()?,
    };
    if let Some(checkpoint) = checkpoint {
        cache.latest = Some((activation, checkpoint));
    }
    Ok(entry_evaluation(
        outcome.decision,
        strategy.market(),
        current,
        strategy.entry_duration_ms(),
    ))
}

pub(crate) fn entry_evaluation(
    decision: domain::strategy::Decision,
    market: &str,
    current: &Candle,
    interval: i64,
) -> EmaAtrEvaluation {
    let readiness = decision.readiness;
    let signal = {
        let atr = decision.diagnostics.indicators.get("atr").copied();
        decision.actions.into_iter().find_map(|action| {
            let Action::Enter {
                direction,
                signal_id,
                stop,
                target_policy,
                ..
            } = action
            else {
                return None;
            };
            Some(RiskSignal {
                id: signal_id,
                market: market.into(),
                direction: match direction {
                    Direction::Long => RiskDirection::Long,
                    Direction::Short => RiskDirection::Short,
                },
                candle_open_time: current.open_time,
                candle_close_time: current.close_time,
                entry_interval_ms: interval,
                atr,
                stop_loss: match stop {
                    StopSpec::Distance(value) => StopLoss::Distance(value),
                    StopSpec::Price(value) => StopLoss::Price(value),
                },
                take_profit: target_policy.map(|target| match target {
                    TargetSpec::RiskMultiple(value) => TakeProfit::RiskMultiple(value),
                    TargetSpec::Price(value) => TakeProfit::Price(value),
                }),
            })
        })
    };
    EmaAtrEvaluation { readiness, signal }
}

fn closed_before(series: &[Candle], cutoff: i64, interval: i64) -> &[Candle] {
    let last_open = cutoff.saturating_sub(interval);
    series
        .get(..series.partition_point(|candle| candle.open_time <= last_open))
        .unwrap_or_default()
}

fn tail(series: &[Candle], limit: usize) -> &[Candle] {
    series
        .get(series.len().saturating_sub(limit)..)
        .unwrap_or_default()
}

pub(crate) fn configuration_hash(
    strategy: &EmaAtrPullback,
    settings: StrategyExecutionSettings,
) -> Result<String, StrategyError> {
    let value = configuration(strategy, settings);
    let bytes = serde_json_canonicalizer::to_vec(&value)
        .map_err(|error| StrategyError::new(format!("encode EMA/ATR settings: {error}")))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn configuration(
    strategy: &EmaAtrPullback,
    settings: StrategyExecutionSettings,
) -> serde_json::Value {
    serde_json::json!({
        "market": strategy.market(), "entry_ms": strategy.entry_duration_ms(),
        "trend_ms": strategy.trend_duration_ms(), "periods": strategy.parameters(), "execution": settings
    })
}

fn block(
    strategy: &EmaAtrPullback,
    settings: StrategyExecutionSettings,
    bars: u32,
) -> Result<EmaAtrBlock, StrategyError> {
    EmaAtrBlock::new(
        strategy.clone(),
        bars,
        settings.entry_history_bars,
        settings.trend_history_bars,
        settings.stop_atr_multiple,
        settings.target_r_multiple,
    )
}

struct History<'a> {
    strategy: &'a EmaAtrPullback,
    entry: &'a [Candle],
    trend: &'a [Candle],
    entry_frame: Timeframe,
    trend_frame: Timeframe,
}

impl<'a> History<'a> {
    fn new(strategy: &'a EmaAtrPullback, entry: &'a [Candle], trend: &'a [Candle]) -> Self {
        let timeframe = |duration| Timeframe(format!("{}m", duration / 60_000));
        Self {
            strategy,
            entry,
            trend,
            entry_frame: timeframe(strategy.entry_duration_ms()),
            trend_frame: timeframe(strategy.trend_duration_ms()),
        }
    }

    fn activate(
        &self,
        id: &str,
        settings: StrategyExecutionSettings,
        current: &Candle,
    ) -> Result<Option<(StrategyActivation, EmaAtrBlock)>, StrategyError> {
        let first =
            |series: &[Candle], limit| series.get(series.len().saturating_sub(limit)).copied();
        let (Some(first_entry), Some(first_trend)) = (
            first(self.entry, settings.entry_history_bars),
            first(self.trend, settings.trend_history_bars),
        ) else {
            return Ok(None);
        };
        let open = first_entry.open_time.max(first_trend.close_time);
        if open > current.open_time {
            return Ok(None);
        }
        let bars = u32::try_from((current.open_time - open) / self.strategy.entry_duration_ms())
            .map_err(|_| StrategyError::new("EMA/ATR history length overflow"))?;
        let block = block(self.strategy, settings, bars)?;
        let activation_open = timestamp(current.open_time)?;
        let market = MarketId(self.strategy.market().into());
        let anchor = strategy_anchor(block.descriptor(), &market, activation_open)?;
        Ok(Some((
            StrategyActivation {
                activation_id: id.into(),
                activation_open,
                identity: StrategyIdentity {
                    strategy_id: block.descriptor().strategy_id.clone(),
                    content_hash: ema_content_hash(),
                    parameter_hash: id.into(),
                    descriptor_hash: descriptor_hash(),
                    engine_version: ENGINE_VERSION.into(),
                    anchor,
                },
                warmup_start: Some(StrategyAnchor {
                    primary: self.id(&self.entry_frame, first_entry.open_time),
                    secondary: BTreeMap::from([(
                        self.trend_frame.clone(),
                        self.id(&self.trend_frame, first_trend.open_time),
                    )]),
                }),
            },
            block,
        )))
    }

    fn seed(
        &self,
        activation: &StrategyActivation,
        anchor: Timestamp,
    ) -> Result<Option<EmaAtrState>, StrategyError> {
        let warmup = activation
            .warmup_start
            .as_ref()
            .ok_or_else(|| StrategyError::new("missing pinned EMA/ATR seed range"))?;
        let trend_start = warmup
            .secondary
            .get(&self.trend_frame)
            .ok_or_else(|| StrategyError::new("missing pinned EMA/ATR trend range"))?;
        let trend_anchor = activation
            .identity
            .anchor
            .secondary
            .get(&self.trend_frame)
            .ok_or_else(|| StrategyError::new("missing EMA/ATR trend anchor"))?;
        let entry = seed_window(
            self.entry,
            cursor_open(&warmup.primary)?,
            anchor,
            self.strategy.entry_duration_ms(),
        )?;
        let trend = seed_window(
            self.trend,
            cursor_open(trend_start)?,
            cursor_open(trend_anchor)?,
            self.strategy.trend_duration_ms(),
        )?;
        let Some((entry, trend)) = entry.zip(trend) else {
            return Ok(None);
        };
        let now =
            i64::try_from(anchor.0).map_err(|_| StrategyError::new("anchor time overflow"))?;
        self.strategy.validate_history(trend, entry, now)?;
        Ok(Some(EmaAtrState::warmup(entry, trend)))
    }

    fn input(
        &self,
        anchor: Timestamp,
        open: Timestamp,
    ) -> Result<Option<StepInput>, StrategyError> {
        let open =
            i64::try_from(open.0).map_err(|_| StrategyError::new("candle timestamp overflow"))?;
        let Ok(index) = self
            .entry
            .binary_search_by_key(&open, |candle| candle.open_time)
        else {
            return Ok(None);
        };
        let Some(candle) = self.entry.get(index) else {
            return Ok(None);
        };
        let interval = self.strategy.trend_duration_ms();
        let lower = if candle.open_time as u64 == anchor.0 {
            (open - open.rem_euclid(interval))
                .checked_sub(interval)
                .ok_or_else(|| StrategyError::new("trend anchor overflow"))?
        } else {
            open - open.rem_euclid(interval)
        };
        let start = self.trend.partition_point(|trend| trend.open_time < lower);
        let end = self
            .trend
            .partition_point(|trend| trend.close_time <= candle.close_time);
        let secondary = self
            .trend
            .get(start..end)
            .unwrap_or_default()
            .iter()
            .map(|candle| self.convert(&self.trend_frame, candle))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(StepInput {
            candle: self.convert(&self.entry_frame, candle)?,
            secondary: BTreeMap::from([(self.trend_frame.clone(), secondary)]),
            trade: None,
            pending_entry: None,
            recent: Default::default(),
            rejections: Vec::new(),
        }))
    }

    fn id(&self, frame: &Timeframe, open: i64) -> CursorId {
        CursorId(format!("{}|{}|{open}", self.strategy.market(), frame.0))
    }

    fn convert(&self, frame: &Timeframe, candle: &Candle) -> Result<StrategyCandle, StrategyError> {
        Ok(StrategyCandle {
            id: self.id(frame, candle.open_time),
            open_time: timestamp(candle.open_time)?,
            close_time: timestamp(candle.close_time)?,
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
            volume: candle.volume.unwrap_or(0.0),
        })
    }
}

fn seed_window(
    series: &[Candle],
    first: Timestamp,
    end: Timestamp,
    interval: i64,
) -> Result<Option<&[Candle]>, StrategyError> {
    let first =
        i64::try_from(first.0).map_err(|_| StrategyError::new("seed start time overflow"))?;
    let end = i64::try_from(end.0).map_err(|_| StrategyError::new("seed end time overflow"))?;
    let start_index = series.partition_point(|candle| candle.open_time < first);
    let end_index = series.partition_point(|candle| candle.open_time < end);
    let count = usize::try_from((end - first) / interval)
        .map_err(|_| StrategyError::new("invalid seed range"))?;
    Ok(series
        .get(start_index..end_index)
        .filter(|seed| seed.len() == count))
}

fn timestamp(value: i64) -> Result<Timestamp, StrategyError> {
    u64::try_from(value)
        .map(Timestamp)
        .map_err(|_| StrategyError::new("invalid candle timestamp"))
}

fn cursor_open(cursor: &CursorId) -> Result<Timestamp, StrategyError> {
    cursor
        .0
        .rsplit_once('|')
        .and_then(|(_, open)| open.parse().ok())
        .map(Timestamp)
        .ok_or_else(|| StrategyError::new("invalid EMA/ATR candle cursor"))
}
