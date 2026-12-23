use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use domain::strategy::{
    Action, Decision, Readiness, StepInput, StrategyActivation, StrategyCandle, StrategyCheckpoint,
    StrategyDescriptor, StrategyIdentity,
};
use domain::trace::{CursorId, MarketId, StrategyId, Timeframe};
use domain::Timestamp;
use serde::{Deserialize, Serialize};
use strategies::runtime::{strategy_anchor, CheckpointStore, StepRuntime, Strategy};
use strategies::StrategyError;

const MINUTE: u64 = 60_000;
const ANCHOR: u64 = 18;

struct Fold {
    descriptor: StrategyDescriptor,
    actions: Vec<Action>,
}

#[derive(Default, Deserialize, Serialize)]
struct State {
    steps: u64,
    secondary: Vec<CursorId>,
}

impl Strategy for Fold {
    type Params = ();
    type State = State;

    fn descriptor(&self) -> &StrategyDescriptor {
        &self.descriptor
    }

    fn init(&self, _: &()) -> Result<State, StrategyError> {
        Ok(State::default())
    }

    fn step(
        &self,
        state: &State,
        input: &StepInput,
        _: &(),
    ) -> Result<(State, Decision), StrategyError> {
        let mut secondary = state.secondary.clone();
        secondary.extend(
            input
                .secondary
                .values()
                .flatten()
                .map(|candle| candle.id.clone()),
        );
        let steps = state.steps + 1;
        let actions = if !self.actions.is_empty() {
            self.actions.clone()
        } else if input.candle.open_time == Timestamp(23 * MINUTE) {
            vec![Action::Exit {
                reason: "test".into(),
            }]
        } else {
            Vec::new()
        };
        Ok((
            State { steps, secondary },
            Decision {
                actions,
                diagnostics: Default::default(),
                readiness: Readiness::Ready,
            },
        ))
    }
}

#[derive(Default)]
struct MemoryStore {
    checkpoints: Mutex<Vec<StrategyCheckpoint>>,
    fail_write: AtomicBool,
}

impl CheckpointStore for &MemoryStore {
    async fn load(&self, _: &StrategyActivation) -> Result<Vec<StrategyCheckpoint>, StrategyError> {
        Ok(self.checkpoints.lock().expect("checkpoint lock").clone())
    }

    async fn save(
        &self,
        _: &StrategyActivation,
        checkpoint: &StrategyCheckpoint,
    ) -> Result<(), StrategyError> {
        if self.fail_write.load(Ordering::Relaxed) {
            return Err(StrategyError::new("write failed"));
        }
        let mut checkpoints = self.checkpoints.lock().expect("checkpoint lock");
        checkpoints.retain(|stored| stored.candle_id != checkpoint.candle_id);
        checkpoints.push(checkpoint.clone());
        Ok(())
    }
}

fn settings() -> (Fold, StrategyActivation) {
    let descriptor = StrategyDescriptor {
        strategy_id: StrategyId("fold".into()),
        primary: Timeframe("1m".into()),
        secondary: vec![Timeframe("5m".into())],
        history_bars: 2,
        max_lookback: 2,
        indicators: BTreeMap::new(),
        primitives: BTreeMap::new(),
        capabilities: Default::default(),
        parameters: serde_json::Value::Null,
        regime_change_policy: None,
    };
    let activation_open = Timestamp(20 * MINUTE);
    let anchor = strategy_anchor(&descriptor, &MarketId("BTC".into()), activation_open)
        .expect("compute anchor");
    let activation = StrategyActivation {
        activation_id: "fold-run".into(),
        activation_open,
        warmup_start: None,
        identity: StrategyIdentity {
            strategy_id: descriptor.strategy_id.clone(),
            content_hash: "content".into(),
            parameter_hash: "parameters".into(),
            descriptor_hash: "descriptor".into(),
            engine_version: "1".into(),
            anchor,
        },
    };
    (
        Fold {
            descriptor,
            actions: Vec::new(),
        },
        activation,
    )
}

fn candle(timeframe: &str, minute: u64, duration: u64) -> StrategyCandle {
    StrategyCandle {
        id: CursorId(format!("BTC|{timeframe}|{}", minute * MINUTE)),
        open_time: Timestamp(minute * MINUTE),
        close_time: Timestamp((minute + duration) * MINUTE),
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: 100.5,
        volume: 0.0,
    }
}

fn input(minute: u64) -> StepInput {
    let mut secondary = BTreeMap::new();
    if minute == ANCHOR {
        secondary.insert(Timeframe("5m".into()), vec![candle("5m", 10, 5)]);
    } else if (minute + 1).is_multiple_of(5) {
        secondary.insert(
            Timeframe("5m".into()),
            vec![candle("5m", minute + 1 - 5, 5)],
        );
    }
    StepInput {
        candle: candle("1m", minute, 1),
        secondary,
        trade: None,
        pending_entry: None,
        recent: Default::default(),
        rejections: Vec::new(),
    }
}

#[tokio::test]
async fn checkpoints_on_action_period_and_shutdown_restore_the_same_state() {
    let (strategy, activation) = settings();
    assert_eq!(
        activation.identity.anchor.primary,
        candle("1m", ANCHOR, 1).id
    );
    assert_eq!(
        activation
            .identity
            .anchor
            .secondary
            .get(&Timeframe("5m".into())),
        Some(&candle("5m", 10, 5).id)
    );
    let store = MemoryStore::default();
    let mut runtime =
        StepRuntime::restore(strategy, (), &store, activation.clone(), None, |_| None)
            .await
            .expect("restore strategy runtime");
    for minute in ANCHOR..=30 {
        let outcome = runtime.step(&input(minute)).await.expect("step succeeds");
        assert_eq!(
            outcome.checkpoint.is_some(),
            minute == 23 || minute == ANCHOR + 11
        );
        assert_eq!(outcome.decision.readiness == Readiness::Ready, minute >= 20);
    }
    let previous = runtime
        .shutdown()
        .await
        .expect("save final state")
        .expect("final checkpoint");
    runtime.step(&input(31)).await.expect("step succeeds");
    let expected = runtime
        .shutdown()
        .await
        .expect("save final state")
        .expect("final checkpoint");

    let (strategy, _) = settings();
    let mut history_reads = 0;
    let mut restarted = StepRuntime::restore(
        strategy,
        (),
        &store,
        activation,
        Some(previous.candle_open),
        |_| {
            history_reads += 1;
            None
        },
    )
    .await
    .expect("restore strategy runtime");
    assert_eq!(history_reads, 0);
    restarted.step(&input(31)).await.expect("step succeeds");
    assert_eq!(
        restarted
            .shutdown()
            .await
            .expect("save final state")
            .expect("final checkpoint"),
        expected
    );
}

#[tokio::test]
async fn corrupt_and_incompatible_checkpoints_fall_back_to_valid_state_then_anchor() {
    let (strategy, activation) = settings();
    let store = MemoryStore::default();
    let mut runtime =
        StepRuntime::restore(strategy, (), &store, activation.clone(), None, |_| None)
            .await
            .expect("restore strategy runtime");
    for minute in ANCHOR..=30 {
        runtime.step(&input(minute)).await.expect("step succeeds");
    }
    let expected = runtime
        .shutdown()
        .await
        .expect("save final state")
        .expect("final checkpoint");
    {
        let mut checkpoints = store.checkpoints.lock().expect("checkpoint lock");
        checkpoints
            .last_mut()
            .expect("latest checkpoint")
            .state_hash = "corrupt".into();
        checkpoints
            .iter_mut()
            .find(|row| row.candle_open == Timestamp(29 * MINUTE))
            .expect("periodic checkpoint")
            .engine_version = "old".into();
    }

    let (strategy, _) = settings();
    let mut first_read = None;
    let restarted = StepRuntime::restore(
        strategy,
        (),
        &store,
        activation.clone(),
        Some(Timestamp(30 * MINUTE)),
        |open| {
            first_read.get_or_insert(open);
            Some(input(open.0 / MINUTE))
        },
    )
    .await
    .expect("restore strategy runtime");
    assert_eq!(first_read, Some(Timestamp(24 * MINUTE)));
    assert_eq!(
        restarted
            .shutdown()
            .await
            .expect("save final state")
            .expect("final checkpoint"),
        expected
    );

    let (strategy, _) = settings();
    let mut upgraded = activation;
    upgraded.identity.engine_version = "2".into();
    let mut first_read = None;
    let replayed = StepRuntime::restore(
        strategy,
        (),
        &store,
        upgraded,
        Some(Timestamp(30 * MINUTE)),
        |open| {
            first_read.get_or_insert(open);
            Some(input(open.0 / MINUTE))
        },
    )
    .await
    .expect("restore strategy runtime");
    assert_eq!(first_read, Some(Timestamp(ANCHOR * MINUTE)));
    let checkpoint = replayed
        .shutdown()
        .await
        .expect("save final state")
        .expect("final checkpoint");
    assert_eq!(checkpoint.state_hash, expected.state_hash);
    assert_ne!(checkpoint.engine_version, expected.engine_version);
}

#[tokio::test]
async fn missing_history_blocks_steps_and_rejects_reanchoring() {
    let (strategy, mut activation) = settings();
    let store = MemoryStore::default();
    let mut runtime = StepRuntime::restore(
        strategy,
        (),
        &store,
        activation.clone(),
        Some(Timestamp(20 * MINUTE)),
        |open| {
            // The second primary step needs the secondary candle that just closed.
            let mut input = input(open.0 / MINUTE);
            if open == Timestamp(19 * MINUTE) {
                input.secondary.clear();
            }
            Some(input)
        },
    )
    .await
    .expect("restore strategy runtime");
    let outcome = runtime.step(&input(21)).await.expect("step succeeds");
    assert!(matches!(
        outcome.decision.readiness,
        Readiness::NotReady { .. }
    ));
    assert!(outcome.decision.actions.is_empty());
    assert!(runtime.shutdown().await.expect("shutdown").is_none());

    activation.identity.anchor.primary = candle("1m", 19, 1).id;
    let (strategy, _) = settings();
    assert!(
        StepRuntime::restore(strategy, (), &store, activation, None, |_| None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn failed_checkpoint_can_retry_the_same_candle_and_future_secondary_is_rejected() {
    let (strategy, activation) = settings();
    let store = MemoryStore::default();
    let mut runtime = StepRuntime::restore(strategy, (), &store, activation, None, |_| None)
        .await
        .expect("restore strategy runtime");
    let mut future = input(ANCHOR);
    future
        .secondary
        .insert(Timeframe("5m".into()), vec![candle("5m", 15, 5)]);
    assert!(runtime.step(&future).await.is_err());
    for minute in ANCHOR..23 {
        runtime.step(&input(minute)).await.expect("step succeeds");
    }
    store.fail_write.store(true, Ordering::Relaxed);
    assert!(runtime.step(&input(23)).await.is_err());
    store.fail_write.store(false, Ordering::Relaxed);
    let outcome = runtime.step(&input(23)).await.expect("step succeeds");
    assert_eq!(outcome.decision.actions.len(), 1);
    assert_eq!(
        outcome.checkpoint.expect("action checkpoint").candle_open,
        Timestamp(23 * MINUTE)
    );
    assert!(runtime.step(&input(23)).await.is_err());
}

#[tokio::test]
async fn validation_rejects_conflicts_and_orders_independent_actions() {
    use domain::strategy::{ActionKind, ReduceSize, StopSpec, TradeContext};
    use domain::trace::Direction;

    let store = MemoryStore::default();
    let (mut strategy, activation) = settings();
    let cancel = Action::CancelEntry {
        reason: "expired".into(),
    };
    let update = |price| Action::UpdateProtection {
        stop: Some(StopSpec::Price(price)),
        target: None,
        trailing_policy: None,
    };
    let reduce = Action::Reduce {
        size: ReduceSize::Fraction(0.5),
        reason: "partial".into(),
    };
    let exit = Action::Exit {
        reason: "exit".into(),
    };
    let mut current = input(20);
    current.trade = Some(TradeContext {
        trade_id: "trade".into(),
        direction: Direction::Long,
        origin_module: None,
        entry_price: 100.0,
        initial_quantity: domain::Decimal::ONE,
        remaining_quantity: domain::Decimal::ONE,
        current_stop: 95.0,
        current_target: None,
        initial_risk: 5.0,
        favorable_extreme: 101.0,
        adverse_extreme: 99.0,
        partial_exits: vec![],
    });
    strategy.actions = vec![cancel.clone(), update(96.0), reduce, exit];
    let mut runtime = StepRuntime::restore(
        strategy,
        (),
        &store,
        activation,
        Some(Timestamp(19 * MINUTE)),
        |open| Some(input(open.0 / MINUTE)),
    )
    .await
    .expect("restore");
    let result = runtime.step(&current).await.expect("decision");
    assert_eq!(result.decision.actions, vec![update(96.0), cancel.clone()]);
    assert_eq!(
        result
            .rejections
            .iter()
            .map(|r| r.action)
            .collect::<Vec<_>>(),
        [ActionKind::Exit, ActionKind::Reduce]
    );

    let (mut strategy, activation) = settings();
    strategy.actions = vec![cancel.clone(), update(94.0), cancel];
    let mut runtime = StepRuntime::restore(
        strategy,
        (),
        &store,
        activation,
        Some(Timestamp(19 * MINUTE)),
        |open| Some(input(open.0 / MINUTE)),
    )
    .await
    .expect("restore");
    let result = runtime.step(&current).await.expect("decision");
    assert!(result.decision.actions.is_empty());
    assert_eq!(result.rejections.len(), 2);
    assert!(result.checkpoint.is_none());
}
