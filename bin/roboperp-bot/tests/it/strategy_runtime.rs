use std::collections::BTreeMap;

use domain::strategy::{StrategyActivation, StrategyAnchor, StrategyCheckpoint, StrategyIdentity};
use domain::trace::{CursorId, StrategyId, Timeframe};
use domain::Timestamp;
use roboperp_bot::qualification::Clock;
use roboperp_bot::strategy_runtime::MongoStrategyCheckpoints;
use strategies::runtime::CheckpointStore;
use telemetry::MongoStore;

struct FixedClock(i64);

impl Clock for FixedClock {
    fn now_ms(&self) -> i64 {
        self.0
    }
}

#[tokio::test]
#[ignore = "requires an isolated local MongoDB replica set"]
async fn strategy_checkpoint_store_retains_latest_and_fences_takeover() {
    let uri = std::env::var("MONGODB_URI").expect("isolated MongoDB URI");
    let store = MongoStore::connect(&uri).await.unwrap();
    let scope = format!("strategy-checkpoint-test-{}", std::process::id());
    let now = 1_800_000_000_000;
    let first = store
        .acquire_lease(&scope, "first", 10_000, now)
        .await
        .unwrap();
    let old = MongoStrategyCheckpoints {
        store: &store,
        lease_id: &first.lease_id,
        owner: &first.owner,
        epoch: first.epoch,
        clock: &FixedClock(now),
    };
    let activation = StrategyActivation {
        activation_id: "activation".into(),
        activation_open: Timestamp(2_100_000),
        warmup_start: Some(StrategyAnchor {
            primary: CursorId("BTC|5m|0".into()),
            secondary: BTreeMap::from([(Timeframe("15m".into()), CursorId("BTC|15m|0".into()))]),
        }),
        identity: StrategyIdentity {
            strategy_id: StrategyId("strategy".into()),
            content_hash: "content".into(),
            parameter_hash: "parameters".into(),
            descriptor_hash: "descriptor".into(),
            engine_version: "1".into(),
            anchor: StrategyAnchor {
                primary: CursorId("BTC|5m|1800000".into()),
                secondary: BTreeMap::from([(
                    Timeframe("15m".into()),
                    CursorId("BTC|15m|900000".into()),
                )]),
            },
        },
    };
    assert!(old.load(&activation).await.unwrap().is_empty());
    assert_eq!(
        store
            .strategy_activation(&scope, &activation.activation_id)
            .await
            .unwrap(),
        Some(activation.clone())
    );
    let checkpoint = |candle_open| StrategyCheckpoint {
        candle_id: CursorId(format!("BTC|5m|{candle_open}")),
        candle_open: Timestamp(candle_open),
        engine_version: "1".into(),
        state_hash: "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a".into(),
        canonical_state: "{}".into(),
    };
    for open in [600_000, 900_000, 300_000, 0, 900_000, 1_200_000] {
        old.save(&activation, &checkpoint(open)).await.unwrap();
    }
    let expected = vec![
        checkpoint(1_200_000),
        checkpoint(900_000),
        checkpoint(600_000),
    ];
    assert_eq!(old.load(&activation).await.unwrap(), expected);

    let second = store
        .acquire_lease(&scope, "second", 10_000, now + 10_001)
        .await
        .unwrap();
    assert!(old.save(&activation, &checkpoint(1_500_000)).await.is_err());
    let active = MongoStrategyCheckpoints {
        store: &store,
        lease_id: &second.lease_id,
        owner: &second.owner,
        epoch: second.epoch,
        clock: &FixedClock(now + 10_001),
    };
    assert_eq!(active.load(&activation).await.unwrap(), expected);

    let mut changed = activation.clone();
    changed.identity.anchor.primary = CursorId("BTC|5m|300000".into());
    assert!(active.load(&changed).await.is_err());
    changed = activation.clone();
    changed.identity.engine_version = "2".into();
    assert_eq!(active.load(&changed).await.unwrap(), expected);
    let mut upgraded = checkpoint(1_200_000);
    upgraded.engine_version = "2".into();
    active.save(&changed, &upgraded).await.unwrap();
    assert_eq!(
        active.load(&changed).await.unwrap().first(),
        Some(&upgraded)
    );
}

use domain::strategy::Readiness;
use roboperp_bot::strategy_runtime::{
    evaluate_ema_atr, EmaAtrCache, LocalCheckpoints, StrategyExecutionSettings,
};
use strategies::{Candle, EmaAtrPullback, EMA_ATR_DEFAULTS};

const BASE: i64 = 1_800_000_000_000;
const ENTRY: i64 = 300_000;
const TREND: i64 = 900_000;
pub(super) const SETTINGS: StrategyExecutionSettings = StrategyExecutionSettings {
    stop_atr_multiple: 1.2,
    target_r_multiple: Some(1.5),
    entry_history_bars: 120,
    trend_history_bars: 200,
};

fn window(count: i64, interval: i64) -> Vec<Candle> {
    (0..count)
        .map(|index| {
            let close = 100.0 + index as f64 * 0.1;
            let close_time = BASE - (count - index - 1) * interval;
            Candle {
                open_time: close_time - interval,
                close_time,
                open: close,
                high: close + 1.0,
                low: close - 1.0,
                close,
                volume: None,
            }
        })
        .collect()
}

pub(super) fn ema_history() -> (Vec<Candle>, Vec<Candle>) {
    let mut entry = window(120, ENTRY);
    let [.., previous, current] = entry.as_mut_slice() else {
        panic!("missing warmup candles");
    };
    previous.low = 100.0;
    current.close = previous.high + 1.0;
    current.high = current.close + 1.0;
    (window(200, TREND), entry)
}

async fn evaluate(
    store: &LocalCheckpoints,
    cache: &mut EmaAtrCache,
    trend: &[Candle],
    entry: &[Candle],
    now: i64,
) -> roboperp_bot::strategy_runtime::EmaAtrEvaluation {
    let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC").unwrap();
    evaluate_ema_atr(&strategy, SETTINGS, trend, entry, now, store, cache)
        .await
        .unwrap()
}

#[tokio::test]
async fn future_primary_and_secondary_candles_cannot_change_an_entry() {
    let (mut trend, mut entry) = ema_history();
    let expected = evaluate(
        &LocalCheckpoints::default(),
        &mut EmaAtrCache::default(),
        &trend,
        &entry,
        BASE,
    )
    .await
    .signal
    .unwrap();
    let poison_future = |interval, price| Candle {
        open_time: BASE,
        close_time: BASE + interval,
        open: price,
        high: price,
        low: price,
        close: price,
        volume: None,
    };
    entry.push(poison_future(ENTRY, 10_000.0));
    trend.push(poison_future(TREND, 1.0));
    let actual = evaluate(
        &LocalCheckpoints::default(),
        &mut EmaAtrCache::default(),
        &trend,
        &entry,
        BASE,
    )
    .await
    .signal
    .unwrap();
    assert_eq!(expected.id, actual.id);
    assert_eq!(expected.atr.map(f64::to_bits), actual.atr.map(f64::to_bits));
    assert_eq!(expected.stop_loss, actual.stop_loss);
    assert_eq!(expected.take_profit, actual.take_profit);
}

#[tokio::test]
async fn ema_atr_resume_keeps_exact_rolling_window_without_original_warmup() {
    let (trend, mut entry) = ema_history();
    let store = LocalCheckpoints::default();
    let mut cache = EmaAtrCache::default();
    assert!(evaluate(&store, &mut cache, &trend, &entry, BASE)
        .await
        .signal
        .is_some());
    let saved = serde_json::to_string(&store.snapshot().unwrap()).unwrap();
    let restarted = LocalCheckpoints::from_snapshot(serde_json::from_str(&saved).unwrap());

    let next = Candle {
        open_time: BASE,
        close_time: BASE + ENTRY,
        open: 115.0,
        high: 121.0,
        low: 114.0,
        close: 120.0,
        volume: None,
    };
    entry.push(next);
    let live = evaluate(&store, &mut cache, &trend, &entry, next.close_time)
        .await
        .signal
        .unwrap();
    let recovered = evaluate(
        &restarted,
        &mut EmaAtrCache::default(),
        &[],
        &[next],
        next.close_time,
    )
    .await
    .signal
    .unwrap();
    assert_eq!(live.id, recovered.id);
    assert_eq!(live.atr.map(f64::to_bits), recovered.atr.map(f64::to_bits));
    assert_eq!(live.stop_loss, recovered.stop_loss);

    let restored = LocalCheckpoints::from_snapshot(serde_json::from_str(&saved).unwrap());
    let mut damaged_prefix = trend.clone();
    damaged_prefix.first_mut().unwrap().low = -1.0;
    let recovered = evaluate(
        &restored,
        &mut EmaAtrCache::default(),
        &damaged_prefix,
        &entry,
        next.close_time,
    )
    .await
    .signal
    .unwrap();
    assert_eq!(live.atr.map(f64::to_bits), recovered.atr.map(f64::to_bits));

    let (_, retained) = entry.split_first().unwrap();
    let oracle_window = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC")
        .unwrap()
        .analyze(&trend, retained, next.close_time)
        .unwrap();
    assert_eq!(
        live.atr.map(f64::to_bits),
        oracle_window.atr.map(f64::to_bits)
    );

    let skipped = Candle {
        open_time: BASE + 2 * ENTRY,
        close_time: BASE + 3 * ENTRY,
        ..next
    };
    let original_restart = LocalCheckpoints::from_snapshot(serde_json::from_str(&saved).unwrap());
    let missing = evaluate(
        &original_restart,
        &mut EmaAtrCache::default(),
        &[],
        &[skipped],
        skipped.close_time,
    )
    .await;
    assert!(matches!(missing.readiness, Readiness::NotReady { .. }));
    assert!(missing.signal.is_none());
}

#[tokio::test]
async fn incomplete_warmup_does_not_pin_a_shorter_history() {
    let (trend, entry) = ema_history();
    let store = LocalCheckpoints::default();
    let mut cache = EmaAtrCache::default();
    let short = trend.last_chunk::<2>().expect("trend history");
    let result = evaluate(&store, &mut cache, short, &entry, BASE).await;
    assert!(matches!(result.readiness, Readiness::NotReady { .. }));
    assert!(evaluate(&store, &mut cache, &trend, &entry, BASE)
        .await
        .signal
        .is_some());
}

#[tokio::test]
async fn resumed_strategy_does_not_emit_the_same_entry_twice() {
    let (trend, entry) = ema_history();
    let store = LocalCheckpoints::default();
    let mut cache = EmaAtrCache::default();
    assert!(evaluate(&store, &mut cache, &trend, &entry, BASE)
        .await
        .signal
        .is_some());
    let restarted = LocalCheckpoints::from_snapshot(store.snapshot().unwrap());
    assert!(evaluate(
        &restarted,
        &mut EmaAtrCache::default(),
        &trend,
        &entry,
        BASE
    )
    .await
    .signal
    .is_none());
}

#[test]
fn configured_windows_must_cover_the_slowest_indicator_and_previous_entry() {
    let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, "BTC").unwrap();
    let mut settings = SETTINGS;
    settings.entry_history_bars = EMA_ATR_DEFAULTS.signal_period as usize;
    settings.trend_history_bars = EMA_ATR_DEFAULTS.slow_period as usize;
    assert!(settings.validate_for(&strategy).is_err());
    settings.entry_history_bars += 1;
    assert!(settings.validate_for(&strategy).is_ok());
    settings.trend_history_bars -= 1;
    assert!(settings.validate_for(&strategy).is_err());
}
