#![allow(clippy::unwrap_used)]

use super::*;
use domain::{strategy::StrategyCandle, trace::CursorId, Timestamp};

fn bar() -> Candle {
    Candle {
        open_time: 0,
        close_time: INTERVAL,
        open: 99.,
        high: 102.,
        low: 98.,
        close: 100.,
        volume: Some(1.),
    }
}

#[test]
fn chop_takes_priority_and_both_band_entries_fix_the_middle() {
    let mut f = Features {
        chop: Some(61.8),
        adx: Some(40.),
        fast: 90.,
        slow: 95.,
        flag: true,
        atr: 2.,
        lower: 98.,
        upper: 102.,
        middle: 101.,
        rsi: 35.,
        ..Default::default()
    };
    assert_eq!(
        f.route(&bar(), 1.),
        (
            "LATERAL",
            "bb-rsi",
            Some((
                Direction::Long,
                StopSpec::Distance(3.),
                TargetSpec::Price(f.middle)
            ))
        )
    );
    f.middle = 99.;
    assert!(f.route(&bar(), 1.).2.is_none());
    f.rsi = 65.;
    assert_eq!(
        f.route(&bar(), 1.).2,
        Some((
            Direction::Short,
            StopSpec::Distance(3.),
            TargetSpec::Price(f.middle)
        ))
    );
}

#[test]
fn trend_requires_strength_alignment_and_module_confirmation() {
    let mut f = Features {
        chop: Some(40.),
        adx: Some(24.),
        fast: 98.,
        slow: 97.,
        trigger: 99.,
        pullback: true,
        low: 96.,
        atr: 2.,
        vwap: Some(99.),
        rsi: 50.,
        ..Default::default()
    };
    assert_eq!(f.route(&bar(), 1.).0, "NO_NEW_ENTRY");
    f.adx = Some(25.);
    assert_eq!(
        f.route(&bar(), 1.).2,
        Some((
            Direction::Long,
            StopSpec::Price(f.low - 1.8 * f.atr),
            TargetSpec::RiskMultiple(2.)
        ))
    );
    f.vwap = Some(100.);
    assert!(f.route(&bar(), 1.).2.is_none());
    f.slow = f.fast;
    assert_eq!(f.route(&bar(), 1.).0, "NO_NEW_ENTRY");
    f.slow = 105.;
    assert!(f.route(&bar(), 1.).2.is_none());
    f.flag = true;
    assert_eq!(
        f.route(&bar(), 1.).2,
        Some((
            Direction::Short,
            StopSpec::Price(105.2),
            TargetSpec::RiskMultiple(2.)
        ))
    );
    f.slow = 101.;
    assert_eq!(f.route(&bar(), 1.).2.unwrap().1, StopSpec::Price(103.));
}

fn input(i: u64) -> StepInput {
    let t = i * INTERVAL as u64;
    StepInput {
        candle: StrategyCandle {
            id: CursorId(format!("BTC|15m|{t}")),
            open_time: Timestamp(t),
            close_time: Timestamp(t + INTERVAL as u64),
            open: 99.,
            high: 102.,
            low: 98.,
            close: 100.,
            volume: 1.,
        },
        secondary: Default::default(),
        trade: None,
        pending_entry: None,
        recent: Default::default(),
        rejections: vec![],
    }
}
#[test]
fn warmup_restart_gap_and_bounded_history() {
    let router = Router::default();
    let params = Params { stop_scale: 1. };
    let mut state = router.init(&params).unwrap();
    let n = BARS as u64 - 1;
    for i in 0..n {
        let (next, d) = router.step(&state, &input(i), &params).unwrap();
        assert!(d.actions.is_empty() && matches!(d.readiness, Readiness::NotReady { .. }));
        state = next;
    }
    assert!(router.step(&state, &input(n + 1), &params).is_err());
    let restored = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
    let replay = router.step(&restored, &input(n), &params).unwrap();
    assert_eq!(replay, router.step(&state, &input(n), &params).unwrap());
    assert_eq!(replay.1.readiness, Readiness::Ready);
    let next = router.step(&replay.0, &input(n + 1), &params).unwrap();
    assert_eq!(next.0.len(), BARS);
    assert_eq!(next.0.front().unwrap().open_time, INTERVAL);
}

#[test]
fn regime_is_separate_from_the_risk_signal_identifier() {
    let router = Router::default();
    let params = Params { stop_scale: 1. };
    let mut state = router.init(&params).unwrap();
    let n = BARS as u64 - 1;
    for i in 0..n {
        state = router.step(&state, &input(i), &params).unwrap().0;
    }
    let mut last = input(n);
    last.candle.close = last.candle.low;
    let (_, decision) = router.step(&state, &last, &params).unwrap();
    assert_eq!(decision.diagnostics.regime.as_deref(), Some("LATERAL"));
    assert!(matches!(decision.actions.as_slice(),
        [Action::Enter { signal_id, direction:Direction::Long, .. }]
        if *signal_id == format!("BTC:{}:LONG",last.candle.open_time.0)));
    last.candle.volume = f64::NAN;
    assert!(router.step(&state, &last, &params).is_err());
}
