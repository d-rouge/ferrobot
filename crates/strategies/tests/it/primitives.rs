use proptest::prelude::*;
use strategies::indicators::{IndicatorError, Period};
use strategies::primitives::{
    lookup, registry, BarsSinceV1, ChangeV1, CrossesOverV1, CrossesUnderV1, FallingV1,
    HighestBarsV1, HighestV1, Lookback, LowestBarsV1, LowestV1, OffsetV1, PercentRankV1,
    PivotHighV1, PivotLowV1, PivotParams, Primitive, RisingV1, SessionAnchor, SessionPosition,
    SessionV1, SetupInput, SetupStatus, SetupV1, SumV1,
};

use super::{
    bits,
    volume::{bar, utc},
};

#[test]
fn scalar_primitives_match_reference_vectors_and_keep_missing_observations_aligned() {
    let names = [
        "offset",
        "highest",
        "lowest",
        "highest_bars",
        "lowest_bars",
        "sum",
        "change",
        "crosses_over",
        "crosses_under",
        "rising",
        "falling",
        "bars_since",
        "setup",
        "pivot_high",
        "pivot_low",
        "percent_rank",
        "session",
    ];
    assert_eq!(registry().len(), names.len());
    for name in names {
        assert!(lookup(name, 1).is_some());
        assert!(lookup(name, 2).is_none());
    }

    let values = [Some(1.0), Some(3.0), Some(3.0), Some(0.0), None, Some(2.0)];
    let offset = Lookback::new(2).expect("valid offset");
    let period = Period::new(3).expect("valid period");
    assert_eq!(
        OffsetV1.batch(&values, offset),
        Ok(vec![None, None, Some(1.0), Some(3.0), Some(3.0), Some(0.0)])
    );
    assert_eq!(
        ChangeV1.batch(&values, offset),
        Ok(vec![None, None, Some(2.0), Some(-3.0), None, Some(2.0)])
    );
    assert_eq!(
        HighestV1.batch(&values, period),
        Ok(vec![None, None, Some(3.0), Some(3.0), None, None])
    );
    assert_eq!(
        LowestV1.batch(&values, period),
        Ok(vec![None, None, Some(1.0), Some(0.0), None, None])
    );
    assert_eq!(
        HighestBarsV1.batch(&values, period),
        Ok(vec![None, None, Some(0), Some(1), None, None])
    );
    assert_eq!(
        LowestBarsV1.batch(&values, period),
        Ok(vec![None, None, Some(2), Some(0), None, None])
    );
    assert_eq!(
        SumV1.batch(&values, period),
        Ok(vec![None, None, Some(7.0), Some(6.0), None, None])
    );
    assert_eq!(
        SumV1.batch(&[Some(1e16), Some(-1e16), Some(1.0)], period),
        Ok(vec![None, None, Some(1.0)])
    );
    let monotonic = [1.0, 2.0, 3.0, 3.0, 2.0, 1.0].map(Some);
    assert_eq!(
        RisingV1.batch(&monotonic, period),
        Ok(vec![
            None,
            None,
            Some(true),
            Some(false),
            Some(false),
            Some(false)
        ])
    );
    assert_eq!(
        FallingV1.batch(&monotonic, period),
        Ok(vec![
            None,
            None,
            Some(false),
            Some(false),
            Some(false),
            Some(true)
        ])
    );
    let rank = [3.0, 1.0, 3.0, 2.0].map(Some);
    assert_eq!(
        PercentRankV1.batch(&rank, Period::new(2).expect("valid period")),
        Ok(vec![None, None, Some(100.0), Some(50.0)])
    );
}

#[test]
fn crossovers_need_adjacent_operands_and_pivots_need_right_hand_confirmation() {
    let crossings = [
        (Some(1.0), Some(1.0)),
        (Some(2.0), Some(1.0)),
        (None, Some(1.0)),
        (Some(0.0), Some(1.0)),
        (Some(1.0), Some(1.0)),
        (Some(0.0), Some(1.0)),
    ];
    assert_eq!(
        CrossesOverV1.batch(&crossings, ()),
        Ok(vec![None, Some(true), None, None, Some(false), Some(false)])
    );
    assert_eq!(
        CrossesUnderV1.batch(&crossings, ()),
        Ok(vec![None, Some(false), None, None, Some(false), Some(true)])
    );

    let params = PivotParams::new(
        Lookback::new(1).expect("left"),
        Lookback::new(2).expect("right"),
    )
    .expect("valid pivot");
    let bars = [1.0, 4.0, 3.0, 2.0, 3.0, 4.0, 3.0].map(Some);
    assert_eq!(
        PivotHighV1.batch(&bars, params),
        Ok(vec![None, None, None, Some(4.0), None, None, None])
    );
    assert_eq!(
        PivotLowV1.batch(&bars, params),
        Ok(vec![None, None, None, None, None, Some(2.0), None])
    );
    let plateau = [1.0, 4.0, 4.0, 1.0].map(Some);
    assert_eq!(
        PivotHighV1.batch(&plateau, params),
        Ok(vec![None; plateau.len()])
    );
    let max = Lookback::new(Period::MAX).expect("max lookback");
    assert_eq!(
        PivotParams::new(max, max),
        Err(IndicatorError::InvalidLookback(2 * Period::MAX))
    );
}

#[test]
fn bars_since_saturates_and_setup_preserves_its_original_capture() {
    let cap = Lookback::new(2).expect("valid cap");
    assert_eq!(
        BarsSinceV1.batch(&[false, true, false, false, false, true], cap),
        Ok(vec![None, Some(0), Some(1), Some(2), Some(2), Some(0)])
    );
    let setup = |arm, invalidate, value| SetupInput {
        arm,
        invalidate,
        value: Some(value),
    };
    let inputs = [
        setup(true, false, 4.0),
        setup(true, false, 5.0),
        setup(true, false, 6.0),
        setup(true, true, 7.0),
        setup(true, false, 8.0),
        setup(false, true, 9.0),
    ];
    let active = |age, value| SetupStatus {
        armed: true,
        age: Some(age),
        value: Some(value),
    };
    assert_eq!(
        SetupV1.batch(&inputs, Period::new(2).expect("valid timeout")),
        Ok(vec![
            active(0, 4.0),
            active(1, 4.0),
            SetupStatus::default(),
            SetupStatus::default(),
            active(0, 8.0),
            SetupStatus::default()
        ])
    );
}

#[test]
fn session_uses_utc_boundaries_and_retains_position_after_a_rejected_gap() {
    let monday = utc(14);
    let minute = 60_000;
    let bars = [
        bar(monday - minute, 1.0, None),
        bar(monday, 1.0, None),
        bar(monday + minute, 1.0, None),
    ];
    let pos = |is_first_candle, candles_into_session| SessionPosition {
        is_first_candle,
        candles_into_session,
    };
    for anchor in [SessionAnchor::UtcDay, SessionAnchor::UtcWeek] {
        assert_eq!(
            SessionV1.batch(&bars, anchor),
            Ok(vec![pos(true, 0), pos(true, 0), pos(false, 1)])
        );
    }
    assert_eq!(
        SessionV1.batch(&bars, SessionAnchor::Activation),
        Ok(vec![pos(true, 0), pos(false, 1), pos(false, 2)])
    );
    let mut state = SessionV1.init(SessionAnchor::UtcDay);
    assert_eq!(
        SessionV1.update(&mut state, &bar(monday, 1.0, None)),
        Ok(pos(true, 0))
    );
    assert_eq!(
        SessionV1.update(&mut state, &bar(monday + 2 * minute, 1.0, None)),
        Err(IndicatorError::InvalidCandle)
    );
    assert_eq!(
        SessionV1.update(&mut state, &bar(monday + minute, 1.0, None)),
        Ok(pos(false, 1))
    );
}

fn parity<P, T>(
    primitive: P,
    values: &[P::Input],
    params: P::Params,
    equivalent: impl Fn(P::Output) -> T,
) -> Result<(), TestCaseError>
where
    P: Primitive,
    P::Params: Copy,
    T: Eq + std::fmt::Debug,
{
    let batch = primitive.batch(values, params).expect("valid inputs");
    let mut state = primitive.init(params);
    prop_assert_eq!(batch.len(), values.len());
    for (input, output) in values.iter().zip(batch) {
        prop_assert_eq!(
            equivalent(primitive.update(&mut state, input).expect("valid input")),
            equivalent(output)
        );
    }
    Ok(())
}

proptest! {
    #[test]
    fn primitives_are_aligned_and_bit_identical_for_each_prefix(
        values in prop::collection::vec(prop::option::of(-20_i32..20), 0..96),
        size in 1_usize..=16,
    ) {
        let values: Vec<_> = values.into_iter().map(|value| value.map(f64::from)).collect();
        let period = Period::new(size).expect("valid period");
        let lookback = Lookback::new(size).expect("valid lookback");
        let pivot = PivotParams::new(lookback, lookback).expect("valid pivot");
        parity(OffsetV1, &values, lookback, bits)?;
        parity(ChangeV1, &values, lookback, bits)?;
        parity(HighestV1, &values, period, bits)?;
        parity(LowestV1, &values, period, bits)?;
        parity(HighestBarsV1, &values, period, |x| x)?;
        parity(LowestBarsV1, &values, period, |x| x)?;
        parity(SumV1, &values, period, bits)?;
        parity(PivotHighV1, &values, pivot, bits)?;
        parity(PivotLowV1, &values, pivot, bits)?;
        parity(PercentRankV1, &values, period, bits)?;
        parity(RisingV1, &values, period, |x| x)?;
        parity(FallingV1, &values, period, |x| x)?;

        let pairs: Vec<_> = values.iter().copied().zip(values.iter().rev().copied()).collect();
        parity(CrossesOverV1, &pairs, (), |x| x)?;
        parity(CrossesUnderV1, &pairs, (), |x| x)?;
        let conditions: Vec<_> = values.iter().map(|value| value.is_some_and(|x| x > 0.0)).collect();
        parity(BarsSinceV1, &conditions, lookback, |x| x)?;
        let setups: Vec<_> = values.iter().zip(conditions).map(|(&value, arm)| SetupInput {
            arm,
            invalidate: value.is_some_and(|x| x < 0.0),
            value,
        }).collect();
        parity(SetupV1, &setups, period, |x| (x.armed, x.age, bits(x.value)))?;
        let bars: Vec<_> = values.iter().enumerate()
            .map(|(index, _)| bar(utc(14) - 60_000 + index as i64 * 60_000, 1.0, None))
            .collect();
        parity(SessionV1, &bars, SessionAnchor::UtcDay, |x| x)?;
    }
}
