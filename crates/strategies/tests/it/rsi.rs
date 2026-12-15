use proptest::prelude::*;
use strategies::indicators::{
    lookup, Indicator, IndicatorError, Period, RegisteredIndicator, RsiV1,
};

use super::check_parity;

fn reference(values: &[f64], size: usize) -> Vec<Option<f64>> {
    let changes: Vec<_> = values
        .iter()
        .zip(values.iter().skip(1))
        .map(|(previous, value)| value - previous)
        .collect();
    let mut result = vec![None; values.len().min(size)];
    let Some(seed) = changes.get(..size) else {
        return result;
    };
    let size_f64 = size as f64;
    let mut average_gain = seed.iter().map(|change| change.max(0.0)).sum::<f64>() / size_f64;
    let mut average_loss = seed.iter().map(|change| (-change).max(0.0)).sum::<f64>() / size_f64;
    let rsi = |gain, loss| match (gain, loss) {
        (0.0, 0.0) => 50.0,
        (_, 0.0) => 100.0,
        _ => 100.0 - 100.0 / (1.0 + gain / loss),
    };
    result.push(Some(rsi(average_gain, average_loss)));
    for change in changes.into_iter().skip(size) {
        average_gain = ((size_f64 - 1.0) * average_gain + change.max(0.0)) / size_f64;
        average_loss = ((size_f64 - 1.0) * average_loss + (-change).max(0.0)) / size_f64;
        result.push(Some(rsi(average_gain, average_loss)));
    }
    result
}

proptest! {
    #[test]
    fn batch_and_incremental_match_the_reference_for_every_prefix(
        values in prop::collection::vec(prop_oneof![Just(0.0), -1e20_f64..1e20], 0..96),
        size in 1_usize..=32,
    ) {
        let period = Period::new(size).expect("valid period");
        check_parity(RsiV1, &values, period, &reference(&values, size))?;
        prop_assert!(RsiV1.batch(&values, period).expect("valid batch")
            .into_iter().flatten().all(|value| (0.0..=100.0).contains(&value)));
    }
}

#[test]
fn rsi_matches_hand_computed_wilder_seed_and_recurrence() {
    assert_eq!(lookup("rsi", 1), Some(RegisteredIndicator::RsiV1(RsiV1)));
    assert_eq!(
        RsiV1
            .metadata()
            .parameters
            .first()
            .and_then(|param| param.default),
        Some(14)
    );
    let period = Period::new(2).expect("valid period");
    assert_eq!(RsiV1.warmup(period), 3);
    // Changes +2, -1, +3, -2 yield gain/loss ratios 2, 8, and 8/9.
    let values = [10.0, 12.0, 11.0, 14.0, 12.0];
    assert_eq!(
        RsiV1.batch(&values, period),
        Ok(vec![
            None,
            None,
            Some(100.0 - 100.0 / 3.0),
            Some(100.0 - 100.0 / 9.0),
            Some(100.0 - 100.0 / (1.0 + 8.0 / 9.0))
        ])
    );
}

#[test]
fn rsi_handles_flat_rising_and_falling_series_at_period_bounds() {
    for size in [Period::MIN, Period::MAX] {
        let period = Period::new(size).expect("valid boundary period");
        for (step, expected) in [(0.0, 50.0), (1.0, 100.0), (-1.0, 0.0)] {
            let values: Vec<_> = (0..=size).map(|index| step * index as f64).collect();
            let mut result = vec![None; size];
            result.push(Some(expected));
            check_parity(RsiV1, &values, period, &result).expect("boundary period parity");
        }
    }
}

#[test]
fn rejected_updates_preserve_the_previous_price_and_both_averages() {
    let period = Period::new(2).expect("valid period");
    let mut state = RsiV1.init(period);
    assert_eq!(
        RsiV1.update(&mut state, &f64::NAN),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(RsiV1.update(&mut state, &0.0), Ok(None));
    assert_eq!(RsiV1.update(&mut state, &-f64::MAX), Ok(None));
    assert_eq!(
        RsiV1.update(&mut state, &f64::MAX),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(RsiV1.update(&mut state, &0.0), Ok(Some(50.0)));
    // The gain update is finite, but adding the loss overflows.
    assert_eq!(
        RsiV1.update(&mut state, &-f64::MAX),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(RsiV1.update(&mut state, &0.0), Ok(Some(50.0)));
}
