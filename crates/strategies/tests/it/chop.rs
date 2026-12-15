use proptest::prelude::*;
use strategies::indicators::{
    lookup, ChopV1, Indicator, IndicatorError, Period, RegisteredIndicator,
};
use strategies::Candle;

use super::{candle, check_parity};

fn reference(candles: &[Candle], size: usize) -> Vec<Option<f64>> {
    let mut result = vec![None; candles.len().min(size)];
    for window in candles.windows(size + 1) {
        // The extra candle contributes only its close, via the first TR.
        let observations = window.iter().skip(1);
        let high = observations
            .clone()
            .map(|bar| bar.high)
            .fold(f64::NEG_INFINITY, f64::max);
        let low = observations
            .clone()
            .map(|bar| bar.low)
            .fold(f64::INFINITY, f64::min);
        let sum: f64 = window
            .iter()
            .zip(observations)
            .map(|(prev, bar)| bar.high.max(prev.close) - bar.low.min(prev.close))
            .sum();
        result.push(
            (size > 1 && high != low)
                .then(|| 100.0 * libm::log10(sum / (high - low)) / libm::log10(size as f64)),
        );
    }
    result
}

proptest! {
    #[test]
    fn chop_batch_and_incremental_match_the_window_reference(
        bars in prop::collection::vec((1_i32..100, 1_i32..100, 0_i32..10), 0..96),
        size in 1_usize..=32,
    ) {
        let candles: Vec<_> = bars.into_iter().enumerate()
            .map(|(index, (open, close, spread))| {
                candle(index, f64::from(open), f64::from(close), f64::from(spread))
            })
            .collect();
        let period = Period::new(size).expect("valid period");
        check_parity(ChopV1, &candles, period, &reference(&candles, size))?;
    }
}

#[test]
fn chop_matches_hand_computed_windows_and_warmup() {
    assert_eq!(lookup("chop", 1), Some(RegisteredIndicator::ChopV1(ChopV1)));
    assert_eq!(
        ChopV1
            .metadata()
            .parameters
            .first()
            .and_then(|param| param.default),
        Some(14)
    );
    let period = Period::new(4).expect("valid period");
    assert_eq!(ChopV1.warmup(period), 5);
    // The four TRs sum to 8, the extrema are 5 and 1, and log10(2)/log10(4) = 1/2.
    let bars = [2.0, 2.0, 3.0, 4.0, 3.0];
    let candles: Vec<_> = bars
        .into_iter()
        .enumerate()
        .map(|(index, close)| candle(index, close, close, 1.0))
        .collect();
    let result = ChopV1.batch(&candles, period).expect("valid candles");
    assert_eq!(result.iter().position(Option::is_some), Some(4));
    assert!((result.last().copied().flatten().expect("warm result") - 50.0).abs() < 1e-12);

    let period = Period::new(2).expect("valid period");
    let candles = [
        candle(0, 100.0, 100.0, 1.0),
        candle(1, 10.0, 10.0, 1.0),
        candle(2, 10.0, 10.0, 1.0),
    ];
    let output = ChopV1.batch(&candles, period).expect("valid candles");
    // The previous price contributes to the first TR (91) but is outside the extrema window.
    let expected = 100.0 * libm::log10(93.0 / 2.0) / libm::log10(2.0);
    assert_eq!(output, [None, None, Some(expected)]);
}

#[test]
fn chop_handles_zero_span_and_period_bounds() {
    let minimum = Period::new(Period::MIN).expect("minimum valid period");
    let maximum = Period::new(Period::MAX).expect("maximum valid period");
    let flat = [
        candle(0, 9.0, 9.0, 0.0),
        candle(1, 10.0, 10.0, 0.0),
        candle(2, 10.0, 10.0, 0.0),
        candle(3, 11.0, 11.0, 0.0),
    ];
    let period = Period::new(2).expect("valid period");
    assert_eq!(
        ChopV1.batch(&flat, period),
        Ok(vec![None, None, None, Some(0.0)])
    );
    assert_eq!(ChopV1.batch(&flat, minimum), Ok(vec![None; flat.len()]));

    let candles: Vec<_> = (0..ChopV1.warmup(maximum))
        .map(|index| candle(index, 10.0, 10.0, 1.0))
        .collect();
    let result = ChopV1.batch(&candles, maximum).expect("valid candles");
    assert_eq!(result.iter().position(Option::is_some), Some(Period::MAX));
    assert!((result.last().copied().flatten().expect("warm result") - 100.0).abs() < 1e-12);
}

#[test]
fn rejected_chop_updates_preserve_the_previous_close_and_window() {
    let period = Period::new(2).expect("valid period");
    let mut state = ChopV1.init(period);
    let first = candle(0, 1.0, 1.0, 0.0);
    let wide = Candle {
        high: 1e308,
        ..candle(1, 1.0, 1.0, 0.0)
    };
    let small = candle(2, 1.0, 1.0, 0.0);
    assert_eq!(ChopV1.update(&mut state, &first), Ok(None));
    assert_eq!(ChopV1.update(&mut state, &wide), Ok(None));
    assert_eq!(
        ChopV1.update(
            &mut state,
            &Candle {
                volume: Some(f64::NAN),
                ..small
            }
        ),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(
        ChopV1.update(
            &mut state,
            &Candle {
                high: wide.high,
                ..small
            }
        ),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(ChopV1.update(&mut state, &small), Ok(Some(0.0)));
}
