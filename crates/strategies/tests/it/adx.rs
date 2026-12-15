use proptest::prelude::*;
use strategies::indicators::{
    lookup, AdxV1, AdxValues, Indicator, IndicatorError, Period, RegisteredIndicator,
};
use strategies::Candle;

use super::{bits, candle};

fn output_bits(value: AdxValues) -> [Option<u64>; 3] {
    [bits(value.main), bits(value.plus_di), bits(value.minus_di)]
}

fn reference_sums(values: &[f64], size: usize) -> Vec<Option<f64>> {
    let mut result = vec![None; values.len().min(size - 1)];
    let Some(seed) = values.get(..size) else {
        return result;
    };
    let mut total: f64 = seed.iter().sum();
    result.push(Some(total));
    for next in values.iter().skip(size) {
        total = (total - total / size as f64) + next;
        result.push(Some(total));
    }
    result
}

fn reference_adx(candles: &[Candle], size: usize) -> Vec<AdxValues> {
    let mut ranges = Vec::new();
    let mut gains = Vec::new();
    let mut losses = Vec::new();
    for (prev, new) in candles.iter().zip(candles.iter().skip(1)) {
        ranges.push(new.high.max(prev.close) - new.low.min(prev.close));
        let up = new.high - prev.high;
        let down = prev.low - new.low;
        let (gain, loss) = if up > down {
            (up.max(0.0), 0.0)
        } else if down > up {
            (0.0, down.max(0.0))
        } else {
            (0.0, 0.0)
        };
        gains.push(gain);
        losses.push(loss);
    }
    let mut result = vec![AdxValues::default(); candles.len().min(1)];
    let mut dx_values = Vec::new();
    let mut adx = None;
    for ((range, gain), loss) in reference_sums(&ranges, size)
        .into_iter()
        .zip(reference_sums(&gains, size))
        .zip(reference_sums(&losses, size))
    {
        let mut output = AdxValues::default();
        if let (Some(range), Some(gain), Some(loss)) = (range, gain, loss) {
            if range != 0.0 {
                let plus_di = 100.0 * gain / range;
                let minus_di = 100.0 * loss / range;
                let sum = plus_di + minus_di;
                let dx = if sum > 0.0 {
                    100.0 * (plus_di - minus_di).abs() / sum
                } else {
                    0.0
                };
                if let Some(previous) = adx {
                    adx = Some((previous * (size as f64 - 1.0) + dx) / size as f64);
                } else {
                    dx_values.push(dx);
                    if dx_values.len() == size {
                        adx = Some(dx_values.iter().sum::<f64>() / size as f64);
                    }
                }
                output = AdxValues {
                    main: adx,
                    plus_di: Some(plus_di),
                    minus_di: Some(minus_di),
                };
            }
        }
        result.push(output);
    }
    result
}

proptest! {
    #[test]
    fn adx_batch_and_incremental_match_the_reference_for_every_prefix(
        bars in prop::collection::vec((1_i32..100, 1_i32..100, 0_i32..10), 0..96),
        size in 1_usize..=16,
    ) {
        let candles: Vec<_> = bars.into_iter().enumerate()
            .map(|(index, (open, close, spread))| {
                candle(index, f64::from(open), f64::from(close), f64::from(spread))
            })
            .collect();
        let period = Period::new(size).expect("valid period");
        let mut state = AdxV1.init(period);
        let batch = AdxV1.batch(&candles, period).expect("valid batch");
        let expected = reference_adx(&candles, size);
        prop_assert_eq!(batch.len(), candles.len());
        prop_assert_eq!(expected.len(), candles.len());
        for ((bar, batch), expected) in candles.iter().zip(batch).zip(expected) {
            let increment = AdxV1.update(&mut state, bar).expect("valid candle");
            prop_assert_eq!(output_bits(increment), output_bits(expected));
            prop_assert_eq!(output_bits(batch), output_bits(expected));
        }
    }
}

#[test]
fn adx_matches_hand_computed_directional_movements_and_warmups() {
    assert_eq!(lookup("adx", 1), Some(RegisteredIndicator::AdxV1(AdxV1)));
    assert_eq!(AdxV1.metadata().outputs, ["main", "plus_di", "minus_di"]);
    assert_eq!(
        AdxV1
            .metadata()
            .parameters
            .first()
            .and_then(|param| param.default),
        Some(14)
    );
    let period = Period::new(2).expect("valid period");
    assert_eq!(AdxV1.directional_warmup(period), 3);
    assert_eq!(AdxV1.warmup(period), 4);
    let bars = [
        candle(0, 9.0, 9.0, 1.0),
        candle(1, 10.0, 11.0, 1.0),
        candle(2, 9.0, 9.0, 2.0),
        candle(3, 9.0, 9.0, 4.0),
        candle(4, 10.0, 10.0, 4.0),
    ];
    let mut output = AdxV1
        .batch(&bars, period)
        .expect("valid candles")
        .into_iter();
    assert_eq!(output.next(), Some(AdxValues::default()));
    assert_eq!(output.next(), Some(AdxValues::default()));
    // The first two ranges are 3 and 4, with directional totals of 2 each.
    assert_eq!(
        output.next(),
        Some(AdxValues {
            main: None,
            plus_di: Some(200.0 / 7.0),
            minus_di: Some(200.0 / 7.0)
        })
    );
    // Equal outward moves add neither DM. Both totals decay to 1.
    assert_eq!(
        output.next(),
        Some(AdxValues {
            main: Some(0.0),
            plus_di: Some(100.0 / 11.5),
            minus_di: Some(100.0 / 11.5)
        })
    );
    let last = output.next().expect("last candle");
    assert_eq!(last.plus_di, Some(150.0 / 13.75));
    assert_eq!(last.minus_di, Some(50.0 / 13.75));
    assert!((last.main.expect("warmed up ADX") - 25.0).abs() < 1e-12);
}

#[test]
fn adx_distinguishes_zero_true_range_from_zero_directional_movement() {
    let period = Period::new(1).expect("minimum period");
    let bars = [
        candle(0, 10.0, 10.0, 0.0),
        candle(1, 10.0, 10.0, 0.0),
        candle(2, 10.0, 10.0, 1.0),
    ];
    assert_eq!(
        AdxV1.batch(&bars, period),
        Ok(vec![
            AdxValues::default(),
            AdxValues::default(),
            AdxValues {
                main: Some(0.0),
                plus_di: Some(0.0),
                minus_di: Some(0.0)
            }
        ])
    );
    let max = Period::new(Period::MAX).expect("maximum period");
    let candles: Vec<_> = (0..AdxV1.warmup(max))
        .map(|index| candle(index, 10.0, 10.0, 1.0))
        .collect();
    let actual = AdxV1.batch(&candles, max).expect("valid batch");
    assert_eq!(
        actual.iter().position(|row| row.plus_di.is_some()),
        Some(AdxV1.directional_warmup(max) - 1)
    );
    assert_eq!(
        actual.iter().position(|row| row.main.is_some()),
        Some(AdxV1.warmup(max) - 1)
    );
    assert_eq!(actual.last().and_then(|row| row.main), Some(0.0));
}

#[test]
fn overflow_and_malformed_candles_leave_adx_at_the_previous_observation() {
    let period = Period::new(1).expect("valid period");
    let mut state = AdxV1.init(period);
    let first = candle(0, 1.0, 1.0, 0.0);
    let next = candle(1, 1.0, 2.0, 0.0);
    assert_eq!(AdxV1.update(&mut state, &first), Ok(AdxValues::default()));
    assert_eq!(
        AdxV1.update(&mut state, &first),
        Err(IndicatorError::InvalidCandle)
    );
    assert_eq!(
        AdxV1.update(
            &mut state,
            &Candle {
                high: 1e307,
                ..next
            }
        ),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(
        AdxV1.update(
            &mut state,
            &Candle {
                volume: Some(f64::NAN),
                ..next
            }
        ),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(
        AdxV1.update(&mut state, &next),
        Ok(AdxValues {
            main: Some(100.0),
            plus_di: Some(100.0),
            minus_di: Some(0.0)
        })
    );
}
