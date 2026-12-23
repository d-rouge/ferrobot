#![allow(clippy::expect_used)]

mod adx;
mod chop;
mod primitives;
mod ranges_and_bands;
mod rsi;
mod runtime;
mod volume;

use proptest::prelude::*;
use strategies::indicators::{
    lookup, registry, AtrV1, EmaV1, Indicator, IndicatorError, InputKind, Period,
    RegisteredIndicator, RmaV1, SmaV1, StdevV1,
};
use strategies::{atr, ema, Candle};

fn candle(index: usize, open: f64, close: f64, spread: f64) -> Candle {
    let open_time = index as i64 * 60_000;
    Candle {
        open_time,
        close_time: open_time + 60_000,
        open,
        high: open.max(close) + spread,
        low: open.min(close) - spread,
        close,
        volume: None,
    }
}

fn bits(value: Option<f64>) -> Option<u64> {
    value.map(f64::to_bits)
}

fn check_parity<I>(
    indicator: I,
    inputs: &[I::Input],
    period: Period,
    expected: &[Option<f64>],
) -> Result<(), TestCaseError>
where
    I: Indicator<Output = Option<f64>, Params = Period>,
{
    let batch = indicator.batch(inputs, period).expect("valid batch");
    let mut state = indicator.init(period);
    prop_assert_eq!(batch.len(), inputs.len());
    prop_assert_eq!(expected.len(), inputs.len());
    for ((input, batch), expected) in inputs.iter().zip(batch).zip(expected) {
        let current = indicator.update(&mut state, input).expect("valid update");
        prop_assert_eq!(bits(current), bits(*expected));
        prop_assert_eq!(bits(batch), bits(*expected));
    }
    Ok(())
}

proptest! {
    #[test]
    fn ema_batch_and_updates_match_the_legacy_bits(
        values in prop::collection::vec(
            prop_oneof![Just(-0.0), Just(0.0), -1e20_f64..1e20],
            0..96,
        ),
        period in 1_usize..=32,
    ) {
        check_parity(EmaV1, &values, Period::new(period).expect("valid period"), &ema(&values, period))?;
    }

    #[test]
    fn atr_batch_and_updates_match_the_legacy_bits(
        ticks in prop::collection::vec((1.0_f64..10_000.0, 1.0_f64..10_000.0, 0.0_f64..1.0), 0..96),
        period in 1_usize..=32,
    ) {
        let candles: Vec<_> = ticks
            .into_iter()
            .enumerate()
            .map(|(index, (open, close, spread))| candle(index, open, close, spread))
            .collect();
        check_parity(AtrV1, &candles, Period::new(period).expect("valid period"), &atr(&candles, period))?;
    }

    #[test]
    fn scalar_indicators_match_the_reference_for_every_prefix(
        values in prop::collection::vec(
            prop_oneof![Just(-0.0), Just(0.0), -1e100_f64..1e100],
            0..96,
        ),
        size in 1_usize..=64,
    ) {
        let period = Period::new(size).expect("valid period");
        let width = size as f64;
        let missing = || std::iter::repeat_n(None, values.len().min(size - 1));
        let reference_mean = |window: &[f64]| window.iter().sum::<f64>() / width;

        let sma: Vec<_> = missing()
            .chain(values.windows(size).map(|window| Some(reference_mean(window))))
            .collect();
        let stdev: Vec<_> = missing()
            .chain(values.windows(size).map(|window| {
                let mean = reference_mean(window);
                let squared: Vec<_> = window.iter().map(|value| {
                    let delta = value - mean;
                    delta * delta
                }).collect();
                Some(reference_mean(&squared).sqrt())
            }))
            .collect();
        let mut rma = vec![None; values.len().min(size - 1)];
        if let Some(seed_window) = values.get(..size) {
            let mut average = reference_mean(seed_window);
            rma.push(Some(average));
            for value in values.iter().skip(size) {
                average = (average * (width - 1.0) + value) / width;
                rma.push(Some(average));
            }
        }

        check_parity(SmaV1, &values, period, &sma)?;
        check_parity(RmaV1, &values, period, &rma)?;
        check_parity(StdevV1, &values, period, &stdev)?;
    }
}

#[test]
fn registry_resolves_versions_and_exposes_warmup_and_data_requirements() {
    assert_eq!(registry().len(), 12);
    assert_eq!(lookup("ema", 1), Some(RegisteredIndicator::EmaV1(EmaV1)));
    assert_eq!(lookup("atr", 1), Some(RegisteredIndicator::AtrV1(AtrV1)));
    assert_eq!(lookup("ema", 2), None);
    assert_eq!(lookup("sma", 1), Some(RegisteredIndicator::SmaV1(SmaV1)));
    assert_eq!(lookup("rma", 1), Some(RegisteredIndicator::RmaV1(RmaV1)));
    assert_eq!(
        lookup("stdev", 1),
        Some(RegisteredIndicator::StdevV1(StdevV1))
    );
    assert_eq!(EmaV1.metadata().input, InputKind::Source);
    assert_eq!(AtrV1.metadata().input, InputKind::Ohlc);
    assert_eq!(AtrV1.metadata().outputs, ["value"]);
    assert_eq!(Period::new(0), Err(IndicatorError::InvalidPeriod(0)));
    assert_eq!(
        Period::new(Period::MAX + 1),
        Err(IndicatorError::InvalidPeriod(Period::MAX + 1))
    );
    assert_eq!(ema(&[1.0], 0), [None]);

    for size in [Period::MIN, Period::MAX] {
        let period = Period::new(size).expect("boundary period");
        let values = vec![-0.0; size + 2];
        let candles: Vec<_> = (0..values.len())
            .map(|index| candle(index, 1.0, 1.0, 0.0))
            .collect();
        let ema_outputs = EmaV1.batch(&values, period).expect("valid EMA series");
        let atr_outputs = AtrV1.batch(&candles, period).expect("valid ATR series");
        assert_eq!(
            ema_outputs
                .iter()
                .take_while(|value| value.is_none())
                .count(),
            EmaV1.warmup(period) - 1
        );
        assert_eq!(
            atr_outputs
                .iter()
                .take_while(|value| value.is_none())
                .count(),
            AtrV1.warmup(period) - 1
        );
        check_parity(EmaV1, &values, period, &ema(&values, size)).expect("EMA parity");
        check_parity(AtrV1, &candles, period, &atr(&candles, size)).expect("ATR parity");
    }
}

#[test]
fn scalar_indicators_match_hand_computed_vectors() {
    let period = Period::new(2).expect("valid period");
    let values = [2.0, 4.0, 7.0, 9.0];
    assert_eq!(SmaV1.warmup(period), 2);
    assert_eq!(RmaV1.warmup(period), 2);
    assert_eq!(StdevV1.warmup(period), 2);
    assert_eq!(
        SmaV1.batch(&values, period),
        Ok(vec![None, Some(3.0), Some(5.5), Some(8.0)])
    );
    assert_eq!(
        RmaV1.batch(&values, period),
        Ok(vec![None, Some(3.0), Some(5.0), Some(7.0)])
    );
    let order_sensitive = [1e16, -1e16, 1.0, 1e16];
    let three = Period::new(3).expect("valid period");
    assert_eq!(
        SmaV1.batch(&order_sensitive, three),
        Ok(vec![None, None, Some(1.0 / 3.0), Some(0.0)])
    );
    // At this offset, subtracting E[X]^2 from E[X^2] loses the variance.
    let offset = 1e12;
    assert_eq!(
        StdevV1.batch(&[offset - 1.0, offset + 1.0, offset + 1.0], period),
        Ok(vec![None, Some(1.0), Some(0.0)])
    );
    let values = vec![2.0; Period::MAX];
    let max = Period::new(Period::MAX).expect("maximum period");
    let mut expected = vec![None; Period::MAX - 1];
    expected.push(Some(2.0));
    check_parity(SmaV1, &values, max, &expected).expect("maximum SMA warmup");
    check_parity(RmaV1, &values, max, &expected).expect("maximum RMA warmup");
    expected.pop();
    expected.push(Some(0.0));
    check_parity(StdevV1, &values, max, &expected).expect("maximum stdev warmup");
}

#[test]
fn rejected_rolling_update_preserves_the_window() {
    let period = Period::new(2).expect("valid period");
    let large = 1e200;
    let mut state = StdevV1.init(period);
    assert_eq!(StdevV1.update(&mut state, &large), Ok(None));
    assert_eq!(StdevV1.update(&mut state, &large), Ok(Some(0.0)));
    assert_eq!(
        StdevV1.update(&mut state, &f64::NAN),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(
        StdevV1.update(&mut state, &0.0),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(StdevV1.update(&mut state, &large), Ok(Some(0.0)));
}

#[test]
fn invalid_input_and_overflow_leave_incremental_state_at_the_last_observation() {
    let period = Period::new(2).expect("valid period");
    let mut ema_state = EmaV1.init(period);
    assert_eq!(EmaV1.update(&mut ema_state, &f64::MAX), Ok(None));
    assert_eq!(
        EmaV1.update(&mut ema_state, &f64::NAN),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(
        EmaV1.update(&mut ema_state, &f64::MAX),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(EmaV1.update(&mut ema_state, &0.0), Ok(Some(f64::MAX / 2.0)));

    let mut atr_state = AtrV1.init(Period::new(1).expect("valid period"));
    let first = candle(0, 100.0, 100.0, 0.0);
    let second = candle(1, 105.0, 105.0, 1.0);
    assert_eq!(AtrV1.update(&mut atr_state, &first), Ok(None));
    for invalid in [
        first,
        Candle {
            low: 106.0,
            ..second
        },
    ] {
        assert_eq!(
            AtrV1.update(&mut atr_state, &invalid),
            Err(IndicatorError::InvalidCandle)
        );
    }
    assert_eq!(
        AtrV1.update(
            &mut atr_state,
            &Candle {
                high: f64::INFINITY,
                ..second
            }
        ),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(AtrV1.update(&mut atr_state, &second), Ok(Some(6.0)));
}

#[test]
fn batch_indicators_never_publish_non_finite_values() {
    let a = candle(0, 1.0, 1.0, 0.0);
    let b = Candle {
        high: f64::MAX,
        ..candle(1, 1.0, 1.0, 0.0)
    };
    let c = Candle {
        high: f64::MAX,
        ..candle(2, 1.0, 1.0, 0.0)
    };
    assert_eq!(atr(&[a], 0), [None]);
    assert_eq!(atr(&[a, b, c], 2), [None; 3]);
    assert_eq!(ema(&[f64::MAX, f64::MAX, 1.0], 2), [None; 3]);
    assert_eq!(ema(&[1.0, f64::INFINITY], 1), [Some(1.0), None]);
}

#[test]
fn atr_rejects_bad_optional_volume_without_advancing() {
    let mut state = AtrV1.init(Period::new(1).expect("period"));
    let first = candle(0, 1.0, 1.0, 0.0);
    for volume in [f64::NAN, -1.0] {
        assert!(AtrV1
            .update(
                &mut state,
                &Candle {
                    volume: Some(volume),
                    ..first
                }
            )
            .is_err());
    }
    assert_eq!(AtrV1.update(&mut state, &first), Ok(None));
}
