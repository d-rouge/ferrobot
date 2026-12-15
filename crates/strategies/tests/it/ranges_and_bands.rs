use proptest::prelude::*;
use strategies::indicators::{
    lookup, BollingerBands, BollingerParams, BollingerV1, Indicator, IndicatorError, InputKind,
    Period, RegisteredIndicator, TrV1,
};
use strategies::Candle;

use super::{bits, candle};

fn band_bits(value: Option<BollingerBands>) -> Option<[Option<u64>; 5]> {
    value.map(|band| {
        [
            bits(Some(band.middle)),
            bits(Some(band.upper)),
            bits(Some(band.lower)),
            bits(band.percent_b),
            bits(band.bandwidth),
        ]
    })
}

proptest! {
    #[test]
    fn true_range_batch_and_incremental_match_the_pairwise_reference(
        bars in prop::collection::vec((1.0_f64..10_000.0, 1.0_f64..10_000.0, 0.0_f64..1.0), 0..96),
    ) {
        let candles: Vec<_> = bars
            .into_iter()
            .enumerate()
            .map(|(index, (open, close, spread))| candle(index, open, close, spread))
            .collect();
        let batch = TrV1.batch(&candles, ()).expect("valid candle series");
        let mut state = TrV1.init(());
        let mut previous: Option<f64> = None;
        prop_assert_eq!(batch.len(), candles.len());
        for (candle, batch) in candles.iter().zip(batch) {
            let expected = previous.map(|close| candle.high.max(close) - candle.low.min(close));
            let actual = TrV1.update(&mut state, candle).expect("valid candle");
            prop_assert_eq!(bits(batch), bits(expected));
            prop_assert_eq!(bits(actual), bits(expected));
            previous = Some(candle.close);
        }
    }

    #[test]
    fn bollinger_batch_and_incremental_match_the_window_reference(
        values in prop::collection::vec(prop_oneof![Just(0.0), -1e20_f64..1e20], 0..96),
        size in 1_usize..=32,
        multiplier in 0.01_f64..=100.0,
    ) {
        let period = Period::new(size).expect("valid period");
        let params = BollingerParams::new(period, multiplier).expect("valid multiplier");
        let batch = BollingerV1.batch(&values, params).expect("valid batch");
        let mut state = BollingerV1.init(params);
        let window_bands = values.windows(size).map(|window| {
            let count = size as f64;
            let middle = window.iter().sum::<f64>() / count;
            let variance = window.iter().map(|value| {
                let delta = value - middle;
                delta * delta
            }).sum::<f64>() / count;
            let upper = middle + multiplier * variance.sqrt();
            let lower = middle - multiplier * variance.sqrt();
            let width = upper - lower;
            let last = *window.last().expect("non-empty window");
            Some(BollingerBands {
                middle,
                upper,
                lower,
                percent_b: (width != 0.0).then(|| (last - lower) / width),
                bandwidth: (middle != 0.0).then(|| width / middle),
            })
        });
        let expected = std::iter::repeat_n(None, size - 1).chain(window_bands);
        prop_assert_eq!(batch.len(), values.len());
        for ((value, batch), expected) in values.iter().zip(batch).zip(expected) {
            let actual = BollingerV1.update(&mut state, value).expect("valid observation");
            prop_assert_eq!(band_bits(batch), band_bits(expected));
            prop_assert_eq!(band_bits(actual), band_bits(expected));
        }
    }
}

#[test]
fn true_range_accounts_for_up_and_down_price_gaps() {
    assert_eq!(lookup("tr", 1), Some(RegisteredIndicator::TrV1(TrV1)));
    assert_eq!(TrV1.metadata().input, InputKind::Ohlc);
    assert_eq!(TrV1.warmup(()), 2);
    let bars = [
        candle(0, 100.0, 100.0, 0.0),
        candle(1, 105.0, 106.0, 1.0),
        candle(2, 102.0, 102.0, 1.0),
        candle(3, 102.0, 102.0, 2.0),
        candle(4, 102.0, 102.0, 0.0),
    ];
    assert_eq!(
        TrV1.batch(&bars, ()),
        Ok(vec![None, Some(7.0), Some(5.0), Some(4.0), Some(0.0)])
    );
}

#[test]
fn bollinger_has_named_outputs_and_handles_zero_denominators() {
    assert_eq!(
        lookup("bollinger", 1),
        Some(RegisteredIndicator::BollingerV1(BollingerV1))
    );
    let metadata = BollingerV1.metadata();
    assert_eq!(
        metadata.parameters.first().and_then(|param| param.default),
        Some(20)
    );
    assert_eq!(
        metadata.float_parameters.first().map(|param| param.default),
        Some(2.0)
    );
    assert_eq!(
        metadata.outputs,
        ["middle", "upper", "lower", "percent_b", "bandwidth"]
    );
    assert_eq!(BollingerV1.warmup(BollingerParams::default()), 20);
    let period = Period::new(2).expect("valid period");
    let params = BollingerParams::new(period, 2.0).expect("valid multiplier");
    for bad in [-1.0, -0.0, 0.0, 100.01, f64::NAN, f64::INFINITY] {
        assert_eq!(
            BollingerParams::new(period, bad),
            Err(IndicatorError::InvalidMultiplier)
        );
    }
    assert!(BollingerParams::new(period, BollingerParams::MAX_MULTIPLIER).is_ok());
    // [2, 4] has mean 3 and population deviation 1.
    assert_eq!(
        BollingerV1.batch(&[2.0, 4.0, 4.0], params),
        Ok(vec![
            None,
            Some(BollingerBands {
                middle: 3.0,
                upper: 5.0,
                lower: 1.0,
                percent_b: Some(0.75),
                bandwidth: Some(4.0 / 3.0),
            }),
            Some(BollingerBands {
                middle: 4.0,
                upper: 4.0,
                lower: 4.0,
                percent_b: None,
                bandwidth: Some(0.0),
            }),
        ])
    );
    assert_eq!(
        BollingerV1.batch(&[-1.0, 1.0], params),
        Ok(vec![
            None,
            Some(BollingerBands {
                middle: 0.0,
                upper: 2.0,
                lower: -2.0,
                percent_b: Some(0.75),
                bandwidth: None,
            })
        ])
    );
    let one =
        BollingerParams::new(Period::new(1).expect("valid period"), 2.0).expect("valid multiplier");
    assert_eq!(
        BollingerV1.batch(&[0.0], one),
        Ok(vec![Some(BollingerBands {
            middle: 0.0,
            upper: 0.0,
            lower: 0.0,
            percent_b: None,
            bandwidth: None,
        })])
    );
}

#[test]
fn rejected_range_and_band_updates_preserve_their_previous_state() {
    let mut tr = TrV1.init(());
    let first = candle(0, 100.0, 100.0, 0.0);
    let next = candle(1, 103.0, 103.0, 1.0);
    assert_eq!(TrV1.update(&mut tr, &first), Ok(None));
    assert_eq!(
        TrV1.update(&mut tr, &first),
        Err(IndicatorError::InvalidCandle)
    );
    assert_eq!(
        TrV1.update(
            &mut tr,
            &Candle {
                high: f64::NAN,
                ..next
            }
        ),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(TrV1.update(&mut tr, &next), Ok(Some(4.0)));

    let params =
        BollingerParams::new(Period::new(2).expect("valid period"), 2.0).expect("valid multiplier");
    let mut bands = BollingerV1.init(params);
    assert_eq!(BollingerV1.update(&mut bands, &2.0), Ok(None));
    assert_eq!(
        BollingerV1.update(&mut bands, &1e200),
        Err(IndicatorError::NonFiniteOutput)
    );
    assert_eq!(
        BollingerV1.update(&mut bands, &f64::INFINITY),
        Err(IndicatorError::NonFiniteInput)
    );
    assert_eq!(
        BollingerV1
            .update(&mut bands, &4.0)
            .expect("valid observation")
            .map(|bands| bands.middle),
        Some(3.0)
    );
}
