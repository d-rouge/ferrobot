use chrono::{TimeZone, Utc};
use proptest::prelude::*;
use strategies::indicators::{
    lookup, Indicator, IndicatorError, Period, RegisteredIndicator, SessionAnchor, VolumeSmaV1,
    VolumeSmaValues, VwapParams, VwapSource, VwapV1,
};
use strategies::Candle;

use super::bits;

const BAR: i64 = 60_000;

pub(super) fn bar(at: i64, price: f64, volume: Option<f64>) -> Candle {
    Candle {
        open_time: at,
        close_time: at + BAR,
        open: price,
        high: price,
        low: price,
        close: price,
        volume,
    }
}

pub(super) fn utc(day: u32) -> i64 {
    Utc.with_ymd_and_hms(2026, 12, day, 0, 0, 0)
        .single()
        .expect("December UTC date")
        .timestamp_millis()
}

#[test]
fn vwap_resets_at_utc_day_and_week_boundaries_and_accepts_partial_sessions() {
    let monday = utc(14);
    let tuesday = utc(15);
    let candles = [
        bar(monday - BAR, 10.0, Some(2.0)),
        bar(monday, 20.0, Some(0.0)),
        bar(monday + BAR, 30.0, Some(4.0)),
        bar(tuesday, 40.0, Some(2.0)),
    ];
    assert_eq!(lookup("vwap", 1), Some(RegisteredIndicator::VwapV1(VwapV1)));
    assert_eq!(
        VwapV1.batch(&candles, VwapParams::default()),
        Ok(vec![Some(10.0), None, Some(30.0), Some(40.0)])
    );
    let [first, second, third, _] = candles;
    let week = [first, second, third, bar(monday + 2 * BAR, 40.0, Some(2.0))];
    let params = VwapParams {
        anchor: SessionAnchor::UtcWeek,
        ..VwapParams::default()
    };
    assert_eq!(
        VwapV1.batch(&week, params),
        Ok(vec![Some(10.0), None, Some(30.0), Some(200.0 / 6.0)])
    );
    assert_eq!(
        VwapV1.batch(&candles, params),
        Err(IndicatorError::InvalidCandle)
    );
    let params = VwapParams {
        anchor: SessionAnchor::Activation,
        source: VwapSource::Close,
    };
    assert_eq!(
        VwapV1.batch(&week, params),
        Ok(vec![Some(10.0), Some(10.0), Some(140.0 / 6.0), Some(27.5)])
    );
}

#[test]
fn vwap_uses_hlc3_and_volume_sma_distinguishes_zero_from_missing() {
    let first = Candle {
        high: 12.0,
        low: 6.0,
        close: 9.0,
        ..bar(0, 8.0, Some(2.0))
    };
    let second = Candle {
        high: 18.0,
        low: 12.0,
        ..bar(BAR, 15.0, Some(1.0))
    };
    let third = bar(2 * BAR, 30.0, Some(0.0));
    assert_eq!(
        VwapV1.batch(&[first, second, third], VwapParams::default()),
        Ok(vec![Some(9.0), Some(11.0), Some(11.0)])
    );
    assert_eq!(
        lookup("volume_sma", 1),
        Some(RegisteredIndicator::VolumeSmaV1(VolumeSmaV1))
    );
    let period = Period::new(2).expect("two bar window");
    let fourth = bar(3 * BAR, 40.0, Some(0.0));
    assert_eq!(
        VolumeSmaV1.batch(&[first, second, third, fourth], period),
        Ok(vec![
            None,
            Some(VolumeSmaValues {
                value: 1.5,
                relative: Some(2.0 / 3.0)
            }),
            Some(VolumeSmaValues {
                value: 0.5,
                relative: Some(0.0)
            }),
            Some(VolumeSmaValues {
                value: 0.0,
                relative: None
            })
        ])
    );
    assert_eq!(
        VolumeSmaV1.batch(&[bar(0, 1.0, None)], period),
        Err(IndicatorError::MissingVolume)
    );
}

#[test]
fn vwap_rejected_inputs_do_not_advance_the_session() {
    let params = VwapParams::default();
    let mut state = VwapV1.init(params);
    assert_eq!(
        VwapV1.update(&mut state, &bar(0, 1.0, Some(1.0))),
        Ok(Some(1.0))
    );
    for (candle, error) in [
        (bar(2 * BAR, 2.0, Some(1.0)), IndicatorError::InvalidCandle),
        (bar(BAR, 2.0, None), IndicatorError::MissingVolume),
        (bar(BAR, 2.0, Some(-1.0)), IndicatorError::InvalidVolume),
        (
            bar(BAR, 2.0, Some(f64::NAN)),
            IndicatorError::NonFiniteInput,
        ),
        (
            bar(BAR, 2.0, Some(f64::MAX)),
            IndicatorError::NonFiniteOutput,
        ),
    ] {
        assert_eq!(VwapV1.update(&mut state, &candle), Err(error));
    }
    assert_eq!(
        VwapV1.update(&mut state, &bar(BAR, 2.0, Some(1.0))),
        Ok(Some(1.5))
    );
}

proptest! {
    #[test]
    fn volume_indicators_align_with_prefix_and_rolling_references(
        feed in prop::collection::vec((1_i32..100, 0_i32..20), 0..96),
        size in 1_usize..=32,
    ) {
        let candles: Vec<_> = feed.iter().enumerate()
            .map(|(index, &(price, volume))| bar(index as i64 * BAR, f64::from(price), Some(f64::from(volume))))
            .collect();
        let expected: Vec<_> = (1..=feed.len()).map(|length| {
            let prefix = feed.iter().take(length);
            let weight: f64 = prefix.clone().map(|&(_, volume)| f64::from(volume)).sum();
            let weighted: f64 = prefix.map(|&(price, volume)| f64::from(price * volume)).sum();
            (weight != 0.0).then(|| weighted / weight)
        }).collect();
        let params = VwapParams { anchor: SessionAnchor::Activation, source: VwapSource::Close };
        let mut vwap = VwapV1.init(params);
        let values = VwapV1.batch(&candles, params).expect("valid input");
        prop_assert_eq!(values.len(), candles.len());
        for ((candle, value), expected) in candles.iter().zip(values).zip(expected) {
            prop_assert_eq!(bits(value), bits(expected));
            prop_assert_eq!(bits(VwapV1.update(&mut vwap, candle).expect("valid candle")), bits(expected));
        }

        let expected = feed.windows(size).map(|window| {
            let mean = window.iter().map(|&(_, volume)| f64::from(volume)).sum::<f64>() / size as f64;
            let volume = f64::from(window.last().expect("full window").1);
            Some(VolumeSmaValues { value: mean, relative: (mean != 0.0).then(|| volume / mean) })
        });
        let period = Period::new(size).expect("valid period");
        let mut state = VolumeSmaV1.init(period);
        let batch = VolumeSmaV1.batch(&candles, period).expect("valid inputs");
        let fields = |value: Option<VolumeSmaValues>| value.map(|row| (row.value.to_bits(), bits(row.relative)));
        prop_assert_eq!(batch.len(), candles.len());
        for ((candle, value), expected) in candles.iter().zip(batch).zip(std::iter::repeat_n(None, size - 1).chain(expected)) {
            prop_assert_eq!(fields(value), fields(expected));
            prop_assert_eq!(fields(VolumeSmaV1.update(&mut state, candle).expect("valid candle")), fields(expected));
        }
    }
}
