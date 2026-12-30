use super::quotes::*;
use super::*;
use hypersdk::hypercore::types::{Candle as VenueCandle, FillDirection};
use serde_json::json;

fn venue_fill(oid: u64, px: &str, sz: &str, fee: &str) -> VenueFill {
    VenueFill {
        coin: "BTC".to_string(),
        px: px.parse().unwrap(),
        sz: sz.parse().unwrap(),
        side: Side::Bid,
        time: 1_700_000_000_000,
        start_position: Decimal::ZERO,
        dir: FillDirection::OpenLong,
        closed_pnl: Decimal::ZERO,
        hash: "0x0".to_string(),
        oid,
        crossed: true,
        fee: fee.parse().unwrap(),
        tid: oid,
        cloid: None,
        fee_token: "USDC".to_string(),
        builder_fee: None,
        liquidation: None,
    }
}

#[test]
fn clock_skew_alarm_ignores_round_trip_latency_and_flags_real_offsets() {
    // A 3 s round trip with an in-sync venue is latency, not skew.
    let (skew, outside) = clock_skew_estimate(10_000, 10_000, 13_000, 1_000);
    assert!(!outside);
    assert!(skew.abs() <= 1_500);
    // The venue answered within the round trip but its time lies beyond
    // the tolerance on either side of it.
    assert!(clock_skew_estimate(14_001, 10_000, 13_000, 1_000).1);
    assert!(clock_skew_estimate(8_999, 10_000, 13_000, 1_000).1);
    assert!(!clock_skew_estimate(14_000, 10_000, 13_000, 1_000).1);
    assert!(!clock_skew_estimate(9_000, 10_000, 13_000, 1_000).1);
    // Signed estimate: venue ahead is positive, behind is negative.
    assert!(clock_skew_estimate(12_000, 10_000, 10_000, 1_000).0 > 0);
    assert!(clock_skew_estimate(8_000, 10_000, 10_000, 1_000).0 < 0);
}

#[test]
fn unified_account_equity_includes_spot_collateral_once() {
    let figures = unified_figures(
        Decimal::from_str_exact("988.672247").unwrap(),
        Decimal::from_str_exact("12.130923").unwrap(),
        Decimal::from_str_exact("12.130923").unwrap(),
        Decimal::from_str_exact("-0.001196").unwrap(),
        Some(Decimal::from(1_000)),
    )
    .unwrap();
    assert_eq!(
        figures.equity,
        Decimal::from_str_exact("988.671051").unwrap()
    );
    assert_eq!(
        figures.available_margin,
        Decimal::from_str_exact("976.540128").unwrap()
    );
    assert_eq!(
        figures.withdrawable,
        Decimal::from_str_exact("976.541324").unwrap()
    );
    assert_eq!(
        figures.used_margin,
        Decimal::from_str_exact("12.130923").unwrap()
    );
    assert_eq!(
        figures.unrealized_pnl,
        Decimal::from_str_exact("-0.001196").unwrap()
    );
}

#[test]
fn precision_and_book_inputs_are_validated_without_panicking() {
    assert!(validate_sz_decimals(5, "BTC").is_ok());
    assert!(validate_sz_decimals(28, "BTC").is_ok());
    assert!(validate_sz_decimals(29, "BTC").is_err());
    assert!(validate_sz_decimals(200, "BTC").is_err());
    assert!(validate_sz_decimals(-1, "BTC").is_err());

    let ordered = vec![
        (Decimal::from(100), Decimal::ONE),
        (Decimal::from(99), Decimal::ONE),
    ];
    assert!(validate_book_side(&ordered, true).is_ok());
    let unordered = vec![
        (Decimal::from(99), Decimal::ONE),
        (Decimal::from(100), Decimal::ONE),
    ];
    assert!(validate_book_side(&unordered, true).is_err());
    assert!(validate_book_side(&[(Decimal::ZERO, Decimal::ONE)], true).is_err());
    assert!(validate_book_side(&[(Decimal::ONE, Decimal::NEGATIVE_ONE)], false).is_err());
}

#[test]
fn fill_aggregation_rejects_unexpected_fee_tokens_and_overflow() {
    let mut fill = venue_fill(1, "100", "1", "0.01");
    fill.fee_token = "HYPE".to_string();
    assert!(matches!(
        aggregate_fees(&[&fill], None),
        Err(ExchangeError::Protocol { .. })
    ));

    let huge = venue_fill(2, "79228162514264337593543950335", "2", "0");
    assert!(aggregate_fees(&[&huge], None).is_err());
}

#[test]
fn hip3_state_and_cancel_statuses_are_classified() {
    assert!(!hip3_state_is_active(&json!({})));
    assert!(!hip3_state_is_active(&json!({
        "totalVaultEquity": "0.0"
    })));
    assert!(hip3_state_is_active(&json!({
        "clearinghouseState": {}
    })));

    assert!(validate_cancel_statuses(&[], 0, "test").unwrap().is_none());
    assert!(validate_cancel_statuses(&[], 1, "test").is_err());
    let error =
        validate_cancel_statuses(&[OrderResponseStatus::Error("nope".to_string())], 1, "test")
            .unwrap();
    assert_eq!(error.as_deref(), Some("nope"));
}

#[test]
fn symbols_are_validated_against_the_adapter_market() {
    let canonical = Symbol::new("BTC-PERP", "testnet", "perp");
    assert!(validate_market_symbol("BTC", false, &canonical).is_ok());
    let plain = Symbol::from("BTC");
    assert!(validate_market_symbol("BTC", false, &plain).is_ok());

    let other_market = Symbol::from("ETH");
    assert!(validate_market_symbol("BTC", false, &other_market).is_err());
    let other_network = Symbol::new("BTC-PERP", "mainnet", "perp");
    assert!(validate_market_symbol("BTC", false, &other_network).is_err());
    let spot = Symbol::new("BTC-PERP", "testnet", "spot");
    assert!(validate_market_symbol("BTC", false, &spot).is_err());
}

#[test]
fn venue_precision_matches_the_reference_rounding() {
    assert_eq!(tick_size_for(5), Decimal::new(1, 1));
    assert_eq!(tick_size_for(4), Decimal::new(1, 2));
    assert_eq!(step_size_for(5), Decimal::new(1, 5));
    assert!(tick_size_for(0) > Decimal::ZERO);
    assert!(tick_size_for(8) > Decimal::ZERO);
}

#[test]
fn closed_candles_map_all_fields_and_keep_provenance() {
    let symbol = Symbol::new("BTC-PERP", "testnet", "perp");
    let timeframe = Timeframe("5m".to_string());
    let candle = domain_candle(
        &symbol,
        &timeframe,
        VenueCandle {
            open_time: 1_600_000_000_000,
            close_time: 1_600_000_300_000,
            coin: "BTC".to_string(),
            interval: "5m".to_string(),
            open: Decimal::from(100),
            high: Decimal::from(101),
            low: Decimal::from(99),
            close: Decimal::from(100),
            volume: Decimal::from(12),
            num_trades: 5,
        },
    );
    assert_eq!(candle.symbol, symbol);
    assert_eq!(candle.timeframe, timeframe);
    assert_eq!(candle.open_time, Timestamp(1_600_000_000_000));
    assert_eq!(candle.close_time, Timestamp(1_600_000_300_000));
    assert_eq!(candle.open, Decimal::from(100));
    assert_eq!(candle.volume, Decimal::from(12));
    assert_eq!(candle.source, PriceSource("hyperliquid".to_string()));
    assert!(candle.observed_at.0 > 0);
}

#[test]
fn fill_aggregation_is_volume_weighted_and_sums_fees() {
    let first = venue_fill(42, "100", "1", "0.05");
    let second = venue_fill(42, "102", "1", "0.05");
    let fills = vec![&first, &second];
    let (quantity, notional, fee) = aggregate_fees(&fills, None).unwrap();
    assert_eq!(quantity, Decimal::from(2));
    assert_eq!(notional, Decimal::from(202));
    assert_eq!(fee, Decimal::from_str_exact("0.1").unwrap());
    assert_eq!(notional / quantity, Decimal::from(101));
}

#[test]
fn position_size_prefers_the_signed_size_of_the_market() {
    // Exercised indirectly through the adapter; this guards the sign
    // contract (long positive, short negative).
    let state = test_clearinghouse_state();
    assert_eq!(position_size_from(&state, "BTC"), Some(Decimal::from(2)));
    assert_eq!(position_size_from(&state, "ETH"), None);
}

fn test_clearinghouse_state() -> ClearinghouseState {
    ClearinghouseState {
        margin_summary: hypersdk::hypercore::types::MarginSummary {
            account_value: Decimal::from(1000),
            total_ntl_pos: Decimal::ZERO,
            total_raw_usd: Decimal::from(1000),
            total_margin_used: Decimal::ZERO,
        },
        cross_margin_summary: hypersdk::hypercore::types::MarginSummary {
            account_value: Decimal::from(1000),
            total_ntl_pos: Decimal::ZERO,
            total_raw_usd: Decimal::from(1000),
            total_margin_used: Decimal::ZERO,
        },
        cross_maintenance_margin_used: Decimal::ZERO,
        withdrawable: Decimal::from(900),
        asset_positions: vec![hypersdk::hypercore::types::AssetPosition {
            position_type: hypersdk::hypercore::types::PositionType::OneWay,
            position: hypersdk::hypercore::types::PositionData {
                coin: "BTC".to_string(),
                szi: Decimal::from(2),
                leverage: hypersdk::hypercore::types::Leverage {
                    leverage_type: hypersdk::hypercore::types::LeverageType::Isolated,
                    value: 2,
                    raw_usd: None,
                },
                entry_px: Some(Decimal::from(100)),
                position_value: Decimal::from(200),
                unrealized_pnl: Decimal::from(4),
                return_on_equity: Decimal::ZERO,
                liquidation_px: None,
                margin_used: Decimal::from(100),
                max_leverage: 10,
                cum_funding: hypersdk::hypercore::types::CumulativeFunding {
                    all_time: Decimal::ZERO,
                    since_open: Decimal::ZERO,
                    since_change: Decimal::ZERO,
                },
            },
        }],
        time: 1_700_000_000_000,
    }
}
