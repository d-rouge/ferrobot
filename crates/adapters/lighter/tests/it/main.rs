#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use domain::Decimal;
use lighter::Network;
use serde_json::{json, Value};

fn market() -> Value {
    json!({"symbol":"BTC","market_id":4096,"market_type":"perp","status":"active","is_frozen":false,
        "maker_fee":"-0.01","taker_fee":"0.02","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,"min_initial_margin_fraction":333,"supported_size_decimals":5,"supported_price_decimals":1,
        "min_base_amount":"0.00020","min_quote_amount":"10.000000"})
}
fn catalog(rows: Value) -> Vec<u8> {
    json!({"code":200,"order_book_details":rows})
        .to_string()
        .into_bytes()
}
#[test]
fn active_contract_preserves_network_precision_and_whole_leverage() {
    let mut frozen = market();
    frozen["is_frozen"] = json!(true);
    let entries = Network::Testnet
        .decode_catalog(&catalog(json!([market(), frozen])))
        .unwrap();
    assert_eq!(entries.len(), 1);
    let btc = entries.first().unwrap();
    assert_eq!(btc.pair.symbol.network, "testnet");
    assert_eq!(btc.market_id(), 4096);
    assert_eq!(btc.fees.maker, Decimal::new(-1, 4));
    assert_eq!(btc.fees.taker, Decimal::new(2, 4));
    assert_eq!(
        btc.info.step_size * Decimal::from(20),
        btc.info.min_order_size
    );
    assert_eq!(btc.info.tick_size * Decimal::TEN, Decimal::ONE);
    assert_eq!(btc.info.max_leverage, Decimal::from(30));
}
#[test]
fn hostile_catalog() {
    for bytes in [b"".as_slice(), b"{", b"null", b"\xff"] {
        assert!(Network::Mainnet.decode_catalog(bytes).is_err());
    }
    for (field, bad) in [
        ("min_initial_margin_fraction", json!(0)),
        ("supported_price_decimals", json!(255)),
        ("min_quote_amount", json!("-1")),
        ("min_base_amount", json!("NaN")),
    ] {
        let mut row = market();
        row[field] = bad;
        assert!(Network::Mainnet
            .decode_catalog(&catalog(json!([row])))
            .is_err());
    }
    assert!(Network::Mainnet
        .decode_catalog(&catalog(json!([market(), market()])))
        .is_err());
}
