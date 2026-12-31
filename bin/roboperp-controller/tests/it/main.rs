#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::indexing_slicing
)]

mod backtests;
mod exchange;
mod results;
mod supervision;
#[path = "../support/venue.rs"]
mod venue;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use lighter::{Network, Perpetual};
use roboperp_bot::paper_session::PaperEvent;
use roboperp_controller::backtests::Backtests;
use roboperp_controller::launch::{Catalog, Config, Source, Timing};
use roboperp_controller::settings::{exchange_config, start_event, Settings};
use roboperp_controller::store::Store;
use roboperp_controller::supervisor::Supervisor;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const TOKEN: &str = "a-test-token-that-is-long-enough-to-pass";

/// The public catalogue entry of BTC, shortened.
fn markets() -> Vec<Perpetual> {
    Network::Mainnet
        .decode_catalog(
            br#"{"code":200,"order_book_details":[{"market_id":1,"symbol":"BTC",
            "market_type":"perp","status":"active","is_frozen":false,"maker_fee":"0.0000",
            "taker_fee":"0.0200","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
            "min_initial_margin_fraction":200,"supported_size_decimals":5,
            "supported_price_decimals":1,"min_base_amount":"0.00007","min_quote_amount":"10"}]}"#,
        )
        .unwrap()
}

/// `BotSettings` of the panel, plus the risk limits.
fn settings() -> Value {
    json!({
        "name": "Trend BTC", "mode": "paper", "market": "BTC", "capitalUsd": "1000.00",
        "strategy": {"kind": "emaAtrPullback", "entryTimeframe": "5m", "trendTimeframe": "15m",
            "fastPeriod": 20, "slowPeriod": 50, "signalPeriod": 9, "atrPeriod": 14,
            "stopAtrMultiple": 1.2, "takeProfitR": 1.5},
        "risk": {"riskPerTrade": 0.005, "maxDailyLoss": 0.02, "maxDrawdown": 0.05,
            "maxDailyTrades": 4, "leverage": 2}
    })
}

fn supervisor(store: Store, state_dir: &Path, max_lighter_bots: usize) -> Arc<Supervisor> {
    let program = env!("CARGO_BIN_EXE_stub-bot").into();
    Supervisor::new(config(program, state_dir, max_lighter_bots), store)
}

/// With short waits, so that every recovery fits in a test.
fn config(program: PathBuf, state_dir: &Path, max_lighter_bots: usize) -> Config {
    let timing = Timing {
        launch_gap: Duration::from_millis(1),
        startup: Duration::from_secs(10),
        probe: Duration::from_millis(50),
        stall: Duration::from_millis(800),
        stop: Duration::from_secs(5),
        first_retry: Duration::from_millis(20),
        longest_retry: Duration::from_millis(50),
        max_failures: 3,
        stable: Duration::from_secs(600),
        exchange_stall: Duration::from_secs(20),
        exchange_stop: Duration::from_secs(10),
        exchange_longest_retry: Duration::from_millis(100),
    };
    Config {
        program,
        state_dir: state_dir.into(),
        max_lighter_bots,
        timing,
        catalog: Catalog::new(Source::Fixed(markets())),
        exchange: None,
    }
}

#[test]
fn the_bot_accepts_the_derived_start_event() {
    let id = "0".repeat(32);
    let parse = |settings: Value| serde_json::from_value::<Settings>(settings).unwrap();
    let launch = start_event(&id, &parse(settings()), &markets()[0]).unwrap();
    let PaperEvent::Start(start) = serde_json::from_value(launch).unwrap() else {
        unreachable!("not a start event");
    };
    let (config, strategy) = start.build().unwrap();
    config.validate().unwrap();
    let (_, execution) = strategy.unwrap();
    assert_eq!(config.bot_name, id);
    assert_eq!(config.market, "BTC-PERP");
    // The bot refuses to simulate with lower fees than the venue charges.
    assert!(config.paper.fee_bps >= markets()[0].fees.taker.as_f64() * 10_000.0);
    assert_eq!(execution.target_r_multiple, Some(1.5));

    for (path, value) in [
        ("/capitalUsd", json!("0")),
        ("/strategy/slowPeriod", json!(10)),
        ("/strategy/trendTimeframe", json!("5m")),
        ("/strategy/entryTimeframe", json!("2m")),
        ("/strategy/stopAtrMultiple", json!(0)),
        ("/risk/riskPerTrade", json!(0.03)),
        ("/risk/maxDrawdown", json!(0)),
        ("/risk/maxDailyTrades", json!(0)),
        ("/risk/leverage", json!(0)),
    ] {
        let mut wrong = settings();
        *wrong.pointer_mut(path).unwrap() = value;
        assert!(
            start_event(&id, &parse(wrong), &markets()[0]).is_err(),
            "{path}"
        );
    }
}

#[tokio::test]
async fn every_route_requires_the_panel_token() {
    // The database is unreachable: a request that got past the check would
    // answer 503.
    let store = Store::new("postgres://nobody@127.0.0.1:1/none").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let backtests = Backtests::new(store.clone(), Catalog::new(Source::Fixed(markets())));
    let app = roboperp_controller::api::router(supervisor(store, dir.path(), 1), backtests, TOKEN);
    let id = "0".repeat(32);
    let bots = format!("/v1/owners/{id}/bots");
    let bot = format!("{bots}/{id}");
    let accounts = format!("/v1/owners/{id}/accounts");
    let status = |method: &str, path: &str, token: Option<&str>| {
        let mut request = Request::builder().method(method).uri(path);
        if let Some(token) = token {
            request = request.header("authorization", token);
        }
        let request = request.body(Body::empty()).unwrap();
        let app = app.clone();
        async move {
            tower::ServiceExt::oneshot(app, request)
                .await
                .unwrap()
                .status()
        }
    };
    for (method, path) in [
        ("GET", "/v1/markets".into()),
        ("GET", bots.clone()),
        ("GET", bot.clone()),
        ("GET", format!("{bot}/results")),
        ("GET", format!("{bot}/trades")),
        ("GET", format!("{bot}/trades/BTC-PERP:1:LONG")),
        ("POST", format!("{bot}/start")),
        ("POST", format!("{bot}/pause")),
        ("POST", format!("{bot}/resume")),
        ("POST", format!("{bot}/stop")),
        ("GET", format!("{bot}/audit")),
        ("GET", accounts.clone()),
        ("POST", accounts.clone()),
        ("DELETE", format!("{accounts}/{id}")),
        ("POST", format!("{accounts}/{id}/keys")),
        ("DELETE", format!("{accounts}/{id}/keys/{id}")),
        ("GET", format!("/v1/owners/{id}/backtests")),
        ("PUT", format!("/v1/owners/{id}/backtests/{id}")),
        ("GET", "/unknown".into()),
    ] {
        for token in [None, Some("Bearer "), Some("Bearer wrong"), Some(TOKEN)] {
            assert_eq!(
                status(method, &path, token).await,
                StatusCode::UNAUTHORIZED,
                "{method} {path}"
            );
        }
    }
    let bearer = format!("Bearer {TOKEN}");
    assert_eq!(
        status("GET", &bots, Some(&bearer)).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // The panel reads the markets before any bot exists.
    let markets = Request::get("/v1/markets").header("authorization", &bearer);
    let markets = tower::ServiceExt::oneshot(app.clone(), markets.body(Body::empty()).unwrap());
    let body = axum::body::to_bytes(markets.await.unwrap().into_body(), 4096).await;
    let body: Value = serde_json::from_slice(&body.unwrap()).unwrap();
    assert_eq!(body["items"], json!([{"market": "BTC", "maxLeverage": 50}]));
    assert!(body["readAt"].is_string());
    // IDs become directory names.
    let escape = format!("{bots}/..%2F..%2Fetc");
    assert_eq!(
        status("GET", &escape, Some(&bearer)).await,
        StatusCode::NOT_FOUND
    );
}

#[test]
fn the_exchange_bot_gets_the_limits_of_the_user() {
    let id = "0".repeat(32);
    let settings: Settings = serde_json::from_value(settings()).unwrap();
    let fee = |text: &str| {
        let config = exchange_config(&id, &settings, text.parse().unwrap()).unwrap();
        config["risk"]["fee_bps"].as_f64().unwrap()
    };
    // The bot refuses a fee below the one the account pays.
    assert!(fee("0.0006") > fee("0.0002"));
    let config = exchange_config(&id, &settings, "0.00045".parse().unwrap()).unwrap();
    assert_eq!(config["network"], "testnet");
    assert_eq!(config["risk"]["max_daily_trades"], 4);
    let mut weekly = settings.clone();
    weekly.strategy.trend_timeframe = "1w".into();
    assert!(exchange_config(&id, &weekly, "0.00045".parse().unwrap()).is_err());
}
