//! A backtest of the panel: the controller derives the job from the settings,
//! writes the study and runs this executable.
use super::run_in;
use chrono::{NaiveDate, TimeZone, Utc};
use domain::{Decimal, Timestamp};
use lighter::{Network, Perpetual};
use market_data::dataset::{CandleRecord, FundingManifest, FundingRate, StreamId};
use roboperp_controller::backtests::runner::{Outcome, Progress, Runner};
use roboperp_controller::settings::{backtest_job, BacktestSettings};
use serde_json::{json, Value};
use std::path::Path;

const MINUTE: i64 = 60_000;

fn date(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 1, day).unwrap()
}

fn market() -> Perpetual {
    let catalog = br#"{"code":200,"order_book_details":[{"market_id":1,"symbol":"BTC",
        "market_type":"perp","status":"active","is_frozen":false,"maker_fee":"0.0000",
        "taker_fee":"0.0200","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
        "min_initial_margin_fraction":200,"supported_size_decimals":5,
        "supported_price_decimals":1,"min_base_amount":"0.00007","min_quote_amount":"10"}]}"#;
    Network::Mainnet.decode_catalog(catalog).unwrap().remove(0)
}

/// Long swings with short pullbacks inside, so both directions trade.
fn price(at: i64) -> Decimal {
    let minutes = at as f64 / MINUTE as f64;
    let wave = |period: f64| (minutes / period * std::f64::consts::TAU).sin();
    let value = 50_000.0 + 900.0 * wave(1_100.0) + 90.0 * wave(170.0) + 25.0 * wave(37.0);
    Decimal::try_from(value).unwrap().round_dp(1)
}

fn save(path: &Path, rows: impl IntoIterator<Item = Value>) {
    let text: String = rows.into_iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(path, text).unwrap();
}

/// Fill the store of the controller, so that nothing is downloaded.
fn history(data: &Path) {
    let root = data.join("lighter/BTC-PERP");
    std::fs::create_dir_all(&root).unwrap();
    let stream = |timeframe: String| StreamId {
        network: "mainnet".into(),
        product: "perp".into(),
        market: "BTC-PERP".into(),
        source: "lighter".into(),
        timeframe,
    };
    for day in 6..=12 {
        let midnight = date(day).and_hms_opt(0, 0, 0).unwrap().and_utc();
        let midnight = midnight.timestamp_millis();
        for minutes in [5, 15] {
            let id = stream(format!("{minutes}m"));
            let length = minutes * MINUTE;
            let candle = |index: i64| {
                let open = midnight + index * length;
                let prices: Vec<_> = (0..=minutes).map(|m| price(open + m * MINUTE)).collect();
                let time = |ms: i64| Timestamp(ms as u64);
                serde_json::to_value(CandleRecord {
                    stream: id.clone(),
                    open_time: time(open),
                    close_time: time(open + length),
                    observed_at: time(open + length),
                    open: prices[0],
                    high: *prices.iter().max().unwrap(),
                    low: *prices.iter().min().unwrap(),
                    close: price(open + length),
                    volume: Decimal::from(10),
                })
                .unwrap()
            };
            let name = id.filename(date(day)).unwrap();
            save(&root.join(name), (0..24 * 60 / minutes).map(candle));
        }
        let rates: Vec<_> = (0..24)
            .map(|hour| FundingRate {
                time: Timestamp((midnight + hour * 60 * MINUTE) as u64),
                rate: Decimal::new(1, 5),
            })
            .collect();
        let mut bytes = Vec::new();
        FundingManifest::write_day(&mut bytes, &rates).unwrap();
        let name = FundingManifest::filename(&stream("1h".into()), date(day)).unwrap();
        std::fs::write(root.join(name), bytes).unwrap();
    }
}

fn request(strategy: Value) -> BacktestSettings {
    serde_json::from_value(json!({
        "name": "Trend BTC", "market": "BTC", "capitalUsd": "1000.00", "strategy": strategy,
        "risk": {"riskPerTrade": 0.01, "maxDailyLoss": 0.03, "maxDrawdown": 0.2,
            "maxDailyTrades": 10, "leverage": 1},
        "from": date(12), "to": date(12)
    }))
    .unwrap()
}

/// Run it as the controller does, then repeat the study from the command line.
fn both(strategy: Value) -> (Outcome, Value) {
    let data = tempfile::tempdir().unwrap();
    history(data.path());
    let venue = market();
    let now = Utc.from_utc_datetime(&date(20).and_hms_opt(12, 0, 0).unwrap());
    let job = backtest_job(&request(strategy), &venue, now).unwrap();
    let runner = Runner::new(env!("CARGO_BIN_EXE_roboperp-bot").into(), data.path(), 1024);
    let outcome = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(runner.execute("owner", "study", job, &venue, &Progress::default()))
        .unwrap();

    let study = runner.study("owner", "study");
    let job = std::fs::read(study.join("job.json")).unwrap();
    let output = run_in(&serde_json::from_slice(&job).unwrap(), &study);
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    let result = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    (outcome, result)
}

fn sum(trades: &[Value], field: &str) -> Decimal {
    let value = |trade: &Value| -> Decimal { trade[field].as_str().unwrap().parse().unwrap() };
    trades.iter().map(value).sum()
}

#[test]
fn a_panel_backtest_repeats_on_the_command_line() {
    let (outcome, result) = both(json!({
        "kind": "emaAtrPullback", "entryTimeframe": "5m", "trendTimeframe": "15m",
        "fastPeriod": 20, "slowPeriod": 50, "signalPeriod": 9, "atrPeriod": 14,
        "stopAtrMultiple": 1.2, "takeProfitR": 1.5
    }));
    assert_eq!(outcome.report["resultHash"], result["result_hash"]);

    // Every entry takes the whole margin: one left reserved, or sized a little
    // too large, would end the run at the next entry.
    let trades = outcome.trades.as_array().unwrap();
    for direction in ["long", "short"] {
        let count = trades.iter().filter(|t| t["direction"] == direction);
        assert!(count.count() > 0, "{direction}: {trades:#?}");
    }
    assert!(trades.len() > 2, "{trades:#?}");
    let summary = &outcome.summary;
    assert_eq!(summary["closedTrades"], trades.len());
    assert_eq!(summary["openAtEnd"], false);
    let net: Decimal = summary["netPnlUsd"].as_str().unwrap().parse().unwrap();
    let difference = net - sum(trades, "pnlUsd");
    assert!(difference.abs() < Decimal::new(1, 6), "{summary}");
}

#[test]
fn the_router_runs_from_the_panel_settings() {
    let (outcome, result) = both(json!({"kind": "regimeRouter", "stopScale": 1.0}));
    assert_eq!(outcome.report["resultHash"], result["result_hash"]);
    assert_ne!(outcome.report["decisions"], 0);
}
