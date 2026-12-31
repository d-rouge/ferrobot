//! Results read from the ledger of the real paper runtime.
use crate::{markets, settings};
use domain::Decimal;
use roboperp_bot::paper_runtime::PaperRuntime;
use roboperp_bot::paper_session::{EventClock, PaperEvent, PaperSession};
use roboperp_controller::results::Ledger;
use roboperp_controller::settings::start_event;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const HOUR: i64 = 3_600_000;
const T0: i64 = 500_000 * HOUR;
const MINUTES: i64 = 60_000;

fn quote(price: f64) -> Value {
    json!({"bid": format!("{:.1}", price - 1.0), "ask": format!("{:.1}", price + 1.0),
        "bid_size": "50", "ask_size": "50"})
}

/// A closed five-minute candle at `price`, wide by 50 on both sides.
fn candle(close: i64, price: f64) -> Value {
    json!({"event": "candle", "timeframe": "5m", "open_time": close - 5 * MINUTES,
        "close_time": close, "open": price, "high": price + 50.0, "low": price - 50.0,
        "close": price, "observed_at_ms": close})
}

fn book(at: i64, price: f64) -> Value {
    json!({"event": "book", "event_id": format!("book-{at}"), "quote": quote(price),
        "observed_at_ms": at})
}

fn long(at: i64, price: f64) -> Value {
    json!({"event": "signal", "event_id": format!("signal-{at}"), "quote": quote(price),
        "observed_at_ms": at, "signal": {"id": format!("BTC-PERP:{}:LONG", at - 5 * MINUTES), "market": "BTC-PERP",
        "direction": "long", "candle_open_time": at - 5 * MINUTES, "candle_close_time": at,
        "entry_interval_ms": 5 * MINUTES, "atr": 400.0, "stop_loss": {"price": price - 600.0},
        "take_profit": {"price": price + 600.0}}})
}

fn open_session(state: Option<&str>) -> PaperSession {
    let settings = serde_json::from_value(settings()).unwrap();
    let mut start = start_event(&"1".repeat(32), &settings, &markets()[0]).unwrap();
    // Half of the position leaves first, so one trade has two exits.
    start["paper"]["partial_exit_ratio"] = json!(0.5);
    let PaperEvent::Start(start) = serde_json::from_value(start).unwrap() else {
        unreachable!("not a start event");
    };
    let (config, _) = start.build().unwrap();
    let runtime = match state {
        Some(state) => PaperRuntime::from_json(config, state),
        None => PaperRuntime::new(config),
    };
    PaperSession::new(Arc::new(runtime.unwrap()), None, &mut EventClock::default())
}

async fn play(session: &PaperSession, file: &Path, events: impl IntoIterator<Item = Value>) {
    let mut clock = EventClock::default();
    for event in events {
        let reply = session
            .dispatch(
                serde_json::from_value(event.clone()).unwrap(),
                &mut clock,
                |rt| std::fs::write(file, rt.to_json()?).map_err(|error| error.to_string()),
            )
            .await;
        reply.unwrap();
    }
}

fn read(file: &Path) -> (Value, Value) {
    let ledger = Ledger::read(file, Decimal::from(1000)).unwrap();
    (
        serde_json::to_value(ledger.results().unwrap()).unwrap(),
        serde_json::to_value(ledger.trades(None, 10).unwrap()).unwrap(),
    )
}

/// The bot's own balance after its last event, with funding counted when it was
/// paid rather than when the exit booked it.
fn saved_balance(session: &PaperSession) -> Decimal {
    let risk = session.runtime().persisted_risk();
    let booked: Decimal = risk.events.iter().filter_map(|event| event.funding).sum();
    let paid: Decimal = risk.funding.iter().map(|payment| payment.amount).sum();
    risk.events.last().unwrap().balance + booked - paid
}

fn amount(value: &Value) -> Decimal {
    value.as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn results_equal_the_saved_ledger_and_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("state.json");
    let (empty, none) = read(&file);
    assert_eq!(empty["asOf"], Value::Null);
    assert_eq!(amount(&empty["equityUsd"]), Decimal::from(1000));
    assert_eq!(none, json!({"items": [], "next": null}));

    let session = open_session(None);
    let at = |minutes: i64| T0 + minutes * MINUTES;
    play(
        &session,
        &file,
        [
            candle(at(50), 60_000.0),
            long(at(50), 60_000.0),
            candle(at(55), 60_100.0),
            book(at(55), 60_100.0),
            candle(at(60), 60_100.0),
            json!({"event": "funding_rate", "time": at(60), "rate": "0.0001"}),
            json!({"event": "funding_settled", "event_id": "funding", "observed_at_ms": at(60)}),
            candle(at(65), 60_620.0),
            book(at(65), 60_620.0),
            candle(at(70), 60_620.0),
            book(at(70), 60_620.0),
            candle(at(90), 60_500.0),
            long(at(90), 60_500.0),
            candle(at(95), 60_400.0),
            book(at(95), 60_400.0),
        ],
    )
    .await;

    let (results, trades) = read(&file);
    let total: Decimal = trades["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|trade| amount(&trade["pnlUsd"]))
        .sum();
    assert_eq!(amount(&results["balanceUsd"]), saved_balance(&session));
    assert_eq!(amount(&results["balanceUsd"]), Decimal::from(1000) + total);
    assert_eq!(amount(&results["realizedPnlUsd"]), total);
    assert_eq!(
        amount(&results["equityUsd"]),
        amount(&results["balanceUsd"]) + amount(&results["position"]["unrealizedPnlUsd"])
    );
    assert_eq!(results["closedTrades"], 1);
    assert_eq!(
        results["position"]["tradeId"],
        trades["items"][0]["tradeId"]
    );
    let (open_trade, closed) = (&trades["items"][0], &trades["items"][1]);
    assert_eq!(open_trade["closedAt"], Value::Null);
    assert_eq!(closed["exitReason"], "TARGET");
    assert_eq!(closed["executions"].as_array().unwrap().len(), 3);
    assert!(amount(&closed["fundingUsd"]) > Decimal::ZERO);

    let state = std::fs::read_to_string(&file).unwrap();
    assert_eq!(results["fundingPending"], false);
    let mut late: Value = serde_json::from_str(&state).unwrap();
    late["risk"]["funding_complete_through"] = json!(at(59));
    std::fs::write(&file, late.to_string()).unwrap();
    assert_eq!(read(&file).0["fundingPending"], true);
    let session = open_session(Some(&state));
    play(&session, &file, [candle(at(100), 60_400.0)]).await;
    let (resumed, unchanged) = read(&file);
    assert_eq!(unchanged, trades);
    assert_eq!(resumed["balanceUsd"], results["balanceUsd"]);
    play(
        &session,
        &file,
        [
            candle(at(105), 61_120.0),
            book(at(105), 61_120.0),
            candle(at(110), 61_120.0),
            book(at(110), 61_120.0),
        ],
    )
    .await;
    let (last, _) = read(&file);
    assert_eq!(last["position"], Value::Null);
    assert_eq!(last["closedTrades"], 2);
    assert_eq!(amount(&last["equityUsd"]), saved_balance(&session));

    let page = |before| {
        let ledger = Ledger::read(&file, Decimal::from(1000)).unwrap();
        serde_json::to_value(ledger.trades(before, 1).unwrap()).unwrap()
    };
    assert_eq!(page(None)["items"][0]["number"], 2);
    assert_eq!(page(Some(2))["items"][0], *closed);
    assert_eq!(page(Some(2))["next"], Value::Null);
    let ledger = Ledger::read(&file, Decimal::from(1000)).unwrap();
    let id = closed["tradeId"].as_str().unwrap();
    assert_eq!(
        serde_json::to_value(ledger.trade(id).unwrap()).unwrap(),
        *closed
    );
    assert!(ledger.trade("other").unwrap().is_none());
}
