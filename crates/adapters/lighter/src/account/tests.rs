use super::*;
use serde_json::{json, Value};
use tokio::net::TcpListener;

fn position(size: &str) -> Value {
    json!({"market_id":1,"symbol":"BTC","position":size,"sign":-1,"avg_entry_price":"100","unrealized_pnl":"-2.25"})
}

fn trade(id: u64) -> Value {
    json!({"market_id":1,"trade_id":id,"ask_account_id":7,"bid_account_id":8,"ask_id":10,"bid_id":20,"size":"0.25","price":"100","timestamp":1234})
}

fn order() -> Value {
    json!({"market_index":1,"owner_account_index":7,"order_index":10,"client_order_index":5,
        "is_ask":true,"reduce_only":false,"status":"open","remaining_base_amount":"0.25",
        "filled_base_amount":"0.25","updated_at":1234})
}

fn event(op: &str, channel: &str, mut data: Value) -> Value {
    data["type"] = json!(format!("{op}/{channel}"));
    data["channel"] = json!(format!("{channel}:7"));
    data
}

fn snapshots() -> Vec<Value> {
    vec![
        event(
            "subscribed",
            "user_stats",
            json!({"stats":{"portfolio_value":"100.25","available_balance":"80","collateral":"99"}}),
        ),
        event(
            "subscribed",
            "account_all_positions",
            json!({"positions":{"1":position("0.25")}}),
        ),
        event(
            "subscribed",
            "account_all_assets",
            json!({"assets":{"3":{"asset_id":3,"symbol":"USDC","balance":"5","locked_balance":"1"}}}),
        ),
        event(
            "subscribed",
            "account_all_orders",
            json!({"orders":{"1":[order()]}}),
        ),
        event(
            "subscribed",
            "account_all_trades",
            json!({"trades":[trade(42)]}),
        ),
    ]
}

fn connected() -> wire::State {
    let mut state = wire::State::new(7, 1, Symbol::new("BTC-PERP", "testnet", "perp"), 1);
    state.apply(r#"{"type":"connected"}"#).unwrap();
    state
}
fn ready() -> wire::State {
    let mut state = connected();
    for frame in snapshots() {
        assert!(state.view().is_none());
        state.apply(&frame.to_string()).unwrap();
    }
    state
}

#[test]
fn incomplete_snapshots_and_sparse_updates_do_not_flatten_positions() {
    let mut state = ready();
    let sparse = event("update", "account_all_positions", json!({"positions":{}}));
    state.apply(&sparse.to_string()).unwrap();
    let view = state.view().unwrap();
    assert_eq!(
        view.position.as_ref().unwrap().signed_size,
        Decimal::new(-25, 2)
    );
    assert_eq!(view.assets.get(&3).unwrap().locked, Decimal::ONE);
    assert_eq!(view.stats.portfolio_value, Decimal::new(10025, 2));
    let flat = event(
        "update",
        "account_all_positions",
        json!({"positions":{"1":position("0")}}),
    );
    state.apply(&flat.to_string()).unwrap();
    assert!(state.view().unwrap().position.is_none());
}

#[test]
fn reconciles_fills_in_either_order_and_rejects_conflicting_replay() {
    let mut state = ready();
    let report = |s: &wire::State| s.view().unwrap().coverage(10).unwrap();
    assert_eq!(report(&state), Coverage::Matched);
    let fills = event(
        "update",
        "account_all_trades",
        json!({"trades":{"1":[trade(42),trade(43)]}}),
    );
    state.apply(&fills.to_string()).unwrap();
    assert_eq!(report(&state), Coverage::AheadOfOrder);
    assert_eq!(state.view().unwrap().fills.len(), 2);
    let mut done = order();
    done["status"] = json!("filled");
    done["filled_base_amount"] = json!("0.50");
    done["remaining_base_amount"] = json!("0");
    done["updated_at"] = json!(1240);
    let update = event(
        "update",
        "account_all_orders",
        json!({"orders":{"1":[done,order()]}}),
    );
    state.apply(&update.to_string()).unwrap();
    assert_eq!(report(&state), Coverage::Matched);
    assert!(!state
        .view()
        .unwrap()
        .orders
        .get(&10)
        .unwrap()
        .status
        .active());
    let mut reverse = ready();
    reverse.apply(&update.to_string()).unwrap();
    assert_eq!(report(&reverse), Coverage::MissingFills);
    reverse.apply(&fills.to_string()).unwrap();
    assert_eq!(report(&reverse), Coverage::Matched);
    let mut conflict = fills;
    conflict["trades"]["1"][0]["price"] = json!("101");
    assert!(state.apply(&conflict.to_string()).is_err());
}

#[test]
fn rejects_malformed_wrong_scope_and_errors_without_echoing_payload() {
    let mut foreign = order();
    foreign["owner_account_index"] = json!(9);
    let mut unrelated = trade(7);
    unrelated["ask_account_id"] = json!(9);
    for frame in [
        event(
            "update",
            "account_all_orders",
            json!({"orders":{"1":[foreign]}}),
        ),
        event(
            "update",
            "account_all_trades",
            json!({"trades":{"1":[unrelated]}}),
        ),
        event(
            "update",
            "account_all_positions",
            json!({"positions":{"2":position("0")}}),
        ),
        event(
            "update",
            "account_all_positions",
            json!({"positions":{"1":position("-0.1")}}),
        ),
        event("update", "account_all_assets", json!({"assets":null})),
        json!({"type":"update/account_all_positions","channel":"account_all_positions:99","positions":{}}),
        json!({"error":{"message":"do-not-echo"}}),
        json!({"type":"error","message":"do-not-echo"}),
    ] {
        let error = ready().apply(&frame.to_string()).err().unwrap();
        assert!(!error.message().contains("do-not-echo"));
    }
    assert!(connected().apply("{").is_err());
    let early = event("update", "account_all_orders", json!({"orders":{}}));
    assert!(connected().apply(&early.to_string()).is_err());
}

fn token() -> ReadToken {
    ReadToken::new(
        SecretString::new("synthetic".into()),
        Timestamp(now().unwrap() + 60_000),
    )
    .unwrap()
}

#[tokio::test]
async fn reconnect_reauthenticates_and_replaces_all_snapshots() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut feed = AccountFeed {
        rest: format!("http://{}/api/v1/", http.local_addr().unwrap()),
        history_requested: false,
        outstanding: BTreeSet::new(),
        url: format!("ws://{}", listener.local_addr().unwrap()),
        account: 7,
        market: 1,
        symbol: Symbol::new("BTC-PERP", "testnet", "perp"),
        token: token(),
        generation: 0,
        session: None,
    };
    let server = async {
        for round in 0..2 {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            socket
                .send(Message::text(r#"{"type":"connected"}"#))
                .await
                .unwrap();
            for name in CHANNELS {
                let frame = socket.next().await.unwrap().unwrap();
                let request: Value = serde_json::from_slice(&frame.into_data()).unwrap();
                assert_eq!(request["channel"], format!("{name}/7"));
                assert_eq!(request["type"], "subscribe");
                assert!(request["auth"] == "synthetic");
            }
            socket
                .send(Message::text(r#"{"type":"ping"}"#))
                .await
                .unwrap();
            assert_eq!(
                socket.next().await.unwrap().unwrap(),
                Message::text(r#"{"type":"pong"}"#)
            );
            let mut frames = snapshots();
            if round == 1 {
                frames[1]["positions"] = json!({});
                frames[3]["orders"] = json!({});
                frames[4]["trades"] = json!([]);
            }
            for frame in frames {
                socket.send(Message::text(frame.to_string())).await.unwrap()
            }
            if round == 0 {
                socket.close(None).await.unwrap();
            } else {
                reply(
                    &http,
                    "accountInactiveOrders",
                    None,
                    json!({"code":200,"orders":[]}),
                )
                .await;
                reply(&http, "trades", None, json!({"code":200,"trades":[]})).await;
                let _ = socket.next().await;
            }
        }
    };
    let client = async {
        let first = feed.next_view().await.unwrap();
        assert!(first.position.is_some());
        assert!(first.history.is_none());
        let original = first.generation;
        let second = feed.next_view().await.unwrap();
        assert!(second.generation > original);
        assert!(second.position.is_none() && second.orders.is_empty() && second.fills.is_empty());
        assert_eq!(second.coverage(10).unwrap(), Coverage::UnknownOrder);
        assert!(second
            .history
            .as_ref()
            .unwrap()
            .unresolved_orders
            .contains(&10));
        feed.replace_token(token());
        assert!(feed.session.is_none());
        feed.token.expires_at = Timestamp(0);
        assert!(matches!(feed.next_view().await, Err(Error::Http4xx { .. })));
    };
    tokio::join!(server, client);
}

async fn reply(listener: &TcpListener, path: &str, cursor: Option<&str>, body: Value) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let (tcp, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(tcp);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut headers).await.unwrap() > 0);
    }
    let request = headers.lines().next().unwrap();
    assert!(request.starts_with(&format!("GET /api/v1/{path}?")));
    assert!(!request.contains("synthetic"));
    assert!(headers
        .lines()
        .any(|h| h.eq_ignore_ascii_case("authorization: synthetic")));
    let url = reqwest::Url::parse(&format!(
        "http://localhost{}",
        request.split_whitespace().nth(1).unwrap()
    ))
    .unwrap();
    let params: BTreeMap<_, _> = url.query_pairs().collect();
    assert_eq!(params["account_index"], "7");
    if path == "positionFunding" {
        assert_eq!(params["market_ids"], "1");
        assert_eq!(params["start_timestamp"], "1000");
        assert_eq!(params["end_timestamp"], "7200000");
    } else {
        assert_eq!(params["market_id"], "1");
    }
    assert_eq!(params.get("cursor").map(|v| v.as_ref()), cursor);
    if path == "trades" {
        assert_eq!(params["sort_by"], "timestamp");
        assert_eq!(params["aggregate"], "false");
    }
    let body = body.to_string();
    let response=format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len());
    reader
        .get_mut()
        .write_all(response.as_bytes())
        .await
        .unwrap();
}

async fn mock_backfill(pages: Vec<(&str, Option<&str>, Value)>) -> Result<Session, Error> {
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let feed = AccountFeed {
        url: format!("ws://{}", ws.local_addr().unwrap()),
        rest: format!("http://{}/api/v1/", http.local_addr().unwrap()),
        history_requested: true,
        outstanding: BTreeSet::from([10, 11]),
        account: 7,
        market: 1,
        symbol: Symbol::new("BTC-PERP", "testnet", "perp"),
        token: token(),
        generation: 1,
        session: None,
    };
    let server = async {
        let (tcp, _) = ws.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
        socket
            .send(Message::text(r#"{"type":"ping"}"#))
            .await
            .unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap(),
            Message::text(r#"{"type":"pong"}"#)
        );
        for (path, cursor, page) in pages {
            reply(&http, path, cursor, page).await
        }
        socket
    };
    let client = async {
        let mut session = Session {
            socket: connect(&feed.url).await.unwrap(),
            state: ready(),
        };
        session.backfill(&feed).await?;
        Ok(session)
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client)
    })
    .await
    .unwrap()
    .1
}

#[tokio::test]
async fn paginated_history_merges_overlap_and_resolves_terminal_orders() {
    let mut done = order();
    done["status"] = json!("filled");
    done["updated_at"] = json!(1300);
    done["remaining_base_amount"] = json!("0");
    done["filled_base_amount"] = json!("0.50");
    let session = mock_backfill(vec![
        (
            "accountInactiveOrders",
            None,
            json!({"code":200,"orders":[done],"next_cursor":"a&b=+"}),
        ),
        (
            "accountInactiveOrders",
            Some("a&b=+"),
            json!({"code":200,"orders":[done]}),
        ),
        (
            "trades",
            None,
            json!({"code":200,"trades":[trade(43)],"next_cursor":"next"}),
        ),
        (
            "trades",
            Some("next"),
            json!({"code":200,"trades":[trade(43),trade(42)],"next_cursor":""}),
        ),
    ])
    .await
    .unwrap();
    let view = session.state.view().unwrap();
    let history = view.history.as_ref().unwrap();
    assert!(history.orders_exhausted && history.trades_exhausted);
    assert_eq!(history.unresolved_orders, BTreeSet::from([11]));
    assert_eq!(view.fills.len(), 2);
    assert_eq!(view.coverage(10).unwrap(), Coverage::Matched);
    assert_eq!(view.orders[&10].status, Status::Filled);
}

#[tokio::test]
async fn invalid_history_cannot_be_reported_as_reconciled() {
    let mut foreign = trade(3);
    foreign["market_id"] = json!(2);
    let mut conflict = trade(42);
    conflict["price"] = json!("105");
    let repeated = json!({"code":200,"orders":[],"next_cursor":"same"});
    let orders = (
        "accountInactiveOrders",
        None,
        json!({"code":200,"orders":[]}),
    );
    for pages in [
        vec![
            ("accountInactiveOrders", None, repeated.clone()),
            ("accountInactiveOrders", Some("same"), repeated),
        ],
        vec![
            orders.clone(),
            ("trades", None, json!({"code":200,"trades":[foreign]})),
        ],
        vec![
            orders.clone(),
            ("trades", None, json!({"code":200,"trades":[conflict]})),
        ],
        vec![
            orders,
            ("trades", None, json!({"code":403,"message":"synthetic"})),
        ],
        vec![(
            "accountInactiveOrders",
            None,
            json!({"code":200,"orders":[order()]}),
        )],
    ] {
        let error = mock_backfill(pages).await.err().unwrap();
        assert!(!error.message().contains("synthetic"));
    }
}

#[tokio::test]
async fn page_budget_marks_only_the_truncated_series() {
    let cursors: Vec<_> = (0..10).map(|i| i.to_string()).collect();
    let mut previous = None;
    let mut pages = Vec::new();
    for cursor in &cursors {
        pages.push((
            "accountInactiveOrders",
            previous,
            json!({"code":200,"orders":[],"next_cursor":cursor}),
        ));
        previous = Some(cursor.as_str());
    }
    pages.push(("trades", None, json!({"code":200,"trades":[]})));
    let session = mock_backfill(pages).await.unwrap();
    let history = session.state.view().unwrap().history.as_ref().unwrap();
    assert!(!history.orders_exhausted);
    assert!(history.trades_exhausted);
    assert_eq!(history.order_pages, cursors.len());
}

#[test]
fn trigger_snapshot_keeps_price_expiry_and_waiting_state() {
    let mut row = order();
    row["type"] = json!("stop-loss");
    row["trigger_price"] = json!("95.50");
    row["price"] = json!("94");
    row["order_expiry"] = json!(1792918063399_u64);
    row["trigger_status"] = json!("mark-price");
    row["trigger_time"] = json!(0);
    row["time_in_force"] = json!("immediate-or-cancel");
    row["reduce_only"] = json!(true);
    row["order_index"] = json!(1_u64 << 48);
    let mut state = ready();
    let update = |row: &Value| {
        event(
            "update",
            "account_all_orders",
            json!({"orders":{"1":[row]}}),
        )
        .to_string()
    };
    state.apply(&update(&row)).unwrap();
    let trigger = state
        .view()
        .unwrap()
        .orders
        .get(&(1_u64 << 48))
        .unwrap()
        .trigger
        .as_ref()
        .unwrap();
    assert!(trigger.waiting_for_mark);
    assert_eq!(trigger.price, Decimal::new(955, 1));
    assert_eq!(trigger.limit, Decimal::from(94));
    row["trigger_price"] = json!("-1");
    assert!(state.apply(&update(&row)).is_err());
}

#[test]
fn matches_private_fees_and_pnl_to_our_side_across_sparse_replays() {
    for (maker, expected) in [(true, 25), (false, 75)] {
        let mut state = ready();
        let update = |row| {
            event(
                "update",
                "account_all_trades",
                json!({"trades":{"1":[row]}}),
            )
            .to_string()
        };
        let mut row = trade(42);
        row["usd_amount"] = json!("25");
        row["is_maker_ask"] = json!(maker);
        row["maker_fee"] = json!(1);
        row["taker_fee"] = json!(3);
        row["ask_account_pnl"] = json!("-2");
        row["bid_account_pnl"] = json!("2");
        state.apply(&update(row.clone())).unwrap();
        state.apply(&update(trade(42))).unwrap();
        let fill = &state.view().unwrap().fills[&42];
        assert_eq!(fill.fee, Some(Decimal::new(expected, 6)));
        assert_eq!(fill.realized_pnl, Some(Decimal::from(-2)));
        row["ask_account_pnl"] = json!("0");
        assert!(state.apply(&update(row)).is_err());
    }
}

#[cfg(feature = "testnet-signing")]
#[tokio::test]
async fn funding_pages_merge_overlap_and_reject_conflicting_payments() {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let feed = AccountFeed {
        url: String::new(),
        rest: format!("http://{}/api/v1/", http.local_addr().unwrap()),
        account: 7,
        market: 1,
        symbol: Symbol::new("BTC-PERP", "testnet", "perp"),
        token: token(),
        generation: 1,
        session: None,
        history_requested: false,
        outstanding: BTreeSet::new(),
    };
    let payment =
        |id, time, change| json!({"market_id":1,"funding_id":id,"timestamp":time,"change":change});
    for conflict in [false, true] {
        let server = async {
            reply(
                &http,
                "positionFunding",
                None,
                json!({"code":200,"position_fundings":[payment(42,7200,"1")],"next_cursor":"a+b"}),
            )
            .await;
            reply(&http,"positionFunding",Some("a+b"),json!({"code":200,"position_fundings":[payment(42,7200,if conflict{"2"}else{"1"}),payment(41,3600,"-3")]})).await;
        };
        let (_, result) =
            tokio::join!(server, feed.payments(Timestamp(1000), Timestamp(7_200_000)));
        if conflict {
            assert!(result.is_err());
        } else {
            let charges = result.unwrap();
            assert_eq!(charges.len(), 2);
            assert!(charges[0].charge_time < charges[1].charge_time);
            assert_eq!(charges[0].amount, Decimal::from(3));
            assert_eq!(charges[1].amount, Decimal::from(-1));
        }
    }
}
