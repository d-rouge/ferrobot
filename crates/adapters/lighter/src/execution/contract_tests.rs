#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! Offline verification of the Lighter execution client contract using
//! loopback HTTP and WebSocket servers. No venue credentials or real orders
//! are involved.
use super::*;
mod faults;
use crate::{account::ReadToken, signing::Operation};
use domain::model::{ClientOrderFill, ClientOrderId, Direction, MarketQuote, OrderId, Timestamp};
use domain::Decimal;
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;

const ACCOUNT: u64 = 7;
const MARKET_ID: u32 = 1;
const PRICE: i64 = 100;

#[derive(Clone)]
struct FakeOrder {
    id: u64,
    client: u64,
    is_ask: bool,
    reduce_only: bool,
    status: &'static str,
    filled: Decimal,
    remaining: Decimal,
    updated_at: u64,
    kind: Option<&'static str>,
    price: Decimal,
    trigger: Option<(Decimal, u64)>,
}

#[derive(Clone)]
struct FakeFill {
    trade_id: u64,
    order_id: u64,
    is_sell: bool,
    quantity: Decimal,
    price: Decimal,
    at: u64,
}

struct FakeState {
    next_nonce: u64,
    next_order: u64,
    next_trade: u64,
    clock: u64,
    position: Decimal,
    orders: BTreeMap<u64, FakeOrder>,
    fills: BTreeMap<u64, FakeFill>,
    /// Accept no new connection and drop the open ones.
    offline: bool,
}

impl FakeState {
    fn new() -> Self {
        Self {
            next_nonce: 7,
            next_order: ((u64::from(MARKET_ID) + 1) << 48) + 10,
            next_trade: 1_000,
            clock: 1_800_000_000_000,
            position: Decimal::ZERO,
            orders: BTreeMap::new(),
            fills: BTreeMap::new(),
            offline: false,
        }
    }

    fn tick(&mut self) -> u64 {
        self.clock = self.clock.saturating_add(1);
        self.clock
    }

    fn account_json(&self) -> Value {
        let sign = if self.position < Decimal::ZERO { -1 } else { 1 };
        let quantity = self.position.abs();
        let value = quantity * Decimal::from(PRICE);
        json!({
            "code": 200,
            "accounts": [{
                "index": ACCOUNT,
                "status": 0,
                "total_asset_value": "1000",
                "available_balance": "900",
                "positions": [{
                    "market_id": MARKET_ID,
                    "symbol": "BTC",
                    "sign": sign,
                    "position": quantity.to_string(),
                    "position_value": value.to_string(),
                    "avg_entry_price": PRICE.to_string(),
                    "unrealized_pnl": "0",
                    "liquidation_price": "0",
                    "initial_margin_fraction": "50"
                }],
                "bo_positions": []
            }],
            "next_cursor": ""
        })
    }

    fn order_row(&self, order: &FakeOrder) -> Value {
        let mut row = json!({
            "market_index": MARKET_ID,
            "owner_account_index": ACCOUNT,
            "order_index": order.id,
            "client_order_index": order.client,
            "is_ask": order.is_ask,
            "reduce_only": order.reduce_only,
            "status": order.status,
            "remaining_base_amount": order.remaining.to_string(),
            "filled_base_amount": order.filled.to_string(),
            "updated_at": order.updated_at
        });
        if let Some(kind) = order.kind {
            let (trigger, expiry) = order.trigger.unwrap_or((Decimal::ZERO, 0));
            row["type"] = json!(kind);
            row["price"] = json!(order.price.to_string());
            row["trigger_price"] = json!(trigger.to_string());
            row["trigger_status"] = json!("mark-price");
            row["time_in_force"] = json!("immediate-or-cancel");
            row["trigger_time"] = json!(0);
            row["order_expiry"] = json!(expiry);
        }
        row
    }

    fn trade_row(&self, fill: &FakeFill) -> Value {
        let other = ACCOUNT + 1;
        let (ask_account, bid_account, ask_id, bid_id) = if fill.is_sell {
            (ACCOUNT, other, fill.order_id, 999_999)
        } else {
            (other, ACCOUNT, 999_999, fill.order_id)
        };
        json!({
            "market_id": MARKET_ID,
            "trade_id": fill.trade_id,
            "ask_account_id": ask_account,
            "bid_account_id": bid_account,
            "ask_id": ask_id,
            "bid_id": bid_id,
            "size": fill.quantity.to_string(),
            "price": fill.price.to_string(),
            "timestamp": fill.at,
            "usd_amount": "100",
            "is_maker_ask": false,
            "maker_fee": 0,
            "taker_fee": 0,
            "ask_account_pnl": "0",
            "bid_account_pnl": "0"
        })
    }

    fn snapshots(&self) -> Vec<Value> {
        let sign = if self.position < Decimal::ZERO { -1 } else { 1 };
        let quantity = self.position.abs();
        let orders: Vec<Value> = self.orders.values().map(|o| self.order_row(o)).collect();
        let trades: Vec<Value> = self.fills.values().map(|f| self.trade_row(f)).collect();
        let event = |channel: &str, mut body: Value| {
            body["type"] = json!(format!("subscribed/{channel}"));
            body["channel"] = json!(format!("{channel}:{ACCOUNT}"));
            body
        };
        vec![
            event(
                "user_stats",
                json!({"stats": {
                    "portfolio_value": "1000",
                    "available_balance": "900",
                    "collateral": "1000"
                }}),
            ),
            event(
                "account_all_assets",
                json!({"assets": {
                    "3": {"asset_id": 3, "symbol": "USDC", "balance": "1000", "locked_balance": "0"}
                }}),
            ),
            event(
                "account_all_positions",
                json!({"positions": {
                    MARKET_ID.to_string(): {
                        "market_id": MARKET_ID,
                        "symbol": "BTC",
                        "sign": sign,
                        "position": quantity.to_string(),
                        "avg_entry_price": PRICE.to_string(),
                        "unrealized_pnl": "0"
                    }
                }}),
            ),
            event(
                "account_all_orders",
                json!({"orders": {MARKET_ID.to_string(): orders}}),
            ),
            event("account_all_trades", json!({"trades": trades})),
        ]
    }

    fn apply(&mut self, record: &SubmissionRecord) -> Result<(), Error> {
        let at = self.tick();
        let order_id = self.next_order;
        self.next_order = self.next_order.saturating_add(1);
        match &record.operation {
            Operation::Ioc => {
                self.orders.insert(
                    order_id,
                    FakeOrder {
                        id: order_id,
                        client: record.client_index,
                        is_ask: record.is_sell,
                        reduce_only: record.reduce_only,
                        status: "filled",
                        filled: record.quantity,
                        remaining: Decimal::ZERO,
                        updated_at: at,
                        kind: None,
                        price: Decimal::from(PRICE),
                        trigger: None,
                    },
                );
                let trade_id = self.next_trade;
                self.next_trade = self.next_trade.saturating_add(1);
                self.fills.insert(
                    trade_id,
                    FakeFill {
                        trade_id,
                        order_id,
                        is_sell: record.is_sell,
                        quantity: record.quantity,
                        price: Decimal::from(PRICE),
                        at,
                    },
                );
                let delta = if record.is_sell {
                    Decimal::ZERO.checked_sub(record.quantity).unwrap()
                } else {
                    record.quantity
                };
                let next = self.position.checked_add(delta).unwrap();
                if record.reduce_only
                    && ((self.position > Decimal::ZERO && next < Decimal::ZERO)
                        || (self.position < Decimal::ZERO && next > Decimal::ZERO))
                {
                    return Err(invalid("fake reduce-only crossed position"));
                }
                self.position = next;
            }
            Operation::Protect {
                kind,
                trigger,
                limit,
                expiry,
            } => {
                let kind = match kind {
                    TriggerKind::StopLoss => "stop-loss",
                    TriggerKind::TakeProfit => "take-profit",
                };
                self.orders.insert(
                    order_id,
                    FakeOrder {
                        id: order_id,
                        client: record.client_index,
                        is_ask: record.is_sell,
                        reduce_only: true,
                        status: "open",
                        filled: Decimal::ZERO,
                        remaining: record.quantity,
                        updated_at: at,
                        kind: Some(kind),
                        price: *limit,
                        trigger: Some((*trigger, *expiry)),
                    },
                );
            }
            Operation::Cancel { order_id } => {
                if let Some(order) = self.orders.get_mut(order_id) {
                    order.status = "canceled";
                    order.remaining = Decimal::ZERO;
                    order.updated_at = at;
                }
            }
            Operation::CancelMarket { .. } => {
                for order in self.orders.values_mut() {
                    if order.status == "open" {
                        order.status = "canceled";
                        order.remaining = Decimal::ZERO;
                        order.updated_at = at;
                    }
                }
            }
        }
        self.next_nonce = record.nonce.saturating_add(1);
        Ok(())
    }
}

struct FakeJournal {
    state: Arc<Mutex<FakeState>>,
    pending: Option<SubmissionRecord>,
}

#[async_trait]
impl SubmissionJournal for FakeJournal {
    fn pending(&self) -> Option<&SubmissionRecord> {
        self.pending.as_ref()
    }

    async fn submit(&mut self, tx: SignedTransaction) -> Result<Submission, WriteError> {
        if self.pending.is_some() {
            return Err(WriteError::Refused(unknown()));
        }
        let record = tx.record().clone();
        self.state
            .lock()
            .unwrap()
            .apply(&record)
            .map_err(WriteError::Refused)?;
        self.pending = Some(record);
        Ok(Submission::Acknowledged)
    }

    fn reconcile(&mut self, view: &AccountView) -> Result<bool, Error> {
        let Some(record) = self.pending.as_ref() else {
            return Ok(false);
        };
        let settled = if matches!(record.operation, Operation::Ioc) {
            record.reconcile(view)?.is_some()
        } else {
            record.management_outcome(view)?.is_some()
        };
        if settled {
            self.pending = None;
        }
        Ok(settled)
    }
}

async fn serve_http(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    if state.lock().unwrap().offline {
        return;
    }
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    if reader.read_line(&mut request).await.is_err() {
        return;
    }
    loop {
        let mut header = String::new();
        match reader.read_line(&mut header).await {
            Ok(0) | Err(_) => break,
            Ok(_) if header == "\r\n" || header == "\n" => break,
            Ok(_) => {}
        }
    }
    let path = request.split_whitespace().nth(1).unwrap_or("");
    let body = if path.starts_with("/api/v1/nextNonce") {
        let nonce = state.lock().unwrap().next_nonce;
        json!({"code": 200, "nonce": nonce})
    } else if path.starts_with("/api/v1/account?") {
        state.lock().unwrap().account_json()
    } else if path.starts_with("/api/v1/accountInactiveOrders") {
        json!({"code": 200, "orders": [], "next_cursor": ""})
    } else if path.starts_with("/api/v1/trades") {
        json!({"code": 200, "trades": [], "next_cursor": ""})
    } else {
        json!({"code": 404, "message": "unknown"})
    }
    .to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = reader.get_mut().write_all(response.as_bytes()).await;
}

async fn serve_ws(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    if state.lock().unwrap().offline {
        return;
    }
    let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    if socket
        .send(Message::text(r#"{"type":"connected"}"#))
        .await
        .is_err()
    {
        return;
    }
    for _ in 0..5 {
        let Some(Ok(Message::Text(_))) = socket.next().await else {
            return;
        };
    }
    let frames = state.lock().unwrap().snapshots();
    for frame in frames {
        if socket.send(Message::text(frame.to_string())).await.is_err() {
            return;
        }
    }
    loop {
        let message = tokio::select! {
            message = socket.next() => message,
            _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {
                if state.lock().unwrap().offline {
                    return;
                }
                continue;
            }
        };
        let Some(Ok(message)) = message else { return };
        match message {
            Message::Text(text) if text.contains("\"ping\"") => {
                let _ = socket.send(Message::text(r#"{"type":"pong"}"#)).await;
            }
            Message::Close(_) | Message::Ping(_) | Message::Pong(_) => {}
            _ => {}
        }
    }
}

async fn fake_venue(state: Arc<Mutex<FakeState>>) -> (String, String) {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest = format!("http://{}/api/v1/", http.local_addr().unwrap());
    let stream = format!("ws://{}", ws.local_addr().unwrap());
    let http_state = state.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = http.accept().await {
            let state = http_state.clone();
            tokio::spawn(serve_http(tcp, state));
        }
    });
    let ws_state = state;
    tokio::spawn(async move {
        while let Ok((tcp, _)) = ws.accept().await {
            let state = ws_state.clone();
            tokio::spawn(serve_ws(tcp, state));
        }
    });
    (rest, stream)
}

fn contract_market() -> Perpetual {
    Network::Testnet
        .decode_catalog(
            br#"{"code":200,"order_book_details":[
              {"market_id":1,"symbol":"BTC","market_type":"perp","status":"active","is_frozen":false,
               "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
               "min_initial_margin_fraction":500,"supported_size_decimals":3,"supported_price_decimals":2,
               "min_base_amount":"0.001","min_quote_amount":"0.5"}]}"#,
        )
        .unwrap()
        .pop()
        .unwrap()
}

fn contract_quote() -> MarketQuote {
    MarketQuote {
        bid: Decimal::from(100),
        ask: Decimal::new(1005, 1),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    }
}

fn contract_client(
    journal: Box<dyn SubmissionJournal>,
    rest: String,
    stream: String,
) -> TestnetExecution {
    let key = df_lighter_core::utils::sign::SecretKey::generate().unwrap();
    let signer = TestnetSigner::new(ACCOUNT, 4, &key.public_key().to_hex()).unwrap();
    let token = ReadToken::new(
        SecretString::new("synthetic".into()),
        Timestamp(now().unwrap() + 120_000),
    )
    .unwrap();
    TestnetExecution::with_urls(
        contract_market(),
        signer,
        SecretString::new(key.to_hex().as_str().to_owned()),
        token,
        journal,
        10,
        120_000,
        rest,
        stream,
    )
    .unwrap()
}

#[tokio::test]
async fn offline_execution_contract_covers_ioc_protection_cancellation_and_position_sync() {
    let state = Arc::new(Mutex::new(FakeState::new()));
    let (rest, stream) = fake_venue(state.clone()).await;
    let journal = FakeJournal {
        state: state.clone(),
        pending: None,
    };
    let symbol = contract_market().pair.symbol;
    let client = contract_client(Box::new(journal), rest, stream);

    let account = client.get_account_state().await.unwrap();
    assert!(account.equity > Decimal::ZERO);

    let info = client.get_instrument_info(&symbol).await.unwrap();
    assert!(info.tick_size > Decimal::ZERO && info.step_size > Decimal::ZERO);
    assert_eq!(
        client
            .prepare_market(&symbol, Decimal::from(2))
            .await
            .unwrap(),
        info.size_decimals
    );

    let quote = contract_quote();
    let quantity = Decimal::new(1, 2);
    let entry_id = ClientOrderId::new("11");
    let entry = client
        .execute_ioc(
            &symbol,
            Direction::Long,
            &quote,
            quantity,
            false,
            entry_id.clone(),
        )
        .await
        .unwrap();
    assert_eq!(entry.client_order_id, Some(entry_id.clone()));
    let resolved: ClientOrderFill = client
        .find_order_fills(entry_id.clone(), Timestamp(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved.client_order_id, entry_id);
    assert_eq!(resolved.order_ids, vec![entry.order_id]);
    assert_eq!(resolved.quantity, quantity);
    let totals = client
        .order_fills(entry.order_id, entry_id, Timestamp(0))
        .await
        .unwrap();
    assert_eq!(totals.quantity, quantity);

    let positions = client.get_positions().await.unwrap();
    assert!(positions
        .iter()
        .any(|p| p.symbol == symbol && p.quantity == quantity));
    assert_eq!(client.position_size(&symbol).await.unwrap(), quantity);

    let ids = [ClientOrderId::new("12"), ClientOrderId::new("13")];
    let protection = client
        .place_protection(
            &symbol,
            Direction::Long,
            quantity,
            Decimal::from(95),
            Decimal::from(105),
            info.size_decimals,
            "contract-trade",
            Some(ids.clone()),
        )
        .await
        .unwrap();
    assert_eq!(protection.client_order_ids, ids);
    let orders = client.open_orders(&symbol).await.unwrap();
    assert_eq!(
        orders
            .iter()
            .filter(|o| o.is_trigger && !o.is_position_tpsl)
            .count(),
        2
    );
    let stop_id = orders
        .iter()
        .find(|o| o.client_order_id == ids[0])
        .unwrap()
        .order_id;
    let target_id = orders
        .iter()
        .find(|o| o.client_order_id == ids[1])
        .unwrap()
        .order_id;
    client
        .cancel_order(&symbol, &OrderId(stop_id))
        .await
        .unwrap();
    client
        .cancel_by_client_order_ids(&symbol, &[ids[1].clone()])
        .await
        .unwrap();
    let orders = client.open_orders(&symbol).await.unwrap();
    assert!(!orders
        .iter()
        .any(|o| o.order_id == stop_id || o.order_id == target_id));

    for pair in [["14", "15"], ["16", "17"]] {
        client
            .place_protection(
                &symbol,
                Direction::Long,
                quantity,
                Decimal::from(95),
                Decimal::from(105),
                info.size_decimals,
                "contract-emergency",
                Some([ClientOrderId::new(pair[0]), ClientOrderId::new(pair[1])]),
            )
            .await
            .unwrap();
    }
    assert!(client.open_orders(&symbol).await.unwrap().len() >= 4);
    client.cancel_all_orders(Some(&symbol)).await.unwrap();
    assert!(client.open_orders(&symbol).await.unwrap().is_empty());
    assert!(client.cancel_all_orders(None).await.is_err());

    let exit_id = ClientOrderId::new("18");
    let exit = client
        .execute_ioc(&symbol, Direction::Short, &quote, quantity, true, exit_id)
        .await
        .unwrap();
    assert_eq!(exit.quantity, quantity);
    assert_eq!(client.position_size(&symbol).await.unwrap(), Decimal::ZERO);
    assert!(client
        .get_instrument_info(&Symbol::new("BTC-PERP", "mainnet", "perp"))
        .await
        .is_err());
}
