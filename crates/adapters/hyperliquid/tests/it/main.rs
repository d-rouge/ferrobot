//! Integration tests for the WebSocket-first Hyperliquid transport.
//!
//! These run against a minimal in-process WebSocket + HTTP server, so they
//! exercise real TCP, the `hypersdk` client, reconnects and the HTTP fallback
//! without touching the network or a real account.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use domain::model::{ClientOrderId, Direction, MarketQuote, Symbol, Timestamp};
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient, MarketDataStream, Provider, WriteError};
mod faults;
mod provider;
use hyperliquid::{
    ConnectionConfig, Endpoints, HyperliquidAdapter, HyperliquidConnection, MarketDataState,
    TransportError,
};
use hypersdk::hypercore::types::{Action, Incoming, Subscription};
use hypersdk::hypercore::Chain;
use hypersdk::Address;
use secrecy::SecretString;
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Mutex, Notify};
use tokio::time::timeout;

/// Public Hardhat account/key pair; never used against a real venue.
const TEST_ACCOUNT: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";
const TEST_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

struct MockState {
    connections: AtomicU64,
    candles: AtomicU64,
    next_oid: AtomicU64,
    subscriptions: Mutex<Vec<Value>>,
    posts: Mutex<Vec<Value>>,
    open_orders: Mutex<Vec<Value>>,
    canceled: Mutex<Vec<Value>>,
    history_only: std::sync::atomic::AtomicBool,
    cancel_fail_oids: Mutex<Vec<u64>>,
    snapshot_batches: Mutex<Vec<Vec<Value>>>,
    live_candles: Mutex<Vec<Value>>,
    order_status_override: Mutex<Option<Value>>,
    fills_override: std::sync::Mutex<Option<Value>>,
    l2_book: std::sync::Mutex<Value>,
    funding_rates: std::sync::Mutex<Value>,
    fees: std::sync::Mutex<Value>,
    asset_ctxs: std::sync::Mutex<Value>,
    predicted_fundings: std::sync::Mutex<Value>,
    ledger_updates: std::sync::Mutex<Value>,
    abstraction: std::sync::Mutex<Value>,
    hang_action: std::sync::Mutex<bool>,
    /// Reply to every socket post of this type with a venue `error` payload.
    post_error: std::sync::Mutex<Option<(&'static str, &'static str)>>,
    funding_updates: std::sync::Mutex<Value>,
    http_status: AtomicU64,
    /// Drop every new connection without an answer.
    offline: std::sync::atomic::AtomicBool,
    flood_bbo: std::sync::Mutex<usize>,
    http_requests: AtomicU64,
    batch: std::sync::OnceLock<tokio::sync::Barrier>,
    active: AtomicU64,
    peak: AtomicU64,
    hip3_active: std::sync::Mutex<bool>,
    agent_owner: std::sync::Mutex<Address>,
    drop_tx: watch::Sender<u64>,
}

struct MockServer {
    base: String,
    websocket: String,
    state: Arc<MockState>,
    _notify: Arc<Notify>,
}

impl MockServer {
    async fn start(reject_websocket: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (drop_tx, _) = watch::channel(0_u64);
        let state = Arc::new(MockState {
            connections: AtomicU64::new(0),
            candles: AtomicU64::new(0),
            next_oid: AtomicU64::new(5000),
            subscriptions: Mutex::new(Vec::new()),
            posts: Mutex::new(Vec::new()),
            open_orders: Mutex::new(Vec::new()),
            canceled: Mutex::new(Vec::new()),
            history_only: Default::default(),
            cancel_fail_oids: Mutex::new(Vec::new()),
            snapshot_batches: Mutex::new(Vec::new()),
            live_candles: Mutex::new(Vec::new()),
            order_status_override: Mutex::new(None),
            fills_override: std::sync::Mutex::new(None),
            l2_book: std::sync::Mutex::new(json!({
                "coin": "BTC",
                "time": 0_u64,
                "levels": [[], []]
            })),
            funding_rates: std::sync::Mutex::new(json!([])),
            fees: std::sync::Mutex::new(json!({
                "userAddRate":"-0.00001","userCrossRate":"0.00045",
                "userSpotAddRate":"0.0004","userSpotCrossRate":"0.0007"
            })),
            asset_ctxs: std::sync::Mutex::new(json!([
                {"funding":"0.0001"},{"funding":"-0.00002"}
            ])),
            // Shape of the live `predictedFundings` reply: per coin, per venue.
            predicted_fundings: std::sync::Mutex::new(json!([
                ["ETH", [
                    ["BinPerp", {"fundingRate":"0.0001","nextFundingTime":1800000000000_u64,"fundingIntervalHours":8}],
                    ["HlPerp", {"fundingRate":"0.0001","nextFundingTime":1800000000000_u64,"fundingIntervalHours":1}]
                ]],
                ["BTC", [
                    ["BinPerp", {"fundingRate":"0.00003","nextFundingTime":1800000000000_u64,"fundingIntervalHours":8}],
                    ["HlPerp", {"fundingRate":"-0.00002","nextFundingTime":1800000000000_u64,"fundingIntervalHours":1}]
                ]]
            ])),
            ledger_updates: std::sync::Mutex::new(json!([])),
            abstraction: std::sync::Mutex::new(json!("disabled")),
            hang_action: std::sync::Mutex::new(false),
            post_error: std::sync::Mutex::new(None),
            funding_updates: std::sync::Mutex::new(json!([])),
            http_status: AtomicU64::new(200),
            offline: Default::default(),
            flood_bbo: std::sync::Mutex::new(0),
            http_requests: AtomicU64::new(0),
            batch: Default::default(),
            active: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            hip3_active: std::sync::Mutex::new(false),
            agent_owner: std::sync::Mutex::new(TEST_ACCOUNT.parse().unwrap()),
            drop_tx,
        });
        let notify = Arc::new(Notify::new());

        let accept_state = state.clone();
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let state = accept_state.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(socket, state, reject_websocket).await;
                });
            }
        });

        Self {
            base: format!("http://{addr}"),
            websocket: format!("ws://{addr}/ws"),
            state,
            _notify: notify,
        }
    }

    fn endpoints(&self) -> Endpoints {
        Endpoints::new(self.base.parse().unwrap(), self.websocket.parse().unwrap())
    }

    fn disconnect_all(&self) {
        let next = *self.state.drop_tx.borrow() + 1;
        let _ = self.state.drop_tx.send(next);
    }

    fn set_agent_owner(&self, owner: Address) {
        *self.state.agent_owner.lock().unwrap() = owner;
    }

    fn set_hip3_active(&self, active: bool) {
        *self.state.hip3_active.lock().unwrap() = active;
    }

    async fn set_snapshot_batches(&self, batches: Vec<Vec<Value>>) {
        *self.state.snapshot_batches.lock().await = batches;
    }

    async fn push_live_candle(&self, candle: Value) {
        self.state.live_candles.lock().await.push(candle);
    }

    async fn set_order_status_override(&self, statuses: Option<Value>) {
        *self.state.order_status_override.lock().await = statuses;
    }

    fn set_l2_book(&self, book: Value) {
        *self.state.l2_book.lock().unwrap() = book;
    }

    fn set_fees(&self, fees: Value) {
        *self.state.fees.lock().unwrap() = fees;
    }

    fn set_asset_ctxs(&self, contexts: Value) {
        *self.state.asset_ctxs.lock().unwrap() = contexts;
    }

    fn set_predicted_fundings(&self, fundings: Value) {
        *self.state.predicted_fundings.lock().unwrap() = fundings;
    }

    fn set_abstraction(&self, mode: &str) {
        *self.state.abstraction.lock().unwrap() = json!(mode);
    }

    fn set_ledger_updates(&self, updates: Value) {
        *self.state.ledger_updates.lock().unwrap() = updates;
    }

    fn set_fills(&self, fills: Value) {
        *self.state.fills_override.lock().unwrap() = Some(fills);
    }

    fn set_hang_action(&self, hang: bool) {
        *self.state.hang_action.lock().unwrap() = hang;
    }

    fn set_post_error(&self, error: Option<(&'static str, &'static str)>) {
        *self.state.post_error.lock().unwrap() = error;
    }

    fn set_funding_updates(&self, updates: Value) {
        *self.state.funding_updates.lock().unwrap() = updates;
    }

    fn set_http_status(&self, status: u64) {
        self.state.http_status.store(status, Ordering::SeqCst);
    }

    fn set_flood_bbo(&self, messages: usize) {
        *self.state.flood_bbo.lock().unwrap() = messages;
    }

    fn http_requests(&self) -> u64 {
        self.state.http_requests.load(Ordering::SeqCst)
    }

    async fn wait_connections(&self, expected: u64) {
        timeout(Duration::from_secs(10), async {
            loop {
                if self.state.connections.load(Ordering::SeqCst) >= expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("server did not observe the expected reconnect");
    }
}

fn test_config() -> ConnectionConfig {
    ConnectionConfig {
        request_timeout: Duration::from_secs(5),
        connect_wait: Duration::from_secs(3),
        retry_attempts: 2,
        retry_base_delay: Duration::from_millis(50),
        retry_max_delay: Duration::from_millis(200),
        http_fallback: true,
        reconnect_base_delay: Duration::from_millis(100),
        reconnect_max_delay: Duration::from_millis(500),
        force_reconnect_after_timeouts: 2,
        connect_timeout: Duration::from_secs(2),
        operation_timeout: Duration::from_secs(10),
        max_inflight_requests: 16,
        max_pending_requests: 64,
        max_routes: 32,
        route_buffer: 64,
        rate_limit_capacity: 10_000.0,
        rate_limit_refill_per_second: 10_000.0,
        rate_limit_file: None,
    }
}

fn connect(server: &MockServer, config: ConnectionConfig) -> HyperliquidConnection {
    HyperliquidConnection::new(
        Chain::Testnet,
        TEST_ACCOUNT.parse::<Address>().unwrap(),
        &SecretString::new(TEST_KEY.to_string()),
        server.endpoints(),
        config,
    )
    .unwrap()
}

async fn handle_connection(
    mut socket: TcpStream,
    state: Arc<MockState>,
    reject_websocket: bool,
) -> std::io::Result<()> {
    if state.offline.load(Ordering::SeqCst) {
        return Ok(());
    }
    let head = read_http_head(&mut socket).await?;
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");

    if path != "/ws" {
        return handle_http(&mut socket, &head, &state).await;
    }

    if reject_websocket {
        socket
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            .await?;
        return Ok(());
    }

    let key = header_value(&head, "sec-websocket-key").unwrap_or_default();
    let accept = websocket_accept(&key);
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    socket.write_all(response.as_bytes()).await?;

    state.connections.fetch_add(1, Ordering::SeqCst);
    let mut drop_rx = state.drop_tx.subscribe();
    let _ = drop_rx.borrow_and_update();

    loop {
        let frame = tokio::select! {
            frame = read_frame(&mut socket) => frame?,
            changed = drop_rx.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                socket.write_all(&close_frame()).await?;
                return Ok(());
            }
        };
        let Some((opcode, payload)) = frame else {
            return Ok(());
        };
        match opcode {
            0x1 => {
                let Ok(message) = serde_json::from_slice::<Value>(&payload) else {
                    continue;
                };
                handle_client_message(&mut socket, &state, message).await?;
            }
            0x8 => return Ok(()),
            0x9 => socket.write_all(&pong_frame(&payload)).await?,
            0xA => {}
            _ => {}
        }
    }
}

async fn handle_client_message(
    socket: &mut TcpStream,
    state: &MockState,
    message: Value,
) -> std::io::Result<()> {
    match message.get("method").and_then(Value::as_str) {
        Some("subscribe") => {
            if let Some(subscription) = message.get("subscription") {
                state.subscriptions.lock().await.push(subscription.clone());
                if subscription.get("type").and_then(Value::as_str) == Some("candle") {
                    if subscription.get("coin").and_then(Value::as_str) == Some("BAD") {
                        write_text(
                            socket,
                            &json!({
                                "channel": "error",
                                "data": "unknown coin BAD"
                            })
                            .to_string(),
                        )
                        .await?;
                        return Ok(());
                    }
                    let mut live = state.live_candles.lock().await;
                    let message = if live.is_empty() {
                        let index = state.candles.fetch_add(1, Ordering::SeqCst);
                        candle_message(index)
                    } else {
                        live.remove(0)
                    };
                    drop(live);
                    write_text(socket, &message.to_string()).await?;
                }
                if subscription.get("type").and_then(Value::as_str) == Some("userFills") {
                    let user = subscription
                        .get("user")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let fill = user_fill();
                    let own = json!({
                        "channel": "userFills",
                        "data": {
                            "isSnapshot": false,
                            "user": user,
                            "fills": [fill.clone()]
                        }
                    });
                    let other = json!({
                        "channel": "userFills",
                        "data": {
                            "isSnapshot": false,
                            "user": "0x0000000000000000000000000000000000000009",
                            "fills": [fill]
                        }
                    });
                    write_text(socket, &own.to_string()).await?;
                    write_text(socket, &other.to_string()).await?;
                }
                if subscription.get("type").and_then(Value::as_str) == Some("bbo") {
                    let count = *state.flood_bbo.lock().unwrap();
                    for _ in 0..count {
                        let message = json!({
                            "channel": "bbo",
                            "data": {
                                "coin": "BTC",
                                "time": 1_700_000_000_000_u64,
                                "bbo": [
                                    { "px": "100.0", "sz": "1.0", "n": 1 },
                                    { "px": "100.1", "sz": "1.0", "n": 1 }
                                ]
                            }
                        });
                        write_text(socket, &message.to_string()).await?;
                    }
                }
            }
        }
        Some("post") => {
            state.posts.lock().await.push(message.clone());
            let id = message.get("id").and_then(Value::as_u64).unwrap_or(0);
            let request = message.get("request").cloned().unwrap_or(Value::Null);
            let failure = *state.post_error.lock().unwrap();
            if let Some((_, payload)) = failure
                .filter(|(kind, _)| request.get("type").and_then(Value::as_str) == Some(*kind))
            {
                let reply = json!({
                    "channel": "post",
                    "data": { "id": id, "response": { "type": "error", "payload": payload } }
                });
                return write_text(socket, &reply.to_string()).await;
            }
            match request.get("type").and_then(Value::as_str) {
                Some("info") => {
                    let body = request.get("payload").cloned().unwrap_or(Value::Null);
                    // The pending-request test asks for a reply the server
                    // never sends.
                    if body.get("type").and_then(Value::as_str) == Some("hang") {
                        return Ok(());
                    }
                    let reply = json!({
                        "channel": "post",
                        "data": {
                            "id": id,
                            "response": {
                                "type": "info",
                                "payload": {
                                    "type": body.get("type").cloned().unwrap_or(Value::Null),
                                    "data": info_payload(&body, state).await,
                                }
                            }
                        }
                    });
                    write_text(socket, &reply.to_string()).await?;
                }
                Some("action") => {
                    let action_request = request.get("payload").cloned().unwrap_or(Value::Null);
                    let action = action_request.get("action").cloned().unwrap_or(Value::Null);
                    if *state.hang_action.lock().unwrap()
                        && action.get("type").and_then(Value::as_str).is_some()
                    {
                        return Ok(());
                    }
                    let response = match action.get("type").and_then(Value::as_str) {
                        Some("order") => order_response(state, &action).await,
                        Some("cancel") => cancel_response(state, &action, false).await,
                        Some("cancelByCloid") => cancel_response(state, &action, true).await,
                        _ => json!({ "type": "default" }),
                    };
                    let reply = json!({
                        "channel": "post",
                        "data": {
                            "id": id,
                            "response": {
                                "type": "action",
                                "payload": { "status": "ok", "response": response }
                            }
                        }
                    });
                    write_text(socket, &reply.to_string()).await?;
                }
                _ => {}
            }
        }
        Some("ping") => write_text(socket, "{\"channel\":\"pong\"}").await?,
        _ => {}
    }
    Ok(())
}

async fn info_payload(body: &Value, state: &MockState) -> Value {
    let open_orders = state.open_orders.lock().await.clone();
    let hip3_active = *state.hip3_active.lock().unwrap();
    let agent_owner = *state.agent_owner.lock().unwrap();
    match body.get("type").and_then(Value::as_str) {
        Some("clearinghouseState") => {
            if body.get("dex").is_some() {
                json!({
                    "marginSummary": {
                        "accountValue": "0",
                        "totalNtlPos": "0",
                        "totalRawUsd": "0",
                        "totalMarginUsed": "0"
                    },
                    "crossMarginSummary": {
                        "accountValue": "0",
                        "totalNtlPos": "0",
                        "totalRawUsd": "0",
                        "totalMarginUsed": "0"
                    },
                    "crossMaintenanceMarginUsed": "0",
                    "withdrawable": "0",
                    "assetPositions": [],
                    "time": 1_700_000_000_000_u64
                })
            } else {
                json!({
                    "marginSummary": {
                        "accountValue": "1000.0",
                        "totalNtlPos": "0",
                        "totalRawUsd": "1000.0",
                        "totalMarginUsed": "0"
                    },
                    "crossMarginSummary": {
                        "accountValue": "1000.0",
                        "totalNtlPos": "0",
                        "totalRawUsd": "1000.0",
                        "totalMarginUsed": "0"
                    },
                    "crossMaintenanceMarginUsed": "0",
                    "withdrawable": "900.0",
                    "assetPositions": [],
                    "time": 1_700_000_000_000_u64
                })
            }
        }
        Some("frontendOpenOrders") => json!(open_orders),
        Some("userFunding") => time_page(body, &state.funding_updates.lock().unwrap()),
        Some("userFillsByTime") => {
            state
                .fills_override
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| {
                    json!([{
                        "coin": "BTC",
                        "px": "100.5",
                        "sz": "0.01",
                        "side": "B",
                        "time": 1_700_000_000_000_u64,
                        "startPosition": "0",
                        "dir": "Open Long",
                        "closedPnl": "0",
                        "hash": "0xabc",
                        "oid": 42,
                        "crossed": true,
                        "fee": "0.001",
                        "tid": 7,
                        "cloid": "0x0123456789abcdef0123456789abcdef",
                        "feeToken": "USDC"
                    }])
                })
        }
        Some("l2Book") => state.l2_book.lock().unwrap().clone(),
        Some("fundingHistory") => state.funding_rates.lock().unwrap().clone(),
        Some("userAbstraction") => state.abstraction.lock().unwrap().clone(),
        Some("webData3") => {
            json!({
                "userState": {},
                "perpDexStates": [
                    {},
                    if hip3_active {
                        json!({ "clearinghouseState": { "marginSummary": {} } })
                    } else {
                        json!({ "totalVaultEquity": "0.0" })
                    }
                ]
            })
        }
        Some("perpDexs") => json!([null, { "name": "unit" }]),
        Some("userRole") => json!({
            "role": "agent",
            "data": { "user": agent_owner.to_string() }
        }),
        Some("spotClearinghouseState") => json!({ "balances": [
            {"coin":"HYPE","token":12,"total":"3","hold":"2","entryNtl":"300"}
        ] }),
        Some("orderStatus") => {
            let matches_id = |order: &&Value| match body.get("oid") {
                Some(id @ Value::String(_)) => order.get("cloid") == Some(id),
                Some(id @ Value::Number(_)) => order.get("oid") == Some(id),
                _ => false,
            };
            let canceled = state.canceled.lock().await;
            let found = open_orders
                .iter()
                .find(matches_id)
                .map(|order| ("open", order))
                .or_else(|| {
                    if state.history_only.load(Ordering::SeqCst) {
                        None
                    } else {
                        canceled
                            .iter()
                            .find(matches_id)
                            .map(|order| ("canceled", order))
                    }
                });
            match found {
                Some((status, order)) => json!({
                    "status": "order",
                    "order": {
                        "status": status,
                        "statusTimestamp": 1_700_000_000_001_u64,
                        "order": order
                    }
                }),
                None => json!({ "status": "unknownOid" }),
            }
        }
        Some("candleSnapshot") => {
            let mut batches = state.snapshot_batches.lock().await;
            if batches.is_empty() {
                json!([])
            } else {
                json!(batches.remove(0))
            }
        }
        Some("historicalOrders") => Value::Array(
            state
                .canceled
                .lock()
                .await
                .iter()
                .map(|order| {
                    json!({
                        "status":"canceled","statusTimestamp":1_700_000_000_001_u64,"order":order
                    })
                })
                .collect(),
        ),
        Some("userFees") => state.fees.lock().unwrap().clone(),
        Some("metaAndAssetCtxs") => json!([
            {"universe":[{"name":"ETH","maxLeverage":25,"szDecimals":4},{"name":"BTC","maxLeverage":50,"szDecimals":5}]},
            state.asset_ctxs.lock().unwrap().clone()
        ]),
        Some("predictedFundings") => state.predicted_fundings.lock().unwrap().clone(),
        Some("userNonFundingLedgerUpdates") => {
            time_page(body, &state.ledger_updates.lock().unwrap())
        }
        Some("spotMeta") => json!({
            "universe": [{"name":"@7","index":7,"tokens":[12,0]}],
            "tokens": [{
                "name":"HYPE","index":12,"szDecimals":2,"weiDecimals":8,
                "tokenId":"0x0000000000000000000000000000000c","evmContract":null
            },{
                "name": "USDC",
                "index": 0,
                "tokenId": "0x6d1e7cde53ba9467b783cb7c530ce054",
                "szDecimals": 8,
                "weiDecimals": 8,
                "evmContract": null
            }]
        }),
        Some("meta") => json!({
            "universe": [
                {
                    "name": "BTC",
                    "maxLeverage": 50,
                    "onlyIsolated": false,
                    "szDecimals": 5,
                    "growthMode": "disabled",
                    "isDelisted": false,
                    "isAlignedQuoteToken": false
                },
                {
                    "name": "ETH",
                    "maxLeverage": 25,
                    "onlyIsolated": false,
                    "szDecimals": 4,
                    "growthMode": "disabled",
                    "isDelisted": false,
                    "isAlignedQuoteToken": false
                }
            ],
            "collateralToken": 0
        }),
        _ => json!({}),
    }
}

/// Like the venue: inclusive time range, at most 500 entries per page.
fn time_page(body: &Value, updates: &Value) -> Value {
    let start = body.get("startTime").and_then(Value::as_u64).unwrap_or(0);
    let end = body
        .get("endTime")
        .and_then(Value::as_u64)
        .unwrap_or(u64::MAX);
    let page: Vec<Value> = updates
        .as_array()
        .into_iter()
        .flatten()
        .filter(|update| {
            update
                .get("time")
                .and_then(Value::as_u64)
                .is_none_or(|time| (start..=end).contains(&time))
        })
        .take(500)
        .cloned()
        .collect();
    json!(page)
}

fn coin_for_asset(asset: u64) -> String {
    match asset {
        0 => "BTC".to_string(),
        1 => "ETH".to_string(),
        other => format!("ASSET{other}"),
    }
}

async fn order_response(state: &MockState, action: &Value) -> Value {
    if let Some(override_statuses) = state.order_status_override.lock().await.clone() {
        return override_statuses;
    }
    let orders = action
        .get("orders")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut statuses = Vec::new();
    let mut open = state.open_orders.lock().await;
    for order in &orders {
        let asset = order.get("a").and_then(Value::as_u64).unwrap_or(0);
        let coin = coin_for_asset(asset);
        let is_buy = order.get("b").and_then(Value::as_bool).unwrap_or(true);
        let size = order.get("s").and_then(Value::as_str).unwrap_or("0");
        let price = order.get("p").and_then(Value::as_str).unwrap_or("0");
        let cloid = order.get("c").cloned().unwrap_or(Value::Null);
        let reduce_only = order.get("r").and_then(Value::as_bool).unwrap_or(false);
        if let Some(trigger_px) = order.pointer("/t/trigger/triggerPx") {
            let oid = state.next_oid.fetch_add(1, Ordering::SeqCst);
            open.push(json!({
                "coin": coin,
                "side": if is_buy { "B" } else { "A" },
                "limitPx": price,
                "sz": size,
                "oid": oid,
                "timestamp": 1_700_000_000_000_u64,
                "triggerCondition": "N/A",
                "isTrigger": true,
                "triggerPx": trigger_px,
                "children": [],
                "isPositionTpsl": false,
                "reduceOnly": reduce_only,
                "orderType": "Stop Market",
                "origSz": size,
                "tif": null,
                "cloid": cloid
            }));
            statuses.push(json!("waitingForTrigger"));
        } else {
            statuses.push(json!({
                "filled": { "totalSz": size, "avgPx": price, "oid": 42 }
            }));
        }
    }
    json!({ "type": "order", "data": { "statuses": statuses } })
}

async fn cancel_response(state: &MockState, action: &Value, by_cloid: bool) -> Value {
    let cancels = action
        .get("cancels")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let fail_oids = state.cancel_fail_oids.lock().await.clone();
    let mut open = state.open_orders.lock().await;
    let mut statuses = Vec::new();
    for cancel in &cancels {
        let target_oid = cancel.get("o").and_then(Value::as_u64).or_else(|| {
            let cloid = cancel.get("cloid").and_then(Value::as_str)?;
            open.iter().find_map(|order| {
                (order.get("cloid").and_then(Value::as_str) == Some(cloid))
                    .then(|| order.get("oid").and_then(Value::as_u64))
                    .flatten()
            })
        });
        if target_oid
            .map(|oid| fail_oids.contains(&oid))
            .unwrap_or(false)
        {
            statuses.push(json!({ "error": "cancel rejected by mock" }));
            continue;
        }
        let target = if by_cloid {
            cancel.get("cloid").map(|id| ("cloid", id))
        } else {
            cancel.get("o").map(|id| ("oid", id))
        };
        if let Some((field, id)) = target {
            if let Some(index) = open.iter().position(|order| order.get(field) == Some(id)) {
                state.canceled.lock().await.push(open.remove(index));
            }
        }
        statuses.push(json!("success"));
    }
    json!({
        "type": "cancel",
        "data": { "statuses": statuses }
    })
}

fn user_fill() -> Value {
    json!({
        "coin": "BTC",
        "px": "100.5",
        "sz": "0.01",
        "side": "B",
        "time": 1_700_000_000_000_u64,
        "startPosition": "0",
        "dir": "Open Long",
        "closedPnl": "0",
        "hash": "0xabc",
        "oid": 42,
        "crossed": true,
        "fee": "0.001",
        "tid": 7,
        "cloid": "0x0123456789abcdef0123456789abcdef",
        "feeToken": "USDC"
    })
}

fn candle_message(index: u64) -> Value {
    // A closed bar: `T` is well in the past.
    let close_time = 1_600_000_000_000_u64 + index * 300_000;
    json!({
        "channel": "candle",
        "data": {
            "t": close_time - 300_000,
            "T": close_time,
            "s": "BTC",
            "i": "5m",
            "o": "100.0",
            "h": "101.0",
            "l": "99.0",
            "c": "100.5",
            "v": "12.0",
            "n": 5
        }
    })
}

async fn handle_http(socket: &mut TcpStream, head: &str, state: &MockState) -> std::io::Result<()> {
    state.http_requests.fetch_add(1, Ordering::SeqCst);
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");
    let content_length = header_value(head, "content-length")
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0_u8; content_length];
    if content_length > 0 {
        socket.read_exact(&mut body).await?;
    }
    let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    if let Some(batch) = state.batch.get() {
        let active = state.active.fetch_add(1, Ordering::SeqCst) + 1;
        state.peak.fetch_max(active, Ordering::SeqCst);
        batch.wait().await;
        state.active.fetch_sub(1, Ordering::SeqCst);
    }
    if path.ends_with("/exchange") {
        let post = json!({ "request": { "type": "action", "payload": request } });
        state.posts.lock().await.push(post);
    }
    let status = state.http_status.load(Ordering::SeqCst);
    if status != 200 {
        let text = json!({ "error": "rate limited" }).to_string();
        let response = format!(
            "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
            text.len()
        );
        socket.write_all(response.as_bytes()).await?;
        return Ok(());
    }
    let payload = if path.ends_with("/info") {
        info_payload(&request, state).await
    } else if path.ends_with("/exchange") {
        json!({ "status": "ok", "response": { "type": "default" } })
    } else {
        json!({ "error": "not found" })
    };
    let text = payload.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
        text.len()
    );
    socket.write_all(response.as_bytes()).await?;
    Ok(())
}

fn header_value(head: &str, name: &str) -> Option<String> {
    head.lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(key, _)| key.trim().eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim().to_string())
}

fn websocket_accept(key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(key.as_bytes());
    hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64::engine::general_purpose::STANDARD.encode(hasher.finalize())
}

async fn read_http_head(socket: &mut TcpStream) -> std::io::Result<String> {
    let mut buffer = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        socket.read_exact(&mut byte).await?;
        buffer.push(byte[0]);
        if buffer.ends_with(b"\r\n\r\n") {
            break;
        }
        if buffer.len() > 16_384 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP head too large",
            ));
        }
    }
    Ok(String::from_utf8_lossy(&buffer).to_string())
}

async fn read_frame(socket: &mut TcpStream) -> std::io::Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0_u8; 2];
    match socket.read_exact(&mut header).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let opcode = header[0] & 0x0f;
    let masked = header[1] & 0x80 != 0;
    let mut length = u64::from(header[1] & 0x7f);
    if length == 126 {
        let mut bytes = [0_u8; 2];
        socket.read_exact(&mut bytes).await?;
        length = u64::from(u16::from_be_bytes(bytes));
    } else if length == 127 {
        let mut bytes = [0_u8; 8];
        socket.read_exact(&mut bytes).await?;
        length = u64::from_be_bytes(bytes);
    }
    if length > 1_048_576 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mask = if masked {
        let mut bytes = [0_u8; 4];
        socket.read_exact(&mut bytes).await?;
        Some(bytes)
    } else {
        None
    };
    let mut payload = vec![0_u8; length as usize];
    socket.read_exact(&mut payload).await?;
    if let Some(mask) = mask {
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[index % 4];
        }
    }
    Ok(Some((opcode, payload)))
}

async fn write_text(socket: &mut TcpStream, text: &str) -> std::io::Result<()> {
    write_frame(socket, 0x1, text.as_bytes()).await
}

async fn write_frame(socket: &mut TcpStream, opcode: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(payload.len() + 10);
    frame.push(0x80 | opcode);
    if payload.len() < 126 {
        frame.push(payload.len() as u8);
    } else if payload.len() <= 65_535 {
        frame.push(126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(payload);
    socket.write_all(&frame).await
}

fn close_frame() -> Vec<u8> {
    vec![0x88, 0x00]
}

fn pong_frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![0x8a, payload.len() as u8];
    frame.extend_from_slice(payload);
    frame
}

#[tokio::test]
async fn posts_info_over_the_websocket_and_reports_health() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());

    assert!(
        connection.wait_connected(Duration::from_secs(5)).await,
        "socket never connected"
    );

    let state = connection
        .clearinghouse_state(TEST_ACCOUNT.parse::<Address>().unwrap())
        .await
        .expect("clearinghouse state over the websocket");
    assert_eq!(state.margin_summary.account_value.to_string(), "1000.0");
    assert_eq!(state.withdrawable.to_string(), "900.0");

    let health = connection.health();
    assert_eq!(health.state, hyperliquid::ConnectionState::Connected);
    assert!(health.requests_sent >= 1);
    assert_eq!(health.http_fallbacks, 0, "reads must default to the socket");

    let posts = server.state.posts.lock().await;
    assert!(
        posts
            .iter()
            .any(|post| post.pointer("/request/type").and_then(Value::as_str) == Some("info")),
        "the info request must travel as a websocket post"
    );
}

#[tokio::test]
async fn subscriptions_survive_reconnects() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);

    let (lease, mut incoming) = connection
        .subscribe(Subscription::Candle {
            coin: "BTC".to_string(),
            interval: "5m".to_string(),
        })
        .expect("subscribe");

    let first = timeout(Duration::from_secs(5), incoming.recv())
        .await
        .expect("first candle timed out")
        .expect("subscription closed");
    assert!(matches!(first, Incoming::Candle(_)));
    drop(lease);

    // Drop the venue connection; the supervisor must reconnect and the
    // subscription must be replayed automatically.
    server.disconnect_all();
    server.wait_connections(2).await;

    let (lease, mut incoming) = connection
        .subscribe(Subscription::Candle {
            coin: "BTC".to_string(),
            interval: "5m".to_string(),
        })
        .expect("re-subscribe");
    let second = timeout(Duration::from_secs(5), incoming.recv())
        .await
        .expect("candle after reconnect timed out")
        .expect("subscription closed after reconnect");
    assert!(matches!(second, Incoming::Candle(_)));
    drop(lease);

    let subscriptions = server.state.subscriptions.lock().await;
    assert!(
        subscriptions.len() >= 2,
        "the candle subscription must be replayed after reconnect: {subscriptions:?}"
    );
    let health = connection.health();
    assert!(health.reconnects >= 1);
    assert_eq!(health.state, hyperliquid::ConnectionState::Connected);
}

#[tokio::test]
async fn forced_reconnect_rebuilds_the_socket() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);
    server.wait_connections(1).await;

    connection.force_reconnect();
    server.wait_connections(2).await;
    assert!(
        connection.wait_connected(Duration::from_secs(5)).await,
        "socket did not come back after a forced reconnect"
    );
    let health = connection.health();
    assert!(health.connects >= 2);
    assert!(health.reconnects >= 1);
}

#[tokio::test]
async fn disconnect_fails_pending_requests_without_waiting_for_the_timeout() {
    let server = MockServer::start(false).await;
    let mut config = test_config();
    config.request_timeout = Duration::from_secs(10);
    config.retry_attempts = 1;
    config.http_fallback = false;
    let connection = connect(&server, config);
    assert!(connection.wait_connected(Duration::from_secs(5)).await);

    let request_connection = connection.clone();
    let request =
        tokio::spawn(async move { request_connection.info(json!({ "type": "hang" })).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    server.disconnect_all();

    let started = std::time::Instant::now();
    let result = timeout(Duration::from_secs(3), request)
        .await
        .expect("the pending request must not hang")
        .expect("request task panicked");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "pending requests must fail on disconnect, not on their timeout"
    );
    let error = result.expect_err("the request must fail on disconnect");
    assert!(
        matches!(
            error,
            TransportError::Disconnected
                | TransportError::Timeout { .. }
                | TransportError::Network { .. }
        ),
        "unexpected error: {error:?}"
    );
    assert!(connection.health().disconnects >= 1);
}

#[tokio::test]
async fn concurrent_fallback_reads_saturate_but_never_exceed_the_limit() {
    let server = MockServer::start(true).await;
    let mut config = test_config();
    let limit = 4;
    config.max_inflight_requests = limit;
    config.connect_wait = Duration::ZERO;
    config.retry_attempts = 1;
    // Hold each batch until the venue sees a full set of overlapping reads.
    server
        .state
        .batch
        .set(tokio::sync::Barrier::new(limit))
        .unwrap();
    let connection = connect(&server, config);
    let mut reads = tokio::task::JoinSet::new();
    for _ in 0..limit * 6 {
        let connection = connection.clone();
        reads.spawn(async move {
            connection
                .clearinghouse_state(TEST_ACCOUNT.parse().unwrap())
                .await
        });
    }
    while let Some(read) = reads.join_next().await {
        read.unwrap().unwrap();
    }
    assert_eq!(server.http_requests(), (limit * 6) as u64);
    assert_eq!(server.state.peak.load(Ordering::SeqCst), limit as u64);
}

#[tokio::test]
async fn reads_fall_back_to_http_when_the_websocket_is_refused() {
    let server = MockServer::start(true).await;
    let mut config = test_config();
    config.connect_wait = Duration::from_millis(200);
    config.retry_attempts = 1;
    let connection = connect(&server, config);

    let state = connection
        .clearinghouse_state(TEST_ACCOUNT.parse::<Address>().unwrap())
        .await
        .expect("HTTP fallback must serve the read");
    assert_eq!(state.margin_summary.account_value.to_string(), "1000.0");
    assert!(!connection.is_connected());
    assert!(connection.health().http_fallbacks >= 1);
}

#[tokio::test]
async fn subscription_errors_do_not_close_unrelated_streams() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);

    let (bad_lease, _bad) = connection
        .subscribe(Subscription::Candle {
            coin: "BAD".to_string(),
            interval: "5m".to_string(),
        })
        .expect("bad subscribe");
    let (good_lease, mut good) = connection
        .subscribe(Subscription::Candle {
            coin: "BTC".to_string(),
            interval: "5m".to_string(),
        })
        .expect("good subscribe");

    // The unrelated BTC consumer keeps receiving data although the BAD
    // subscription was rejected.
    let message = timeout(Duration::from_secs(5), good.recv())
        .await
        .expect("good subscription timed out")
        .expect("good subscription closed");
    assert!(matches!(message, Incoming::Candle(_)));

    // hypersdk 0.4 does not attribute `Error(String)` to a subscription, so
    // the rejection is recorded in health instead of being broadcast.
    let health = connection.health();
    assert!(health
        .last_error
        .as_deref()
        .unwrap_or_default()
        .contains("unknown coin"));

    let public = serde_json::to_value(health.snapshot(42)).unwrap();
    assert_eq!(public["lastError"], "venue");
    assert!(!public.to_string().contains("unknown coin"));
    drop(bad_lease);
    drop(good_lease);
}

#[tokio::test]
#[ignore = "requires testnet credentials: HYPERLIQUID_TESTNET_ACCOUNT / HYPERLIQUID_TESTNET_SECRET or secrets/testnet.key"]
async fn hyperliquid_testnet_roundtrip_places_protects_and_closes() {
    let Some((account, secret)) = live_credentials() else {
        panic!("testnet credentials not found (env vars or secrets/testnet.key)");
    };
    let adapter = HyperliquidAdapter::new(account, SecretString::new(secret), true, "BTC")
        .expect("adapter")
        .with_slippage_bps(50.0)
        .expect("slippage");
    let symbol = Symbol::from("BTC");

    // Cleanup flattens the whole BTC market, so never enter it with existing exposure.
    assert!(
        adapter
            .position_size(&symbol)
            .await
            .expect("testnet position preflight")
            .is_zero()
            && adapter
                .open_orders(&symbol)
                .await
                .expect("testnet orders preflight")
                .is_empty(),
        "testnet BTC already has a position or open orders; aborting before writes"
    );

    let outcome = timeout(Duration::from_secs(120), live_roundtrip(&adapter, &symbol))
        .await
        .unwrap_or_else(|_| Err("testnet roundtrip timed out".to_string()));

    // Always leave the testnet account flat, whatever happened above.
    let mut cleanup_errors = Vec::new();
    if let Err(error) = adapter.cancel_all_orders(Some(&symbol)).await {
        cleanup_errors.push(format!("cancel all: {error}"));
    }
    match adapter.position_size(&symbol).await {
        Ok(remaining) if remaining != Decimal::ZERO => match adapter.top_of_book(500.0).await {
            Ok(quote) => {
                let direction = if remaining > Decimal::ZERO {
                    Direction::Short
                } else {
                    Direction::Long
                };
                let cleanup_id = ClientOrderId::new(hyperliquid::client_order_id(&format!(
                    "testnet-cleanup:{}",
                    now_ms()
                )));
                if let Err(error) = adapter
                    .execute_ioc(
                        &symbol,
                        direction,
                        &quote,
                        remaining.abs(),
                        true,
                        cleanup_id,
                    )
                    .await
                {
                    cleanup_errors.push(format!("cleanup close: {error}"));
                }
            }
            Err(error) => cleanup_errors.push(format!("cleanup quote: {error}")),
        },
        Ok(_) => {}
        Err(error) => cleanup_errors.push(format!("position: {error}")),
    }
    match (
        adapter.position_size(&symbol).await,
        adapter.open_orders(&symbol).await,
    ) {
        (Ok(remaining), Ok(open)) => {
            if remaining != Decimal::ZERO || !open.is_empty() {
                cleanup_errors.push(format!(
                    "residual position={remaining} open_orders={}",
                    open.len()
                ));
            }
        }
        (Err(error), _) => cleanup_errors.push(format!("final position: {error}")),
        (_, Err(error)) => cleanup_errors.push(format!("final orders: {error}")),
    }

    match (outcome, cleanup_errors.is_empty()) {
        (Ok(()), true) => {}
        (Err(error), true) => panic!("testnet roundtrip failed: {error}"),
        (Ok(()), false) => panic!("testnet cleanup failed: {cleanup_errors:?}"),
        (Err(error), false) => {
            panic!("testnet roundtrip failed: {error}; cleanup failed: {cleanup_errors:?}")
        }
    }
}

async fn live_roundtrip(adapter: &HyperliquidAdapter, symbol: &Symbol) -> Result<(), String> {
    let available = adapter
        .available_usd()
        .await
        .map_err(|error| error.to_string())?;
    ensure(available > Decimal::ZERO, "testnet account has no balance")?;

    let info = adapter
        .get_instrument_info(symbol)
        .await
        .map_err(|error| error.to_string())?;
    ensure(info.step_size > Decimal::ZERO, "invalid step size")?;
    let size_decimals = adapter
        .prepare_market(symbol, Decimal::ONE)
        .await
        .map_err(|error| error.to_string())?;

    let quote = adapter
        .top_of_book(50.0)
        .await
        .map_err(|error| error.to_string())?;
    ensure(
        quote.bid > Decimal::ZERO && quote.ask > Decimal::ZERO,
        "empty book",
    )?;

    // At least 12 USD of notional, rounded up to the venue step so the order
    // clears the venue's 10 USD minimum.
    let quantity = ceil_to_step(Decimal::from(12) / quote.ask, info.step_size);
    let trade_id = format!("it:{}", now_ms());
    let entry_id = ClientOrderId::new(hyperliquid::client_order_id(&format!("{trade_id}:entry")));

    let entry = adapter
        .execute_ioc(
            symbol,
            Direction::Long,
            &quote,
            quantity,
            false,
            entry_id.clone(),
        )
        .await
        .map_err(|error| format!("entry IOC: {error}"))?;
    ensure(entry.order_id > 0, "entry returned no order id")?;
    ensure(entry.quantity > Decimal::ZERO, "entry did not fill")?;

    // The venue indexes fills asynchronously; retry briefly.
    let start = domain::model::Timestamp(now_ms().saturating_sub(120_000));
    let mut resolved = None;
    for _ in 0..15 {
        match adapter.find_order_fills(entry_id.clone(), start).await {
            Ok(Some(fill)) => {
                resolved = Some(fill);
                break;
            }
            Ok(None) => {}
            Err(error) if error.is_retryable() => {}
            Err(error) => return Err(format!("entry fill reconciliation: {error}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let resolved = resolved.ok_or_else(|| "entry fills were not indexed".to_string())?;
    ensure(
        resolved.client_order_id == entry_id,
        "fill does not echo the client order id",
    )?;
    ensure(
        resolved.order_ids.contains(&entry.order_id),
        "fill does not reference the venue order id",
    )?;
    ensure(
        (resolved.quantity - entry.quantity).abs() <= info.step_size,
        "fill quantity differs from the submission",
    )?;

    let positions = adapter
        .get_positions()
        .await
        .map_err(|error| error.to_string())?;
    ensure(
        positions.iter().any(|position| {
            position.symbol.market == "BTC" && position.direction == Direction::Long
        }),
        "position is not visible after the entry",
    )?;
    ensure(
        adapter
            .position_size(symbol)
            .await
            .map_err(|error| error.to_string())?
            > Decimal::ZERO,
        "position size is zero after the entry",
    )?;

    // Unified accounts keep the collateral on spot: equity must include it,
    // not collapse to the perp margin currently allocated.
    let account_state = adapter
        .get_account_state()
        .await
        .map_err(|error| error.to_string())?;
    ensure(
        account_state.equity > available - Decimal::from(5),
        format!(
            "unified equity {} must include the spot collateral {}",
            account_state.equity, available
        ),
    )?;
    ensure(
        account_state.used_margin > Decimal::ZERO,
        "used margin must be positive with an open position",
    )?;
    ensure(
        account_state.available_margin > Decimal::ZERO,
        "available margin must be positive with an open position",
    )?;
    ensure(
        account_state
            .open_positions
            .iter()
            .any(|position| position.symbol.market == "BTC"),
        "account state does not list the open position",
    )?;
    let snapshot = adapter
        .account_snapshot()
        .await
        .map_err(|error| error.to_string())?;
    ensure(
        (snapshot.account_value - account_state.equity).abs() <= Decimal::ONE,
        "account snapshot and account state disagree on equity",
    )?;
    ensure(
        (snapshot.margin_used - account_state.used_margin).abs() <= Decimal::new(1, 2),
        "account snapshot and account state disagree on used margin",
    )?;
    ensure(
        snapshot.notional > Decimal::ZERO,
        "account snapshot reports zero notional with an open position",
    )?;

    let stop = entry.price * Decimal::new(98, 2);
    let target = entry.price * Decimal::new(102, 2);
    let protection = adapter
        .place_protection(
            symbol,
            Direction::Long,
            entry.quantity,
            stop,
            target,
            size_decimals,
            &trade_id,
            None,
        )
        .await
        .map_err(|error| format!("protection: {error}"))?;

    // The venue indexes resting orders asynchronously.
    let mut visible = None;
    for _ in 0..25 {
        let open = adapter
            .open_orders(symbol)
            .await
            .map_err(|error| error.to_string())?;
        let matching: Vec<_> = open
            .iter()
            .filter(|order| protection.client_order_ids.contains(&order.client_order_id))
            .collect();
        if matching.len() == protection.client_order_ids.len() {
            visible = Some(open);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let open = visible.ok_or_else(|| "protection orders never became visible".to_string())?;
    for id in &protection.client_order_ids {
        let order = open
            .iter()
            .find(|order| order.client_order_id == *id)
            .ok_or_else(|| format!("protection order {id} missing"))?;
        ensure(order.is_trigger, format!("{id} is not a trigger order"))?;
        ensure(order.reduce_only, format!("{id} is not reduce-only"))?;
        // Hyperliquid testnet reports `isPositionTpsl: false` for API-created
        // position TP/SL orders, so the venue flag is carried through but not
        // asserted here.
    }

    adapter
        .cancel_by_client_order_ids(symbol, &protection.client_order_ids)
        .await
        .map_err(|error| format!("cancel protection: {error}"))?;

    let exit_quote = adapter
        .top_of_book(50.0)
        .await
        .map_err(|error| error.to_string())?;
    let remaining = adapter
        .position_size(symbol)
        .await
        .map_err(|error| error.to_string())?;
    ensure(remaining > Decimal::ZERO, "no position left to close")?;
    let exit_id = ClientOrderId::new(hyperliquid::client_order_id(&format!("{trade_id}:exit")));
    let exit = adapter
        .execute_ioc(
            symbol,
            Direction::Short,
            &exit_quote,
            remaining,
            true,
            exit_id,
        )
        .await
        .map_err(|error| format!("exit IOC: {error}"))?;
    ensure(exit.quantity > Decimal::ZERO, "exit did not fill")?;

    let mut flat = false;
    for _ in 0..25 {
        if adapter
            .position_size(symbol)
            .await
            .map_err(|error| error.to_string())?
            == Decimal::ZERO
        {
            flat = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    ensure(flat, "account is not flat after the reduce-only close")?;

    let snapshot = adapter
        .account_snapshot()
        .await
        .map_err(|error| error.to_string())?;
    ensure(snapshot.as_of.0 > 0, "account snapshot has no timestamp")?;
    adapter
        .funding_charges(
            symbol,
            domain::model::Timestamp(now_ms().saturating_sub(3_600_000)),
            domain::model::Timestamp(now_ms()),
        )
        .await
        .map_err(|error| format!("funding: {error}"))?;
    Ok(())
}

fn ensure(condition: bool, message: impl Into<String>) -> Result<(), String> {
    if condition {
        Ok(())
    } else {
        Err(message.into())
    }
}

fn ceil_to_step(value: Decimal, step: Decimal) -> Decimal {
    (value / step).ceil() * step
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn live_credentials() -> Option<(String, String)> {
    if let (Ok(account), Ok(secret)) = (
        std::env::var("HYPERLIQUID_TESTNET_ACCOUNT"),
        std::env::var("HYPERLIQUID_TESTNET_SECRET"),
    ) {
        return Some((account, secret));
    }
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../secrets/testnet.key");
    let text = std::fs::read_to_string(path).ok()?;
    let mut account = None;
    let mut secret = None;
    for line in text.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            continue;
        };
        match key.trim() {
            "TESTNET_ACCOUNT_ADDRESS" => account = Some(value.trim().to_string()),
            "TESTNET_SECRET" => secret = Some(value.trim().to_string()),
            _ => {}
        }
    }
    account.zip(secret)
}

#[tokio::test]
async fn adapter_places_a_protected_ioc_over_the_websocket() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");

    let quote = MarketQuote {
        bid: Decimal::new(1000, 1),
        ask: Decimal::new(1005, 1),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    };
    let client_order_id = ClientOrderId::new("0x0123456789abcdef0123456789abcdef");

    let fill = adapter
        .execute_ioc(
            &Symbol::from("BTC"),
            Direction::Long,
            &quote,
            Decimal::new(1, 2),
            false,
            client_order_id.clone(),
        )
        .await
        .expect("IOC fill");

    assert_eq!(fill.order_id, 42);
    assert_eq!(fill.quantity, Decimal::new(1, 2));
    assert_eq!(fill.price, Decimal::new(1005, 1));
    assert_eq!(fill.client_order_id, Some(client_order_id));

    let posts = server.state.posts.lock().await;
    let order = posts
        .iter()
        .find(|post| {
            post.pointer("/request/payload/action/type")
                .and_then(Value::as_str)
                == Some("order")
        })
        .expect("order action posted over the socket");
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/a"),
        Some(&json!(0))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/b"),
        Some(&json!(true))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/p"),
        Some(&json!("100.5"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/s"),
        Some(&json!("0.01"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/t/limit/tif"),
        Some(&json!("Ioc"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/c"),
        Some(&json!("0x0123456789abcdef0123456789abcdef"))
    );
    assert_eq!(adapter.connection().health().http_fallbacks, 0);
}

#[tokio::test]
async fn adapter_serves_balances_and_streams_closed_candles() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");

    let available = adapter.available_usd().await.expect("available usd");
    assert_eq!(available, Decimal::from(900));

    let mut candles = adapter
        .subscribe_candles(
            &Symbol::new("BTC-PERP", "testnet", "perp"),
            domain::trace::Timeframe("5m".to_string()),
        )
        .await
        .expect("candle subscription");
    let candle = timeout(Duration::from_secs(5), candles.recv())
        .await
        .expect("candle timed out")
        .expect("candle stream closed");

    assert_eq!(candle.symbol.market, "BTC-PERP");
    assert_eq!(candle.symbol.network, "testnet");
    assert_eq!(candle.timeframe.0, "5m");
    assert_eq!(candle.close, Decimal::new(1005, 1));
    assert_eq!(candle.volume, Decimal::from(12));
    assert_eq!(candle.source.0, "hyperliquid");
    assert!(candle.close_time.0 <= 1_700_000_000_000);
    assert!(candle.observed_at.0 > 0);
}

#[tokio::test]
async fn adapter_places_position_tpsl_protection_over_the_websocket() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");

    let ids = [
        ClientOrderId::new(hyperliquid::client_order_id("trade-1:stop")),
        ClientOrderId::new(hyperliquid::client_order_id("trade-1:target")),
    ];
    let protection = adapter
        .place_protection(
            &Symbol::from("BTC"),
            Direction::Long,
            Decimal::new(1, 2),
            Decimal::from(95),
            Decimal::from(105),
            5,
            "trade-1",
            Some(ids.clone()),
        )
        .await
        .expect("protection");
    assert_eq!(protection.client_order_ids, ids);
    let position = exchange_port::PositionProtection {
        direction: Direction::Long,
        quantity: Decimal::new(1, 2),
        stop_trigger: Decimal::from(95),
        target_trigger: Some(Decimal::from(105)),
    };
    let [stop, target] = adapter.protections(&position, &protection).await.unwrap();
    assert_eq!(stop.unwrap().trigger_price, Some(Decimal::from(95)));
    assert_eq!(target.unwrap().trigger_price, Some(Decimal::from(105)));
    let oversized = exchange_port::PositionProtection {
        quantity: Decimal::new(2, 2),
        ..position
    };
    let [stop, target] = adapter.protections(&oversized, &protection).await.unwrap();
    assert!(stop.is_none() && target.is_none());

    let posts = server.state.posts.lock().await;
    let order = posts
        .iter()
        .find(|post| {
            post.pointer("/request/payload/action/type")
                .and_then(Value::as_str)
                == Some("order")
        })
        .expect("protection action posted over the socket");
    assert_eq!(
        order.pointer("/request/payload/action/grouping"),
        Some(&json!("positionTpsl"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/t/trigger/tpsl"),
        Some(&json!("sl"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/1/t/trigger/tpsl"),
        Some(&json!("tp"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/t/trigger/triggerPx"),
        Some(&json!("95"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/1/t/trigger/triggerPx"),
        Some(&json!("105"))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/t/trigger/isMarket"),
        Some(&json!(true))
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/b"),
        Some(&json!(false)),
        "a long closes with a sell"
    );
    assert_eq!(
        order.pointer("/request/payload/action/orders/0/r"),
        Some(&json!(true)),
        "protective orders are reduce-only"
    );
}

#[tokio::test]
async fn adapter_resolves_fills_by_order_id_and_client_order_id() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let client_order_id = ClientOrderId::new("0x0123456789abcdef0123456789abcdef");
    let start = domain::model::Timestamp(0);

    let totals = adapter
        .order_fills(42, client_order_id.clone(), start)
        .await
        .expect("fills by order id");
    assert_eq!(totals.order_id, 42);
    assert_eq!(totals.quantity, Decimal::new(1, 2));
    assert_eq!(totals.price, Decimal::new(1005, 1));
    assert_eq!(totals.fee, Decimal::new(1, 3));

    let resolved = adapter
        .find_order_fills(client_order_id.clone(), start)
        .await
        .expect("fills by client order id")
        .expect("known fill");
    assert_eq!(resolved.client_order_id, client_order_id);
    assert_eq!(resolved.order_ids, vec![42]);
    assert_eq!(resolved.quantity, Decimal::new(1, 2));
    assert_eq!(resolved.price, Decimal::new(1005, 1));
    assert_eq!(resolved.realized_pnl, Some(Decimal::ZERO));

    // An unknown client order id resolves to `None` only when the lookup is
    // inside the retained history window; otherwise evidence is unavailable.
    let recent = domain::model::Timestamp(now_ms().saturating_sub(60_000));
    let unknown = adapter
        .find_order_fills(
            ClientOrderId::new("0xffffffffffffffffffffffffffffffff"),
            recent,
        )
        .await
        .expect("unknown client order id");
    assert!(unknown.is_none());

    let unavailable = adapter
        .find_order_fills(
            ClientOrderId::new("0xffffffffffffffffffffffffffffffff"),
            domain::model::Timestamp(0),
        )
        .await
        .expect_err("old windows without evidence must not conclude no-fill");
    assert!(unavailable.to_string().contains("history"));
}

#[tokio::test]
async fn adapter_places_only_the_requested_protective_stop() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let stop = ClientOrderId::new(hyperliquid::client_order_id("crossover:stop"));
    let symbol = Symbol::from("BTC");
    let protection = adapter
        .place_protection_orders(
            &symbol,
            Direction::Long,
            Decimal::new(1, 2),
            domain::model::ProtectionRequest {
                stop: domain::model::ProtectionLeg {
                    price: Decimal::from(95),
                    client_order_id: Some(stop.clone()),
                },
                target: None,
            },
            5,
            "crossover",
        )
        .await
        .expect("protective stop");
    assert_eq!(protection.stop, stop);
    assert!(protection.target.is_none());
    let orders = adapter.open_orders(&symbol).await.unwrap();
    assert_eq!(orders.len(), 1);
    let order = orders.first().unwrap();
    assert_eq!(order.client_order_id, stop);
    assert!(order.reduce_only && order.is_trigger);
    assert_eq!(order.trigger_price, Some(Decimal::from(95)));

    let posts = server.state.posts.lock().await;
    let action = posts
        .iter()
        .filter_map(|post| post.pointer("/request/payload/action"))
        .find(|action| action.get("type") == Some(&json!("order")))
        .expect("stop order action");
    let legs = action.get("orders").and_then(Value::as_array).unwrap();
    assert_eq!(legs.len(), 1);
    assert_eq!(
        legs.first().unwrap().pointer("/t/trigger/tpsl"),
        Some(&json!("sl"))
    );
}

#[tokio::test]
async fn actions_are_signed_and_posted_over_the_websocket() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);

    let signed = connection.sign(Action::Noop).expect("sign noop");
    assert!(signed.nonce > 0);
    let response = connection
        .send_action(signed)
        .await
        .expect("action over the websocket");
    assert!(matches!(
        response,
        hypersdk::hypercore::types::Response::Ok(_)
    ));

    let posts = server.state.posts.lock().await;
    let action = posts
        .iter()
        .find(|post| post.pointer("/request/type").and_then(Value::as_str) == Some("action"))
        .expect("action post recorded");
    assert_eq!(
        action.pointer("/request/payload/action/type"),
        Some(&json!("noop"))
    );
    assert!(action
        .pointer("/request/payload/signature/r")
        .and_then(Value::as_str)
        .is_some());
    // The signed body must never leak the private key.
    assert!(!action.to_string().contains(TEST_KEY));
}

#[tokio::test]
async fn agent_for_another_account_is_rejected_before_writing() {
    let server = MockServer::start(false).await;
    server.set_agent_owner(Address::repeat_byte(7));
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let quote = MarketQuote {
        bid: Decimal::new(1000, 1),
        ask: Decimal::new(1005, 1),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    };
    let error = adapter
        .execute_ioc(
            &Symbol::from("BTC"),
            Direction::Long,
            &quote,
            Decimal::new(1, 2),
            false,
            ClientOrderId::new("0x0123456789abcdef0123456789abcdef"),
        )
        .await
        .expect_err("an agent for another account must not trade");
    assert!(matches!(
        error,
        WriteError::Refused(ExchangeError::MalformedInput { .. })
    ));
    let posts = server.state.posts.lock().await;
    assert!(
        !posts
            .iter()
            .any(|post| post.pointer("/request/type").and_then(Value::as_str) == Some("action")),
        "no action may be submitted for an unverified signer"
    );
}

#[tokio::test]
async fn requests_for_another_market_are_rejected_before_io() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let eth = Symbol::from("ETH");
    let quote = MarketQuote {
        bid: Decimal::new(1000, 1),
        ask: Decimal::new(1005, 1),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    };

    assert!(adapter.prepare_market(&eth, Decimal::ONE).await.is_err());
    assert!(adapter
        .execute_ioc(
            &eth,
            Direction::Long,
            &quote,
            Decimal::new(1, 2),
            false,
            ClientOrderId::new("0x0123456789abcdef0123456789abcdef"),
        )
        .await
        .is_err());
    assert!(adapter.cancel_all_orders(Some(&eth)).await.is_err());
    assert!(adapter
        .subscribe_candles(&eth, domain::trace::Timeframe("5m".to_string()))
        .await
        .is_err());

    let posts = server.state.posts.lock().await;
    assert!(
        !posts
            .iter()
            .any(|post| post.pointer("/request/type").and_then(Value::as_str) == Some("action")),
        "a mismatched symbol must not submit anything"
    );
}

fn resting_order(oid: u64, coin: &str, cloid: Option<&str>) -> Value {
    json!({
        "coin": coin,
        "side": "A",
        "limitPx": "95.0",
        "sz": "0.01",
        "oid": oid,
        "timestamp": 1_700_000_000_000_u64,
        "triggerCondition": "Price below 95",
        "isTrigger": true,
        "triggerPx": "95.0",
        "children": [],
        "isPositionTpsl": false,
        "reduceOnly": true,
        "orderType": "Stop Market",
        "origSz": "0.01",
        "tif": null,
        "cloid": cloid
    })
}

#[tokio::test]
async fn cancellations_cover_orders_without_cloids_and_verify_residuals() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let symbol = Symbol::from("BTC");

    server.state.open_orders.lock().await.extend([
        resting_order(9001, "BTC", None),
        resting_order(9002, "BTC", Some("0x0123456789abcdef0123456789abcdef")),
    ]);

    let open = adapter.open_orders(&symbol).await.expect("open orders");
    assert_eq!(open.len(), 2, "orders without cloid must stay visible");
    assert!(open.iter().any(|order| order.client_order_id.0.is_empty()));

    // One leg rejects: the batch must not report success while an order is live.
    server.state.cancel_fail_oids.lock().await.push(9002);
    let error = adapter
        .cancel_all_orders(Some(&symbol))
        .await
        .expect_err("a partially rejected cancel must fail");
    assert!(error.to_string().contains("still open"), "{error}");
    assert!(adapter
        .open_orders(&symbol)
        .await
        .expect("open orders")
        .iter()
        .any(|order| order.order_id == 9002));

    // Clearing the injected failure makes the retry successful.
    server.state.cancel_fail_oids.lock().await.clear();
    adapter
        .cancel_all_orders(Some(&symbol))
        .await
        .expect("cancel all");
    assert!(adapter
        .open_orders(&symbol)
        .await
        .expect("open orders")
        .is_empty());
}

#[tokio::test]
async fn cancel_all_without_symbol_covers_every_market() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    server.state.open_orders.lock().await.extend([
        resting_order(9101, "BTC", None),
        resting_order(9102, "ETH", None),
    ]);

    adapter
        .cancel_all_orders(None)
        .await
        .expect("account-wide cancel");
    assert!(server.state.open_orders.lock().await.is_empty());
}

#[tokio::test]
async fn partial_fill_then_cancel_preserves_execution_despite_indexing_delay() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .unwrap();
    let symbol = Symbol::from("BTC");
    let fill = user_fill();
    let id = ClientOrderId::new(fill["cloid"].as_str().unwrap());
    let oid = domain::model::OrderId(fill["oid"].as_u64().unwrap());
    let start = Timestamp(fill["time"].as_u64().unwrap() - 1);
    let initial = Decimal::new(3, 2);
    let executed = fill["sz"].as_str().unwrap().parse::<Decimal>().unwrap();
    let remaining = initial - executed;
    let mut first = fill.clone();
    first["sz"] = json!("0.005");
    first["fee"] = json!("0.0005");
    let mut second = first.clone();
    second["tid"] = json!(first["tid"].as_u64().unwrap() + 1);
    second["startPosition"] = first["sz"].clone();
    let order = json!({
        "coin":"BTC","side":"B","limitPx":fill["px"],"orderType":"Limit",
        "reduceOnly":false,"isTrigger":false,"timestamp":start.0,"tif":"Gtc",
        "cloid":id.0,"oid":oid.0,"origSz":initial.to_string(),"sz":remaining.to_string()
    });
    server.state.open_orders.lock().await.push(order);
    server.set_fills(json!([first, second]));
    let open = adapter.open_orders(&symbol).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].size, remaining);
    // A partial execution is not final while its residual can still trade.
    assert!(matches!(
        adapter.find_order_fills(id.clone(), start).await,
        Err(exchange_port::ExchangeError::Transport { .. })
    ));
    adapter.cancel_order(&symbol, &oid).await.unwrap();
    assert!(adapter.open_orders(&symbol).await.unwrap().is_empty());
    assert!(!adapter
        .order_definitively_unfilled(&symbol, &id)
        .await
        .unwrap());

    // A fresh lookup can see the cancellation before the fill index catches up.
    for indexed in [json!([]), json!([first])] {
        server.set_fills(indexed);
        for history_only in [false, true] {
            server
                .state
                .history_only
                .store(history_only, Ordering::SeqCst);
            assert!(matches!(
                adapter.order_fills(oid.0, id.clone(), start).await,
                Err(exchange_port::ExchangeError::Transport { .. })
            ));
            let result = adapter.find_order_fills(id.clone(), start).await;
            assert!(
                matches!(result, Err(exchange_port::ExchangeError::Transport { .. })),
                "history_only={history_only}: {result:?}"
            );
        }
    }
    server.state.history_only.store(false, Ordering::SeqCst);
    server.set_fills(json!([first, second]));
    adapter.cancel_order(&symbol, &oid).await.unwrap();
    let totals = adapter.order_fills(oid.0, id.clone(), start).await.unwrap();
    assert_eq!(totals.quantity, executed);
    let resolved = adapter.find_order_fills(id, start).await.unwrap().unwrap();
    assert_eq!(resolved.order_ids, vec![oid.0]);
    assert_eq!(
        resolved.fill_ids,
        vec![
            first["tid"].as_u64().unwrap(),
            second["tid"].as_u64().unwrap()
        ]
    );
    assert_eq!(resolved.quantity + open[0].size, initial);
    assert_eq!(resolved.fee, totals.fee);
    assert_eq!(
        resolved.fee,
        fill["fee"].as_str().unwrap().parse::<Decimal>().unwrap()
    );
}

#[tokio::test]
async fn cancel_order_is_idempotent_and_verifies_the_venue() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let symbol = Symbol::from("BTC");

    // Unknown order: the venue says unknown, so this is idempotent success.
    adapter
        .cancel_order(&symbol, &domain::model::OrderId(9999))
        .await
        .expect("unknown order is idempotent");

    let id = ClientOrderId::new("0x11111111111111111111111111111111");
    server
        .state
        .open_orders
        .lock()
        .await
        .push(resting_order(9201, "BTC", Some(&id.0)));
    adapter
        .cancel_order(&symbol, &domain::model::OrderId(9201))
        .await
        .expect("cancel open order");
    assert!(server.state.open_orders.lock().await.is_empty());
    for symbol in [&symbol, &Symbol::new("BTC-PERP", "testnet", "perp")] {
        assert!(adapter
            .order_definitively_unfilled(symbol, &id)
            .await
            .unwrap());
    }
    assert!(adapter
        .find_order_fills(id, Timestamp(0))
        .await
        .unwrap()
        .is_none());
    // A second cancel of the now-absent order is also a success.
    adapter
        .cancel_order(&symbol, &domain::model::OrderId(9201))
        .await
        .expect("idempotent second cancel");
}

#[tokio::test]
async fn hip3_exposure_is_reported_instead_of_a_partial_snapshot() {
    let server = MockServer::start(false).await;
    server.set_hip3_active(true);
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");

    let error = adapter
        .get_account_state()
        .await
        .expect_err("HIP-3 exposure must not be silently omitted");
    assert!(error.to_string().contains("HIP-3"), "{error}");
    let error = adapter
        .account_snapshot()
        .await
        .expect_err("HIP-3 exposure must not be silently omitted");
    assert!(error.to_string().contains("HIP-3"), "{error}");
}

fn candle_bar(open_time: u64) -> Value {
    json!({
        "t": open_time,
        "T": open_time + 299_999,
        "s": "BTC",
        "i": "5m",
        "o": "100.0",
        "h": "101.0",
        "l": "99.0",
        "c": "100.5",
        "v": "1.0",
        "n": 1
    })
}

fn live_candle(open_time: u64) -> Value {
    json!({ "channel": "candle", "data": candle_bar(open_time) })
}

#[tokio::test]
async fn candle_stream_fills_gaps_and_exposes_readiness() {
    let server = MockServer::start(false).await;
    let interval_ms = 300_000_u64;
    let now = now_ms();
    let base = (now / interval_ms) * interval_ms - 4 * interval_ms;
    server
        .set_snapshot_batches(vec![
            vec![candle_bar(base), candle_bar(base + interval_ms)],
            vec![candle_bar(base + 2 * interval_ms)],
        ])
        .await;
    server
        .push_live_candle(live_candle(base + 3 * interval_ms))
        .await;

    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let (mut candles, mut state) = adapter
        .subscribe_candles_with_state(
            &Symbol::new("BTC-PERP", "testnet", "perp"),
            domain::trace::Timeframe("5m".to_string()),
        )
        .await
        .expect("candle stream");

    let mut opens = Vec::new();
    for _ in 0..4 {
        let candle = timeout(Duration::from_secs(5), candles.recv())
            .await
            .expect("candle timed out")
            .expect("candle stream closed");
        opens.push(candle.open_time.0);
    }
    assert_eq!(
        opens,
        vec![
            base,
            base + interval_ms,
            base + 2 * interval_ms,
            base + 3 * interval_ms
        ],
        "snapshot and live bars must be contiguous and duplicate-free"
    );
    assert!(matches!(
        *state.borrow_and_update(),
        MarketDataState::Live | MarketDataState::GapFilling
    ));
}

fn test_quote() -> MarketQuote {
    MarketQuote {
        bid: Decimal::new(1000, 1),
        ask: Decimal::new(1005, 1),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    }
}

#[tokio::test]
async fn partial_protection_responses_are_not_reported_as_success() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let symbol = Symbol::from("BTC");
    let stop = Decimal::from(95);
    let target = Decimal::from(105);

    async fn run(
        adapter: &HyperliquidAdapter,
        symbol: &Symbol,
        stop: Decimal,
        target: Decimal,
    ) -> Result<(), WriteError> {
        adapter
            .place_protection(
                symbol,
                Direction::Long,
                Decimal::new(1, 2),
                stop,
                target,
                5,
                "partial",
                None,
            )
            .await
            .map(|_| ())
    }

    for statuses in [
        json!([]),
        json!([{ "resting": { "oid": 1 } }]),
        json!([{ "error": "bad stop" }, "waitingForTrigger"]),
    ] {
        server
            .set_order_status_override(Some(json!({
                "type": "order",
                "data": { "statuses": statuses }
            })))
            .await;
        let error = run(&adapter, &symbol, stop, target)
            .await
            .expect_err("partial protection must fail");
        assert!(
            error.to_string().contains("protection")
                || error.to_string().contains("statuses")
                || error.to_string().contains("stop"),
            "{error}"
        );
        assert!(
            matches!(error, WriteError::Unknown(_)),
            "a leg may be live: {error:?}"
        );
    }

    // The venue refused the whole batch: nothing can be resting.
    server
        .set_order_status_override(Some(json!({
            "type": "order",
            "data": { "statuses": [{ "error": "invalid stop" }, { "error": "invalid target" }] }
        })))
        .await;
    assert!(matches!(
        run(&adapter, &symbol, stop, target).await,
        Err(WriteError::Refused(ExchangeError::InvalidOrder { .. }))
    ));

    server
        .set_order_status_override(Some(json!({
            "type": "order",
            "data": {
                "statuses": [
                    { "filled": { "totalSz": "0.01", "avgPx": "100", "oid": 1 } },
                    "waitingForTrigger"
                ]
            }
        })))
        .await;
    let error = run(&adapter, &symbol, stop, target)
        .await
        .expect_err("an executed leg is ambiguous");
    assert!(
        error.to_string().contains("executed immediately"),
        "{error}"
    );

    server.set_order_status_override(None).await;
}

#[tokio::test]
async fn ambiguous_action_timeout_is_not_retried_over_http() {
    let server = MockServer::start(false).await;
    server.set_hang_action(true);
    let mut config = test_config();
    config.request_timeout = Duration::from_millis(300);
    config.operation_timeout = Duration::from_secs(3);
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        config,
    )
    .expect("adapter");

    let error = adapter
        .execute_ioc(
            &Symbol::from("BTC"),
            Direction::Long,
            &test_quote(),
            Decimal::new(1, 2),
            false,
            ClientOrderId::new("0x0123456789abcdef0123456789abcdef"),
        )
        .await
        .expect_err("a lost action reply is ambiguous");
    assert!(matches!(error, WriteError::Unknown(_)), "{error}");

    let action_posts = server
        .state
        .posts
        .lock()
        .await
        .iter()
        .filter(|post| {
            post.pointer("/request/type").and_then(Value::as_str) == Some("action")
                && post
                    .pointer("/request/payload/action/type")
                    .and_then(Value::as_str)
                    == Some("order")
        })
        .count();
    assert_eq!(action_posts, 1, "an ambiguous action must not be resent");
}

#[tokio::test]
async fn zero_funding_uses_the_venue_timestamp_within_the_settlement_window() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let symbol = Symbol::from("BTC");
    let at = Timestamp(1_800_000_000_000);
    let shifted = json!({"coin":"BTC", "time":at.0 + 26, "fundingRate":"0", "premium":"0"});
    let other_hour =
        json!({"coin":"BTC", "time":at.0 + 3_600_000, "fundingRate":"0", "premium":"0"});
    *server.state.funding_rates.lock().unwrap() = json!([shifted, other_hour]);
    assert!(adapter.zero_funding_at(&symbol, at).await.unwrap());
    *server.state.funding_rates.lock().unwrap() = json!([other_hour]);
    assert!(!adapter.zero_funding_at(&symbol, at).await.unwrap());
}

#[tokio::test]
async fn quote_validation_rejects_stale_unordered_and_crossed_books() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter")
    .with_quote_max_age(Duration::from_secs(5))
    .expect("quote max age");
    let now = now_ms();

    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }, { "px": "99.5", "sz": "2.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }, { "px": "101.0", "sz": "2.0", "n": 1 }]
        ]
    }));
    let (quote, observed) = adapter.top_of_book_quote(2.0).await.expect("valid book");
    assert_eq!(quote.bid, Decimal::new(1000, 1));
    assert_eq!(observed.0, now);
    let (risk_quote, observed) = adapter.risk_book_quote().await.expect("full closing depth");
    assert_eq!(risk_quote.bid, quote.bid);
    assert_eq!(risk_quote.ask, quote.ask);
    assert_eq!(observed.0, now);
    assert_eq!(quote.bid_size, Decimal::ONE);
    assert_eq!(quote.ask_size, Decimal::ONE);
    assert_eq!(quote.bid_levels.as_ref().map(Vec::len), Some(2));
    assert_eq!(quote.ask_levels.as_ref().map(Vec::len), Some(2));
    assert_eq!(risk_quote.bid_size, Decimal::from(3));
    assert_eq!(risk_quote.ask_size, Decimal::from(3));
    assert_eq!(risk_quote.bid_levels, quote.bid_levels);
    assert_eq!(risk_quote.ask_levels, quote.ask_levels);

    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now.saturating_sub(60_000),
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    let error = adapter
        .top_of_book(2.0)
        .await
        .expect_err("stale book must fail");
    assert!(error.to_string().contains("stale"), "{error}");

    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now,
        "levels": [
            [{ "px": "101.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    let error = adapter
        .top_of_book(2.0)
        .await
        .expect_err("crossed book must fail");
    assert!(error.to_string().contains("crossed"), "{error}");

    // Locked books (bid == ask) are rejected with the same rule the risk
    // engine uses: ask must be strictly greater than bid.
    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.0", "sz": "1.0", "n": 1 }]
        ]
    }));
    let error = adapter
        .top_of_book(2.0)
        .await
        .expect_err("locked book must fail");
    assert!(error.to_string().contains("locked"), "{error}");

    // Empty or mismatched coin identities are rejected.
    server.set_l2_book(json!({
        "coin": "",
        "time": now,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    let error = adapter
        .top_of_book(2.0)
        .await
        .expect_err("empty coin must fail");
    assert!(error.to_string().contains("returned coin"), "{error}");

    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [
                { "px": "100.5", "sz": "1.0", "n": 1 },
                { "px": "100.4", "sz": "1.0", "n": 1 }
            ]
        ]
    }));
    let error = adapter
        .top_of_book(2.0)
        .await
        .expect_err("unordered book must fail");
    assert!(error.to_string().contains("ordered"), "{error}");
}

#[tokio::test]
async fn quote_accepts_fifty_millisecond_future_skew_and_rejects_beyond_tolerance() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter")
    .with_quote_max_age(Duration::from_secs(5))
    .expect("quote max age")
    .with_max_clock_skew_ms(100)
    .expect("valid clock-skew tolerance");
    assert_eq!(adapter.max_clock_skew_ms(), 100);
    assert!(adapter.clock_skew_ms().is_none());
    assert!(!adapter.clock_skew_alarm());

    let now = now_ms();
    let future = now + 50;
    server.set_l2_book(json!({
        "coin": "BTC",
        "time": future,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    let (_, observed) = adapter
        .top_of_book_quote(2.0)
        .await
        .expect("a quote 50ms in the future is within tolerance");
    assert_eq!(observed.0, future);
    assert!(adapter.clock_skew_ms().is_some());
    assert!(!adapter.clock_skew_alarm());

    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now + 5_000,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    let error = adapter
        .top_of_book_quote(2.0)
        .await
        .expect_err("a quote beyond the clock-skew tolerance must fail");
    assert!(
        error.to_string().contains("leads the local clock"),
        "{error}"
    );
    assert!(adapter.clock_skew_alarm());
    assert_eq!(adapter.clock_skew_alarm_count(), 1);

    // A later in-tolerance observation clears the alarm; the count keeps history.
    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now_ms(),
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    adapter
        .top_of_book_quote(2.0)
        .await
        .expect("an in-sync quote is accepted");
    assert!(!adapter.clock_skew_alarm());
    assert_eq!(adapter.clock_skew_alarm_count(), 1);
}

#[tokio::test]
async fn clock_skew_tolerance_outside_policy_range_is_rejected() {
    let server = MockServer::start(false).await;
    for bad in [-1, exchange_port::MAX_CLOCK_SKEW_LIMIT_MS + 1, i64::MAX] {
        let adapter = HyperliquidAdapter::with_endpoints(
            TEST_ACCOUNT,
            SecretString::new(TEST_KEY.to_string()),
            Chain::Testnet,
            "BTC",
            server.endpoints(),
            test_config(),
        )
        .expect("adapter");
        assert!(adapter.with_max_clock_skew_ms(bad).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn close_refuses_new_work_without_http_fallback() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);
    let before = server.http_requests();

    connection.close();
    let error = connection
        .info(json!({ "type": "meta" }))
        .await
        .expect_err("closed transport must refuse reads");
    assert!(matches!(error, TransportError::Shutdown), "{error}");
    let request = connection
        .sign(hypersdk::hypercore::types::Action::Noop)
        .unwrap();
    let error = connection
        .send_action(request)
        .await
        .expect_err("closed transport must refuse actions");
    assert!(matches!(error, TransportError::Shutdown), "{error}");
    assert_eq!(
        server.http_requests(),
        before,
        "no HTTP fallback may start after close"
    );
    assert!(connection
        .subscribe(Subscription::Bbo {
            coin: "BTC".to_string()
        })
        .is_err());
}

#[tokio::test]
async fn fills_without_cloid_are_resolved_by_order_id() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let cloid = "0x0123456789abcdef0123456789abcdef";
    server.set_fills(json!([
        {
            "coin": "BTC",
            "px": "100.5",
            "sz": "0.005",
            "side": "B",
            "time": 1_700_000_000_000_u64,
            "startPosition": "0",
            "dir": "Open Long",
            "closedPnl": "0",
            "hash": "0xabc",
            "oid": 77,
            "crossed": true,
            "fee": "0.0005",
            "tid": 11,
            "cloid": null,
            "feeToken": "USDC"
        },
        {
            "coin": "BTC",
            "px": "100.5",
            "sz": "0.005",
            "side": "B",
            "time": 1_700_000_000_001_u64,
            "startPosition": "0",
            "dir": "Open Long",
            "closedPnl": "0",
            "hash": "0xabc",
            "oid": 77,
            "crossed": true,
            "fee": "0.0005",
            "tid": 12,
            "cloid": cloid,
            "feeToken": "USDC"
        }
    ]));

    let resolved = adapter
        .find_order_fills(
            ClientOrderId::new(cloid),
            domain::model::Timestamp(now_ms().saturating_sub(60_000)),
        )
        .await
        .expect("fills")
        .expect("known fill");
    assert_eq!(resolved.quantity, Decimal::new(1, 2));
    assert_eq!(resolved.order_ids, vec![77]);
    let mut ids = resolved.fill_ids;
    ids.sort_unstable();
    assert_eq!(ids, vec![11, 12]);
    assert_eq!(resolved.fee, Decimal::new(1, 3));
}

#[tokio::test]
async fn subscriptions_route_by_account() {
    let server = MockServer::start(false).await;
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);
    let first: Address = "0x0000000000000000000000000000000000000001"
        .parse()
        .unwrap();
    let second: Address = "0x0000000000000000000000000000000000000002"
        .parse()
        .unwrap();

    let (_first_lease, mut first_rx) = connection
        .subscribe(Subscription::UserFills { user: first })
        .expect("first subscription");
    let (_second_lease, mut second_rx) = connection
        .subscribe(Subscription::UserFills { user: second })
        .expect("second subscription");

    let first_message = timeout(Duration::from_secs(5), first_rx.recv())
        .await
        .expect("first fill timed out")
        .expect("first stream closed");
    match first_message {
        Incoming::UserFills { user, .. } => assert_eq!(user, first),
        other => panic!("unexpected first message: {other:?}"),
    }
    let second_message = timeout(Duration::from_secs(5), second_rx.recv())
        .await
        .expect("second fill timed out")
        .expect("second stream closed");
    match second_message {
        Incoming::UserFills { user, .. } => assert_eq!(user, second),
        other => panic!("unexpected second message: {other:?}"),
    }
}

#[tokio::test]
async fn stalled_consumer_is_disconnected_instead_of_growing_memory() {
    let server = MockServer::start(false).await;
    server.set_flood_bbo(2_000);
    let connection = connect(&server, test_config());
    assert!(connection.wait_connected(Duration::from_secs(5)).await);
    let (_lease, mut receiver) = connection
        .subscribe(Subscription::Bbo {
            coin: "BTC".to_string(),
        })
        .expect("bbo subscription");
    // Do not read while the venue floods the route.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut received = 0_usize;
    loop {
        match timeout(Duration::from_secs(2), receiver.recv()).await {
            Ok(Some(_)) => received += 1,
            Ok(None) => break,
            Err(_) => panic!("stalled route was never closed"),
        }
    }
    assert!(received > 0, "no messages were buffered");
    assert!(
        received <= 64,
        "the route buffer (64) must bound retained messages, got {received}"
    );
}

#[tokio::test]
async fn rate_limit_http_fallback_is_classified() {
    let server = MockServer::start(true).await;
    server.set_http_status(429);
    let mut config = test_config();
    config.connect_wait = Duration::from_millis(100);
    config.retry_attempts = 1;
    let connection = connect(&server, config);
    let error = connection
        .clearinghouse_state(TEST_ACCOUNT.parse::<Address>().unwrap())
        .await
        .expect_err("429 must be returned");
    assert!(
        matches!(error, TransportError::Http { status: 429, .. }),
        "{error}"
    );
    assert!(matches!(
        error.into_exchange_error(),
        exchange_port::ExchangeError::RateLimit { .. }
    ));
}

#[tokio::test]
async fn duplicate_fill_pages_are_rejected_as_truncated() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let anchor = adapter.venue_history("opaque".into(), None).await.unwrap();
    let previous = domain::model::VenueBoundary {
        at_ms: anchor.end.at_ms - 1000,
        size: Decimal::new(-1, 2),
    };
    server.set_fills(json!([user_fill(), user_fill()]));
    let interval = adapter
        .venue_history("opaque".into(), Some(previous.clone()))
        .await
        .unwrap();
    assert_eq!(interval.fills.len(), 1);
    let fill = interval.fills.first().unwrap();
    assert_eq!(fill.at_ms, interval.end.at_ms);
    assert_eq!(previous.size + fill.signed_size, interval.end.size);
    assert_eq!(fill.fee, Decimal::new(1, 3));
    assert!(interval.fill_pages > 0 && interval.funding_pages > 0);
    let rows: Vec<Value> = (0..2000).map(|_| user_fill()).collect();
    server.set_fills(json!(rows));
    assert!(adapter
        .venue_history("opaque".into(), Some(previous))
        .await
        .is_err());
    let error = adapter
        .find_order_fills(
            ClientOrderId::new("0x0123456789abcdef0123456789abcdef"),
            domain::model::Timestamp(now_ms().saturating_sub(60_000)),
        )
        .await
        .expect_err("a repeated full page is truncated evidence");
    assert!(
        error.to_string().contains("truncated") || error.to_string().contains("history"),
        "{error}"
    );
}

#[tokio::test]
async fn venue_history_pages_funding_and_flags_an_uncovered_range() {
    let server = MockServer::start(false).await;
    let adapter = btc_adapter(&server);
    let anchor = adapter.venue_history("opaque".into(), None).await.unwrap();
    let end = anchor.end.at_ms as u64;
    let previous = domain::model::VenueBoundary {
        at_ms: anchor.end.at_ms - 1000,
        ..anchor.end
    };
    let row = |time: u64, coin: &str| {
        json!({"time": time, "hash": "0x0", "delta": {
            "type": "funding", "coin": coin, "usdc": "-1.0", "szi": "1.0", "fundingRate": "0.0001"
        }})
    };
    let read = |rows: Vec<Value>| {
        server.set_funding_updates(json!(rows));
        adapter.venue_history("opaque".into(), Some(previous.clone()))
    };
    let paged = (0..700)
        .map(|index| row(end - 700 + index, "BTC"))
        .collect();
    let history = read(paged).await.unwrap();
    assert_eq!(history.funding.len(), 700);
    assert_eq!(history.funding_pages, 2);

    // The fills stay usable, but funding coverage must not be claimed.
    let stuck = (0..600)
        .map(|index| row(end, &format!("COIN{index}")))
        .collect();
    let history = read(stuck).await.unwrap();
    assert_eq!(history.funding_pages, 0);
    assert!(history.funding.is_empty());
}

#[tokio::test]
async fn reconnect_during_a_write_is_ambiguous_and_not_retried() {
    let server = MockServer::start(false).await;
    server.set_hang_action(true);
    let mut config = test_config();
    config.request_timeout = Duration::from_secs(2);
    config.operation_timeout = Duration::from_secs(4);
    let connection = connect(&server, config);
    assert!(connection.wait_connected(Duration::from_secs(5)).await);

    let writer = connection.clone();
    let write = tokio::spawn(async move {
        let request = writer.sign(hypersdk::hypercore::types::Action::Noop)?;
        writer.send_action(request).await
    });
    // Wait until the action has been posted, then drop the socket.
    for _ in 0..50 {
        let posted =
            server.state.posts.lock().await.iter().any(|post| {
                post.pointer("/request/type").and_then(Value::as_str) == Some("action")
            });
        if posted {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    server.disconnect_all();

    let result = timeout(Duration::from_secs(4), write)
        .await
        .expect("writer did not finish")
        .expect("writer task panicked");
    let error = result.expect_err("a disconnected write is ambiguous");
    assert!(
        matches!(
            error,
            TransportError::Ambiguous { .. } | TransportError::Disconnected
        ),
        "{error}"
    );
    let actions = server
        .state
        .posts
        .lock()
        .await
        .iter()
        .filter(|post| post.pointer("/request/type").and_then(Value::as_str) == Some("action"))
        .count();
    assert_eq!(actions, 1, "the action must not be resent");
}

#[tokio::test]
async fn builder_rejects_invalid_slippage_and_disabled_quote_freshness() {
    let server = MockServer::start(false).await;
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 10_000.0] {
        let adapter = HyperliquidAdapter::with_endpoints(
            TEST_ACCOUNT,
            SecretString::new(TEST_KEY.to_string()),
            Chain::Testnet,
            "BTC",
            server.endpoints(),
            test_config(),
        )
        .expect("adapter");
        assert!(adapter.with_slippage_bps(bad).is_err(), "{bad}");
    }
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter")
    .with_slippage_bps(0.0)
    .expect("zero slippage is valid");
    assert!(adapter.slippage_bps() == 0.0);
    let zero_age = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter")
    .with_quote_max_age(Duration::ZERO);
    assert!(zero_age.is_err());
    let positive_age = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter")
    .with_quote_max_age(Duration::from_millis(1));
    assert!(positive_age.is_ok());
}

#[tokio::test]
async fn select_rejects_market_changes_while_a_subscription_is_active() {
    let server = MockServer::start(false).await;
    let mut adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let receiver = adapter.subscribe_book_updates().expect("book subscription");
    assert!(adapter.connection().active_subscriptions() >= 1);
    let error = adapter
        .select(&Symbol::new("ETH-PERP", "testnet", "perp"))
        .await
        .expect_err("select must not retarget active streams");
    assert!(error.to_string().contains("subscriptions"), "{error}");
    assert_eq!(adapter.market(), "BTC");
    drop(receiver);
}

#[tokio::test]
async fn carry_validates_funding_rate_and_uses_venue_interval() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    assert_eq!(
        adapter.carry().await.unwrap(),
        exchange_port::Carry::Funding {
            rate: Decimal::new(-2, 5),
            interval_seconds: 3600,
        }
    );
    // Venue metadata can declare another interval; it is not hardcoded.
    server.set_predicted_fundings(json!([
        ["BTC", [
            ["BybitPerp", {"fundingRate":"0.0","nextFundingTime":1800000000000_u64,"fundingIntervalHours":8}],
            ["HlPerp", {"fundingRate":"-0.00002","nextFundingTime":1800000000000_u64,"fundingIntervalHours":2}]
        ]]
    ]));
    assert_eq!(
        adapter.carry().await.unwrap(),
        exchange_port::Carry::Funding {
            rate: Decimal::new(-2, 5),
            interval_seconds: 7200,
        }
    );
    // A context-provided interval is validated and preferred over the venue
    // prediction endpoint.
    server.set_asset_ctxs(json!([
        {"funding":"0.0001"},{"funding":"-0.00002","fundingIntervalHours":3}
    ]));
    assert_eq!(
        adapter.carry().await.unwrap(),
        exchange_port::Carry::Funding {
            rate: Decimal::new(-2, 5),
            interval_seconds: 10_800,
        }
    );
    server.set_asset_ctxs(json!([
        {"funding":"0.0001"},{"funding":"-0.00002","fundingIntervalHours":0}
    ]));
    assert!(adapter.carry().await.is_err());
    // An implausible rate or interval fails closed.
    server.set_asset_ctxs(json!([
        {"funding":"0.0001"},{"funding":"0.5"}
    ]));
    let error = adapter
        .carry()
        .await
        .expect_err("implausible rate must fail");
    assert!(
        error.to_string().contains("implausible funding rate"),
        "{error}"
    );
    server.set_asset_ctxs(json!([
        {"funding":"0.0001"},{"funding":"-0.00002"}
    ]));
    server.set_predicted_fundings(json!([
        ["BTC", [
            ["HlPerp", {"fundingRate":"-0.00002","nextFundingTime":1800000000000_u64,"fundingIntervalHours":48}]
        ]]
    ]));
    let error = adapter
        .carry()
        .await
        .expect_err("implausible interval must fail");
    assert!(error.to_string().contains("funding interval"), "{error}");
}

#[tokio::test]
async fn fees_are_read_from_the_simulated_venue_response() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let default = adapter.fees().await.unwrap();
    assert_eq!(default.taker, Decimal::new(45, 5));
    server.set_fees(json!({
        "userAddRate":"-0.00001","userCrossRate":"0.00060",
        "userSpotAddRate":"0.0004","userSpotCrossRate":"0.0007"
    }));
    let higher = adapter.fees().await.unwrap();
    assert_eq!(higher.taker, Decimal::new(6, 4));
}

#[tokio::test]
async fn net_transfers_sum_deposits_withdrawals_and_transfers_in_the_utc_window() {
    let server = MockServer::start(false).await;
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter");
    let other = "0x0000000000000000000000000000000000000001";
    server.set_ledger_updates(json!([
        {"time": 500_u64, "hash": "0x0", "delta": {"type": "deposit", "usdc": "999.0"}},
        {"time": 1000_u64, "hash": "0x1", "delta": {"type": "deposit", "usdc": "100.0"}},
        {"time": 2000_u64, "hash": "0x2", "delta": {"type": "withdraw", "usdc": "40.0", "nonce": 1, "fee": "1.0"}},
        {"time": 3000_u64, "hash": "0x3", "delta": {"type": "internalTransfer", "usdc": "10.0", "user": TEST_ACCOUNT, "destination": other, "fee": "0.5"}},
        {"time": 4000_u64, "hash": "0x4", "delta": {"type": "internalTransfer", "usdc": "25.0", "user": other, "destination": TEST_ACCOUNT, "fee": "0.0"}},
        {"time": 6000_u64, "hash": "0x5", "delta": {"type": "deposit", "usdc": "999.0"}}
    ]));
    // Fees are ignored so the adjustment never hides a loss:
    // 100 - 40 - 10 + 25 = 75, excluding entries outside [1000, 5000].
    assert_eq!(
        adapter.net_transfers_between(1000, 5000).await.unwrap(),
        Decimal::from(75)
    );
    assert_eq!(
        adapter.net_transfers_between(0, 999).await.unwrap(),
        Decimal::from(999)
    );
    assert!(adapter.net_transfers_between(5000, 1000).await.is_err());

    // Documented delta shapes without a `usdc` field, transfers to itself and
    // trading results on a standard account.
    server.set_ledger_updates(json!([
        {"time": 1000_u64, "hash": "0xa", "delta": {"type": "vaultWithdraw", "vault": other, "user": TEST_ACCOUNT, "requestedUsd": "50.0", "commission": "1.0", "closingCost": "0.0", "basis": "40.0", "netWithdrawnUsd": "49.0"}},
        {"time": 1001_u64, "hash": "0xb", "delta": {"type": "accountClassTransfer", "usdc": "30.0", "toPerp": false}},
        {"time": 1002_u64, "hash": "0xc", "delta": {"type": "send", "user": TEST_ACCOUNT, "destination": TEST_ACCOUNT, "sourceDex": "spot", "destinationDex": "", "token": "USDC", "amount": "12.0", "usdcValue": "12.0", "fee": "0.0", "nativeTokenFee": "0.0", "nonce": 1, "feeToken": ""}},
        {"time": 1003_u64, "hash": "0xd", "delta": {"type": "spotTransfer", "token": "HYPE", "amount": "3.0", "usdcValue": "90.0", "user": other, "destination": TEST_ACCOUNT, "fee": "0.0", "nativeTokenFee": "0.0", "nonce": null, "feeToken": ""}},
        {"time": 1004_u64, "hash": "0xe", "delta": {"type": "liquidation", "liquidatedNtlPos": "100.0", "accountValue": "5.0", "leverageType": "Cross", "liquidatedPositions": []}},
        {"time": 1005_u64, "hash": "0xf", "delta": {"type": "subAccountTransfer", "usdc": "7.0", "user": TEST_ACCOUNT, "destination": TEST_ACCOUNT}}
    ]));
    // 49 - 30 + 12 (spot -> perp self send) + 0 + 0 + 0 = 31.
    assert_eq!(
        adapter.net_transfers_between(1000, 5000).await.unwrap(),
        Decimal::from(31)
    );
    // On a unified account spot USDC is the equity: class transfers and
    // self sends are neutral, while USDC spot transfers from others count.
    server.set_abstraction("unifiedAccount");
    server.set_ledger_updates(json!([
        {"time": 1001_u64, "hash": "0xb", "delta": {"type": "accountClassTransfer", "usdc": "30.0", "toPerp": false}},
        {"time": 1002_u64, "hash": "0xc", "delta": {"type": "send", "user": TEST_ACCOUNT, "destination": TEST_ACCOUNT, "sourceDex": "spot", "destinationDex": "", "token": "USDC", "amount": "12.0", "usdcValue": "12.0", "fee": "0.0", "nativeTokenFee": "0.0", "nonce": 1, "feeToken": ""}},
        {"time": 1003_u64, "hash": "0xd", "delta": {"type": "spotTransfer", "token": "USDC", "amount": "8.0", "usdcValue": "8.0", "user": other, "destination": TEST_ACCOUNT, "fee": "0.0", "nativeTokenFee": "0.0", "nonce": null, "feeToken": ""}}
    ]));
    assert_eq!(
        adapter.net_transfers_between(1000, 5000).await.unwrap(),
        Decimal::from(8)
    );
    server.set_abstraction("disabled");

    // A window with more entries than one venue page is read completely.
    let many: Vec<Value> = (0..750_u64)
        .map(|index| json!({"time": 10_000 + index, "hash": format!("0xp{index}"), "delta": {"type": "deposit", "usdc": "1.0"}}))
        .collect();
    server.set_ledger_updates(json!(many));
    assert_eq!(
        adapter.net_transfers_between(10_000, 20_000).await.unwrap(),
        Decimal::from(750)
    );

    // One transaction can carry several distinct movements.
    server.set_ledger_updates(json!([
        {"time": 1000_u64, "hash": "0x1", "delta": {"type": "deposit", "usdc": "100.0"}},
        {"time": 1000_u64, "hash": "0x1", "delta": {"type": "withdraw", "usdc": "40.0", "nonce": 1, "fee": "1.0"}}
    ]));
    assert_eq!(
        adapter.net_transfers_between(1000, 5000).await.unwrap(),
        Decimal::from(60)
    );

    // Malformed, unknown or ambiguous USDC entries fail closed.
    for delta in [
        json!({"type": "mystery", "usdc": "10.0"}),
        json!({"type": "deposit", "usdc": "not-a-number"}),
        json!({"type": "borrowLend", "token": "USDC", "operation": "borrow", "amount": "5.0", "interestAmount": "0.0"}),
        json!({"type": "accountClassTransfer", "usdc": "5.0"}),
    ] {
        server.set_ledger_updates(json!([{"time": 2000_u64, "hash": "0x2", "delta": delta}]));
        assert!(adapter.net_transfers_between(1000, 5000).await.is_err());
    }
}

fn btc_adapter(server: &MockServer) -> HyperliquidAdapter {
    HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .expect("adapter")
}

async fn try_ioc(adapter: &HyperliquidAdapter) -> Result<domain::model::Fill, WriteError> {
    adapter
        .execute_ioc(
            &Symbol::from("BTC"),
            Direction::Long,
            &test_quote(),
            Decimal::new(1, 2),
            false,
            ClientOrderId::new("0x0123456789abcdef0123456789abcdef"),
        )
        .await
}

#[tokio::test]
async fn socket_status_lines_keep_writes_ambiguous_and_reads_recoverable() {
    let server = MockServer::start(false).await;
    let adapter = btc_adapter(&server);

    // Observed on testnet: the payload is a bare HTTP status line.
    for payload in ["500 Internal Server Error", "something unexpected"] {
        server.set_post_error(Some(("action", payload)));
        let error = try_ioc(&adapter).await.expect_err("the write failed");
        assert!(
            matches!(error, WriteError::Unknown(_)),
            "{payload}: {error:?}"
        );
    }
    server.set_post_error(Some(("action", "422 Unprocessable Entity: bad order")));
    let error = try_ioc(&adapter).await.expect_err("the write was refused");
    assert!(
        matches!(
            error,
            WriteError::Refused(ExchangeError::InvalidOrder { .. })
        ),
        "{error:?}"
    );

    let account = TEST_ACCOUNT.parse::<Address>().unwrap();
    server.set_post_error(Some(("info", "500 Internal Server Error")));
    adapter
        .connection()
        .clearinghouse_state(account)
        .await
        .expect("a failed socket read falls back to HTTP");
    assert!(adapter.connection().health().http_fallbacks >= 1);

    // Both paths fail: the HTTP class must survive.
    server.set_http_status(429);
    let error = adapter
        .position_size(&Symbol::from("BTC"))
        .await
        .expect_err("both transports failed");
    assert!(
        matches!(error, exchange_port::ExchangeError::RateLimit { .. }),
        "{error:?}"
    );
    server.set_http_status(400);
    let error = adapter
        .position_size(&Symbol::from("BTC"))
        .await
        .expect_err("both transports failed");
    assert_eq!(error.message(), "rate limited");
}

#[tokio::test]
async fn unclear_ioc_replies_require_reconciliation() {
    let server = MockServer::start(false).await;
    let adapter = btc_adapter(&server);
    for reply in [
        json!({ "type": "order", "data": { "statuses": [] } }),
        json!({ "type": "order", "data": { "statuses": ["waitingForFill"] } }),
        json!({ "type": "order", "data": { "statuses": [{ "resting": { "oid": 1 } }] } }),
        json!({ "type": "default" }),
    ] {
        server.set_order_status_override(Some(reply.clone())).await;
        let error = try_ioc(&adapter).await.expect_err("no definitive fill");
        assert!(
            matches!(error, WriteError::Unknown(_)),
            "{reply}: {error:?}"
        );
    }
}

#[tokio::test]
async fn funding_charges_cover_every_page_or_fail() {
    let server = MockServer::start(false).await;
    let adapter = btc_adapter(&server);
    let symbol = Symbol::from("BTC");
    let row = |time: u64, coin: &str| {
        json!({"time": time, "hash": "0x0", "delta": {
            "type": "funding", "coin": coin, "usdc": "-1.0", "szi": "1.0", "fundingRate": "0.0001"
        }})
    };
    // Rows of other markets consume the shared page limit.
    let updates: Vec<Value> = (0..400_u64)
        .flat_map(|hour| [row(1000 + hour, "BTC"), row(1000 + hour, "ETH")])
        .collect();
    server.set_funding_updates(json!(updates));
    let charges = adapter
        .funding_charges(&symbol, Timestamp(1000), Timestamp(5000))
        .await
        .unwrap();
    assert_eq!(charges.len(), 400);
    assert!(charges
        .windows(2)
        .all(|pair| pair[0].charge_time < pair[1].charge_time));

    let stuck: Vec<Value> = (0..600)
        .map(|index| row(1000, &format!("COIN{index}")))
        .collect();
    server.set_funding_updates(json!(stuck));
    assert!(adapter
        .funding_charges(&symbol, Timestamp(1000), Timestamp(5000))
        .await
        .is_err());
}
