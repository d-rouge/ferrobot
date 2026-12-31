//! A small stand-in for the Hyperliquid testnet API: accounts, API wallets,
//! signed orders, positions and protective orders, all in memory.
//!
//! Each market has one entry signal, on the last closed five-minute candle:
//! long on BTC, short on ETH.
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use domain::Decimal;
use hypersdk::hypercore::types::{Action, ActionRequest, OrderRequest, OrderTypePlacement, TpSl};
use hypersdk::hypercore::Chain;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::watch;

const ENTRY: i64 = 300_000;
const HOUR: i64 = 3_600_000;
const FEE: Decimal = Decimal::from_parts(45, 0, 0, false, 5);
const CASH: Decimal = Decimal::from_parts(1_000, 0, 0, false, 0);
/// Leaves the bots a minute to start before the signal is too old.
const SIGNAL_MARGIN: i64 = 60_000;

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

struct Market {
    coin: &'static str,
    size_decimals: u32,
    max_leverage: u64,
    base: Decimal,
    /// 1 for a rising market, -1 for a falling one.
    trend: i64,
    mid: Decimal,
    tick: Decimal,
}

struct Position {
    size: Decimal,
    entry: Decimal,
}

struct Account {
    cash: Decimal,
    leverage: HashMap<usize, u32>,
    positions: HashMap<usize, Position>,
    /// Every order ever placed, with its status.
    orders: Vec<Value>,
    fills: Vec<Value>,
}

impl Default for Account {
    fn default() -> Self {
        Self {
            cash: CASH,
            leverage: HashMap::new(),
            positions: HashMap::new(),
            orders: Vec::new(),
            fills: Vec::new(),
        }
    }
}

struct Book {
    markets: Vec<Market>,
    /// API wallet to account.
    agents: HashMap<String, String>,
    accounts: HashMap<String, Account>,
    signal_at: i64,
    next_id: u64,
    /// Every request so far: when and with what weight.
    requests: Vec<(Instant, u64)>,
    sockets: usize,
}

#[derive(Clone)]
pub struct Venue {
    book: Arc<Mutex<Book>>,
    /// While true every request fails and open sockets close.
    offline: watch::Sender<bool>,
}

fn text(value: &Value, key: &str) -> String {
    value[key].as_str().unwrap_or_default().to_ascii_lowercase()
}

fn decimal(value: &Value) -> Decimal {
    value.as_str().unwrap().parse().unwrap()
}

/// Documented weight of a request.
fn weight(kind: &str, answer: &Value) -> u64 {
    let items = answer.as_array().map_or(0, Vec::len) as u64;
    match kind {
        "l2Book"
        | "allMids"
        | "clearinghouseState"
        | "orderStatus"
        | "spotClearinghouseState"
        | "exchangeStatus" => 2,
        "userRole" => 60,
        "candleSnapshot" => 20 + items / 60,
        "userFillsByTime" | "historicalOrders" | "userFunding" | "fundingHistory" => {
            20 + items / 20
        }
        _ => 20,
    }
}

impl Venue {
    pub fn new() -> Self {
        let market = |coin, size_decimals, max_leverage, base: i64, trend, tick: &str| {
            let base = Decimal::from(base);
            Market {
                coin,
                size_decimals,
                max_leverage,
                base,
                trend,
                // Where the signal candle closes.
                mid: base * (Decimal::ONE + Decimal::new(7 * trend, 3)),
                tick: tick.parse().unwrap(),
            }
        };
        let closed = now() - now().rem_euclid(ENTRY);
        let old = now() - closed > ENTRY - SIGNAL_MARGIN;
        Self {
            book: Arc::new(Mutex::new(Book {
                markets: vec![
                    market("BTC", 5, 40, 60_000, 1, "1"),
                    market("ETH", 4, 25, 3_000, -1, "0.1"),
                ],
                agents: HashMap::new(),
                accounts: HashMap::new(),
                signal_at: closed + if old { ENTRY } else { 0 },
                next_id: 1,
                requests: Vec::new(),
                sockets: 0,
            })),
            offline: watch::Sender::new(false),
        }
    }

    fn book(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap()
    }

    /// The account approves an API wallet, as on the venue's site.
    pub fn approve(&self, account: &str, agent: &str) {
        let account = account.to_ascii_lowercase();
        let mut book = self.book();
        book.accounts.entry(account.clone()).or_default();
        book.agents.insert(agent.to_ascii_lowercase(), account);
    }

    /// Move a market. Protective orders execute when the price reaches them.
    pub fn set_price(&self, coin: &str, price: Decimal) {
        let mut book = self.book();
        let asset = book.markets.iter().position(|m| m.coin == coin).unwrap();
        book.markets[asset].mid = price;
        let owners: Vec<String> = book.accounts.keys().cloned().collect();
        for owner in owners {
            book.trigger(&owner, asset);
        }
    }

    pub fn set_offline(&self, offline: bool) {
        self.offline.send_replace(offline);
    }

    /// Highest request weight within any minute so far.
    pub fn busiest_minute(&self) -> u64 {
        let requests = &self.book().requests;
        let minute_from = |start: usize| {
            requests[start..]
                .iter()
                .take_while(|(at, _)| *at - requests[start].0 < Duration::from_secs(60))
                .map(|(_, weight)| weight)
                .sum()
        };
        (0..requests.len()).map(minute_from).max().unwrap_or(0)
    }

    pub fn forget_requests(&self) {
        self.book().requests.clear();
    }

    pub fn sockets(&self) -> usize {
        self.book().sockets
    }

    /// Signed size on a market, zero when flat.
    pub fn position(&self, account: &str, coin: &str) -> Decimal {
        let book = self.book();
        let asset = book.markets.iter().position(|m| m.coin == coin).unwrap();
        book.accounts
            .get(&account.to_ascii_lowercase())
            .and_then(|account| account.positions.get(&asset))
            .map_or(Decimal::ZERO, |position| position.size)
    }

    /// Resting protective orders on a market.
    pub fn protection(&self, account: &str, coin: &str) -> usize {
        let book = self.book();
        let account = book.accounts.get(&account.to_ascii_lowercase());
        account.map_or(0, |a| a.open().filter(|o| o["coin"] == coin).count())
    }

    pub async fn serve(self, listener: TcpListener) {
        let app = Router::new()
            .route("/info", post(info))
            .route("/ws", get(socket))
            .route("/control/approve", post(approve))
            .route("/control/price", post(price))
            .route("/control/offline", post(offline))
            .with_state(self);
        axum::serve(listener, app).await.unwrap();
    }
}

impl Account {
    fn open(&self) -> impl Iterator<Item = &Value> {
        self.orders
            .iter()
            .filter(|order| order["status"] == "open")
            .map(|order| &order["order"])
    }
}

impl Market {
    fn bid(&self) -> Decimal {
        self.mid - self.tick
    }

    fn ask(&self) -> Decimal {
        self.mid + self.tick
    }

    fn book(&self) -> Value {
        let level = |price: Decimal| json!({"px": price.to_string(), "sz": "50", "n": 3});
        let deep = self.tick * Decimal::from(5);
        json!({"coin": self.coin, "time": now(), "levels": [
            [level(self.bid()), level(self.bid() - deep)],
            [level(self.ask()), level(self.ask() + deep)],
        ]})
    }

    /// A slow trend up to the signal, then the live price.
    fn price(&self, at: i64, signal_at: i64) -> Decimal {
        if at > signal_at {
            return self.mid;
        }
        let bars = Decimal::from((at - signal_at) / 60_000) / Decimal::from(5);
        self.base * (Decimal::ONE + bars * Decimal::new(2 * self.trend, 4))
    }

    fn candle(&self, open: i64, step: i64, interval: &str, signal_at: i64) -> Value {
        let close = open + step;
        let first = self.price(open, signal_at);
        let mut last = self.price(close, signal_at);
        let wick = self.base * Decimal::new(5, 3);
        let (mut high, mut low) = (first.max(last) + wick, first.min(last) - wick);
        if step == ENTRY && close == signal_at {
            // The breakout that the strategy waits for.
            last = self.base * (Decimal::ONE + Decimal::new(7 * self.trend, 3));
            high = high.max(last);
            low = low.min(last);
        }
        let number = |price: Decimal| price.round_dp(1).to_string();
        json!({"t": open, "T": close - 1, "s": self.coin, "i": interval, "n": 10, "v": "100",
            "o": number(first), "c": number(last), "h": number(high), "l": number(low)})
    }
}

fn step(interval: &str) -> i64 {
    let (count, unit) = interval.split_at(interval.len() - 1);
    let unit = match unit {
        "m" => 60_000,
        "h" => HOUR,
        _ => 24 * HOUR,
    };
    count.parse::<i64>().unwrap() * unit
}

impl Book {
    fn market(&self, coin: &str) -> &Market {
        self.markets.iter().find(|m| m.coin == coin).unwrap()
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn info(&mut self, body: &Value) -> Value {
        let kind = body["type"].as_str().unwrap_or_default();
        let answer = self.answer(kind, body);
        self.requests.push((Instant::now(), weight(kind, &answer)));
        answer
    }

    fn answer(&self, kind: &str, body: &Value) -> Value {
        let user = text(body, "user");
        let nobody = Account::default();
        let account = self.accounts.get(&user).unwrap_or(&nobody);
        let from = body["startTime"].as_i64().unwrap_or(0);
        let to = body["endTime"].as_i64().unwrap_or(i64::MAX);
        match kind {
            "meta" => json!({"collateralToken": 0, "universe": self.universe()}),
            "metaAndAssetCtxs" => {
                let context = json!({"funding": "0"});
                json!([{"universe": self.universe()}, vec![context; self.markets.len()]])
            }
            "spotMeta" => json!({"universe": [], "tokens": [{"name": "USDC", "index": 0,
                "tokenId": "0x6d1e7cde53ba9467b783cb7c530ce054", "szDecimals": 8,
                "weiDecimals": 8, "evmContract": null, "isCanonical": true}]}),
            "perpDexs" => json!([null]),
            "predictedFundings" => {
                let next = now() - now().rem_euclid(HOUR) + HOUR;
                let row = |m: &Market| {
                    json!([m.coin, [["HlPerp", {"fundingRate": "0",
                    "nextFundingTime": next, "fundingIntervalHours": 1}]]])
                };
                self.markets.iter().map(row).collect()
            }
            "fundingHistory" => {
                let first = from + (HOUR - from.rem_euclid(HOUR)) % HOUR;
                let row = |time| {
                    json!({"coin": body["coin"], "fundingRate": "0",
                    "premium": "0", "time": time})
                };
                (first..=to.min(now()))
                    .step_by(HOUR as usize)
                    .map(row)
                    .collect()
            }
            "allMids" => self
                .markets
                .iter()
                .map(|m| (m.coin.to_owned(), json!(m.mid.to_string())))
                .collect(),
            "l2Book" => self.market(body["coin"].as_str().unwrap()).book(),
            "candleSnapshot" => {
                let request = &body["req"];
                let interval = request["interval"].as_str().unwrap();
                let step = step(interval);
                let market = self.market(request["coin"].as_str().unwrap());
                let start = request["startTime"].as_i64().unwrap();
                let end = request["endTime"].as_i64().unwrap();
                (start + (step - start.rem_euclid(step)) % step..=end)
                    .step_by(step as usize)
                    .map(|open| market.candle(open, step, interval, self.signal_at))
                    .collect()
            }
            "userRole" => match self.agents.get(&user) {
                Some(owner) => json!({"role": "agent", "data": {"user": owner}}),
                None if self.accounts.contains_key(&user) => json!({"role": "user"}),
                None => json!({"role": "missing"}),
            },
            "userFees" => json!({"userAddRate": "0.00015", "userCrossRate": FEE.to_string(),
                "userSpotAddRate": "0.0004", "userSpotCrossRate": "0.0007"}),
            "userAbstraction" => json!("disabled"),
            "webData3" => json!({"userState": {}, "perpDexStates": [{}]}),
            "spotClearinghouseState" => json!({"balances": []}),
            "userFunding" | "userNonFundingLedgerUpdates" => json!([]),
            "clearinghouseState" => self.state(account),
            "frontendOpenOrders" => account.open().cloned().collect(),
            "historicalOrders" => account.orders.iter().cloned().collect(),
            "orderStatus" => {
                let field = if body["oid"].is_string() {
                    "cloid"
                } else {
                    "oid"
                };
                match account
                    .orders
                    .iter()
                    .find(|o| o["order"][field] == body["oid"])
                {
                    Some(order) => json!({"status": "order", "order": order}),
                    None => json!({"status": "unknownOid"}),
                }
            }
            "userFillsByTime" => {
                let inside = |fill: &&Value| (from..=to).contains(&fill["time"].as_i64().unwrap());
                account.fills.iter().filter(inside).cloned().collect()
            }
            _ => json!({}),
        }
    }

    fn universe(&self) -> Value {
        let row = |m: &Market| {
            json!({"name": m.coin, "maxLeverage": m.max_leverage, "szDecimals": m.size_decimals,
            "onlyIsolated": false, "growthMode": "disabled", "isDelisted": false,
            "isAlignedQuoteToken": false})
        };
        self.markets.iter().map(row).collect()
    }

    fn state(&self, account: &Account) -> Value {
        let (mut notional, mut margin, mut profit) = (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO);
        let mut positions = Vec::new();
        for (asset, position) in &account.positions {
            let market = &self.markets[*asset];
            let leverage = account.leverage.get(asset).copied().unwrap_or(1);
            let value = position.size.abs() * market.mid;
            let gain = position.size * (market.mid - position.entry);
            let used = value / Decimal::from(leverage);
            notional += value;
            margin += used;
            profit += gain;
            positions.push(json!({"type": "oneWay", "position": {
                "coin": market.coin, "szi": position.size.to_string(),
                "leverage": {"type": "isolated", "value": leverage, "rawUsd": "0"},
                "entryPx": position.entry.to_string(), "positionValue": value.to_string(),
                "unrealizedPnl": gain.to_string(), "returnOnEquity": "0", "liquidationPx": null,
                "marginUsed": used.to_string(), "maxLeverage": market.max_leverage,
                "cumFunding": {"allTime": "0", "sinceOpen": "0", "sinceChange": "0"}}}));
        }
        let value = account.cash + profit;
        let summary = json!({"accountValue": value.to_string(), "totalNtlPos": notional.to_string(),
            "totalRawUsd": account.cash.to_string(), "totalMarginUsed": margin.to_string()});
        json!({"marginSummary": summary, "crossMarginSummary": summary,
            "crossMaintenanceMarginUsed": "0", "withdrawable": (value - margin).to_string(),
            "assetPositions": positions, "time": now()})
    }

    /// A signed request. The signature says who is asking, as on the venue.
    fn act(&mut self, request: Value) -> Value {
        self.requests.push((Instant::now(), 1));
        let request: ActionRequest = serde_json::from_value(request).unwrap();
        let signer = request.recover(Chain::Testnet).unwrap().to_string();
        let Some(owner) = self.agents.get(&signer.to_ascii_lowercase()).cloned() else {
            let error = format!("User or API Wallet {signer} does not exist.");
            return json!({"status": "err", "response": error});
        };
        let response = match request.action {
            Action::Order(batch) => {
                let place = |order: &OrderRequest| self.place(&owner, order);
                let statuses: Vec<Value> = batch.orders.iter().map(place).collect();
                json!({"type": "order", "data": {"statuses": statuses}})
            }
            Action::Cancel(batch) => {
                let ids = batch.cancels.iter().map(|c| ("oid", json!(c.oid)));
                self.cancel(&owner, ids.collect())
            }
            Action::CancelByCloid(batch) => {
                let ids = batch.cancels.iter().map(|c| ("cloid", json!(c.cloid)));
                self.cancel(&owner, ids.collect())
            }
            Action::UpdateLeverage(update) => {
                let account = self.accounts.get_mut(&owner).unwrap();
                account.leverage.insert(update.asset, update.leverage);
                json!({"type": "default"})
            }
            other => panic!("unexpected action {other:?}"),
        };
        json!({"status": "ok", "response": response})
    }

    fn cancel(&mut self, owner: &str, ids: Vec<(&str, Value)>) -> Value {
        let account = self.accounts.get_mut(owner).unwrap();
        let mut cancel = |(field, id): (&str, Value)| {
            let open = |o: &&mut Value| o["status"] == "open" && o["order"][field] == id;
            match account.orders.iter_mut().find(open) {
                Some(order) => {
                    order["status"] = json!("canceled");
                    json!("success")
                }
                None => json!({"error": "Order was never placed, already canceled, or filled."}),
            }
        };
        let statuses: Vec<Value> = ids.into_iter().map(&mut cancel).collect();
        json!({"type": "cancel", "data": {"statuses": statuses}})
    }

    fn place(&mut self, owner: &str, order: &OrderRequest) -> Value {
        let oid = self.id();
        let market = &self.markets[order.asset];
        let trigger = match &order.order_type {
            OrderTypePlacement::Trigger {
                trigger_px, tpsl, ..
            } => Some((trigger_px.to_string(), matches!(tpsl, TpSl::Sl))),
            OrderTypePlacement::Limit { .. } => None,
        };
        let kind = match &trigger {
            Some((_, true)) => "Stop Market",
            Some((_, false)) => "Take Profit Market",
            None => "Limit",
        };
        let saved = json!({"status": "open", "statusTimestamp": now(), "order": {
            "coin": market.coin, "side": if order.is_buy { "B" } else { "A" },
            "limitPx": order.limit_px.to_string(), "sz": order.sz.to_string(), "oid": oid,
            "timestamp": now(), "triggerCondition": "N/A", "isTrigger": trigger.is_some(),
            "triggerPx": trigger.as_ref().map_or("0", |(price, _)| price), "children": [],
            "isPositionTpsl": trigger.is_some(), "reduceOnly": order.reduce_only,
            "orderType": kind, "origSz": order.sz.to_string(), "tif": null,
            "cloid": order.cloid}});
        self.accounts.get_mut(owner).unwrap().orders.push(saved);
        if trigger.is_some() {
            return json!("waitingForTrigger");
        }
        let market = &self.markets[order.asset];
        let (price, crosses) = if order.is_buy {
            (market.ask(), order.limit_px >= market.ask())
        } else {
            (market.bid(), order.limit_px <= market.bid())
        };
        if !crosses {
            let orders = &mut self.accounts.get_mut(owner).unwrap().orders;
            orders.last_mut().unwrap()["status"] = json!("iocCancelRejected");
            return json!({"error": "Order could not immediately match against any resting orders."});
        }
        self.fill(owner, order.asset, oid, price);
        json!({"filled": {"totalSz": order.sz.to_string(), "avgPx": price.to_string(), "oid": oid}})
    }

    /// Execute the whole order at one price.
    fn fill(&mut self, owner: &str, asset: usize, oid: u64, price: Decimal) {
        let tid = self.id();
        let coin = self.markets[asset].coin;
        let account = self.accounts.get_mut(owner).unwrap();
        let order = account
            .orders
            .iter_mut()
            .find(|o| o["order"]["oid"] == oid)
            .unwrap();
        let size = decimal(&order["order"]["sz"]);
        let buy = order["order"]["side"] == "B";
        order["status"] = json!("filled");
        order["order"]["sz"] = json!("0");
        let cloid = order["order"]["cloid"].clone();
        let before = account.positions.remove(&asset);
        let (held, entry) = before.map_or((Decimal::ZERO, price), |p| (p.size, p.entry));
        let after = if buy { held + size } else { held - size };
        let closing = !held.is_zero() && (held > Decimal::ZERO) != buy;
        // The bots never reverse a position with one order.
        assert!(!closing || after.is_zero() || (after > Decimal::ZERO) == (held > Decimal::ZERO));
        let profit = if closing {
            (price - entry) * if buy { -size } else { size }
        } else {
            Decimal::ZERO
        };
        let fee = price * size * FEE;
        account.cash += profit - fee;
        if after.is_zero() {
            // Protection belongs to the position and leaves with it.
            for order in &mut account.orders {
                if order["status"] == "open" && order["order"]["coin"] == coin {
                    order["status"] = json!("canceled");
                }
            }
        } else {
            let entry = if closing {
                entry
            } else {
                (entry * held.abs() + price * size) / after.abs()
            };
            account
                .positions
                .insert(asset, Position { size: after, entry });
        }
        let direction = match (closing, buy) {
            (false, true) => "Open Long",
            (false, false) => "Open Short",
            (true, true) => "Close Short",
            (true, false) => "Close Long",
        };
        account.fills.push(
            json!({"coin": coin, "px": price.to_string(), "sz": size.to_string(),
            "side": if buy { "B" } else { "A" }, "time": now(), "startPosition": held.to_string(),
            "dir": direction, "closedPnl": profit.to_string(), "hash": "0x0", "oid": oid,
            "crossed": true, "fee": fee.to_string(), "tid": tid, "cloid": cloid,
            "feeToken": "USDC"}),
        );
    }

    fn trigger(&mut self, owner: &str, asset: usize) {
        let (coin, mid) = (self.markets[asset].coin, self.markets[asset].mid);
        let reached = |order: &&Value| {
            let price = decimal(&order["triggerPx"]);
            // A stop sells below its price, a target sells above it.
            let below = (order["side"] == "A") == (order["orderType"] == "Stop Market");
            order["coin"] == coin && if below { mid <= price } else { mid >= price }
        };
        let order = self.accounts[owner].open().find(reached);
        if let Some(oid) = order.map(|order| order["oid"].as_u64().unwrap()) {
            self.fill(owner, asset, oid, mid);
        }
    }
}

async fn info(State(venue): State<Venue>, Json(body): Json<Value>) -> Response {
    if *venue.offline.borrow() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let answer = venue.book().info(&body);
    Json(answer).into_response()
}

async fn approve(State(venue): State<Venue>, Json(body): Json<Value>) {
    venue.approve(&text(&body, "account"), &text(&body, "agent"));
}

async fn price(State(venue): State<Venue>, Json(body): Json<Value>) {
    venue.set_price(body["coin"].as_str().unwrap(), decimal(&body["price"]));
}

async fn offline(State(venue): State<Venue>, Json(body): Json<Value>) {
    venue.set_offline(body["offline"].as_bool().unwrap());
}

async fn socket(State(venue): State<Venue>, upgrade: WebSocketUpgrade) -> Response {
    if *venue.offline.borrow() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    upgrade.on_upgrade(|socket| async move {
        venue.book().sockets += 1;
        let _ = converse(&venue, socket).await;
        venue.book().sockets -= 1;
    })
}

async fn converse(venue: &Venue, mut socket: WebSocket) -> Result<(), axum::Error> {
    let mut feeds: Vec<Value> = Vec::new();
    let mut sent_at = now();
    let mut offline = venue.offline.subscribe();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        let mut out = Vec::new();
        tokio::select! {
            _ = offline.wait_for(|offline| *offline) => return Ok(()),
            message = socket.recv() => match message {
                None => return Ok(()),
                Some(message) => {
                    if let Message::Text(text) = message? {
                        let message: Value = serde_json::from_str(&text).unwrap();
                        out.extend(reply(venue, &message, &mut feeds));
                    }
                }
            },
            _ = tick.tick() => {
                out = updates(&venue.book(), &feeds, sent_at);
                sent_at = now();
            }
        }
        for message in out {
            socket
                .send(Message::Text(message.to_string().into()))
                .await?;
        }
    }
}

fn reply(venue: &Venue, message: &Value, feeds: &mut Vec<Value>) -> Option<Value> {
    match message["method"].as_str()? {
        "ping" => Some(json!({"channel": "pong"})),
        "subscribe" => {
            feeds.push(message["subscription"].clone());
            None
        }
        "unsubscribe" => {
            feeds.retain(|feed| *feed != message["subscription"]);
            None
        }
        "post" => {
            let request = &message["request"];
            let payload = &request["payload"];
            let response = match request["type"].as_str()? {
                "info" => json!({"type": "info", "payload": {"type": payload["type"],
                    "data": venue.book().info(payload)}}),
                _ => json!({"type": "action", "payload": venue.book().act(payload.clone())}),
            };
            Some(json!({"channel": "post",
                "data": {"id": message["id"], "response": response}}))
        }
        _ => None,
    }
}

/// Prices, and the candles that closed since the last turn.
fn updates(book: &Book, feeds: &[Value], since: i64) -> Vec<Value> {
    let mut out = Vec::new();
    for feed in feeds {
        let Some(coin) = feed["coin"].as_str() else {
            continue;
        };
        let market = book.market(coin);
        match feed["type"].as_str() {
            Some("l2Book") => out.push(json!({"channel": "l2Book", "data": market.book()})),
            Some("candle") => {
                let interval = feed["interval"].as_str().unwrap();
                let step = step(interval);
                let closed = now() - now().rem_euclid(step);
                if closed > since {
                    let bar = market.candle(closed - step, step, interval, book.signal_at);
                    out.push(json!({"channel": "candle", "data": bar}));
                }
            }
            _ => {}
        }
    }
    out
}
