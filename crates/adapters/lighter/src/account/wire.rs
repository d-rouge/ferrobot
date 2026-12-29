use super::*;
use crate::positive;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;
use std::collections::BTreeSet;

// Explicitly stop and rebuild from fresh snapshots instead of silently
// evicting trade IDs and double counting redelivered executions.
const RECORD_LIMIT: usize = 16_384;

pub(super) enum Action {
    Subscribe,
    Pong,
    Data,
}

pub(super) struct State {
    account: u64,
    market: u32,
    connected: bool,
    snapshots: BTreeSet<String>,
    data: AccountView,
}

fn field<T: DeserializeOwned>(frame: &mut Value, key: &str) -> Result<T, Error> {
    let value = frame
        .get_mut(key)
        .ok_or_else(|| protocol("missing account payload"))?
        .take();
    serde_json::from_value(value).map_err(|_| protocol("invalid account payload"))
}
fn decimal(raw: &str) -> Result<Decimal, Error> {
    Decimal::from_str_exact(raw).map_err(|_| protocol("invalid account decimal"))
}
fn amount(raw: &str) -> Result<Decimal, Error> {
    let n = decimal(raw)?;
    if n < Decimal::ZERO {
        return Err(protocol("negative account quantity"));
    }
    Ok(n)
}

impl State {
    pub(super) fn new(account: u64, market: u32, symbol: Symbol, generation: u64) -> Self {
        Self {
            account,
            market,
            connected: false,
            snapshots: BTreeSet::new(),
            data: AccountView {
                account_index: account,
                market_id: market,
                generation,
                history: None,
                symbol,
                stats: Stats {
                    portfolio_value: Decimal::ZERO,
                    available_balance: Decimal::ZERO,
                    collateral: Decimal::ZERO,
                },
                assets: BTreeMap::new(),
                position: None,
                orders: BTreeMap::new(),
                fills: BTreeMap::new(),
            },
        }
    }
    pub(super) fn ready(&self) -> bool {
        self.snapshots.len() == CHANNELS.len()
    }
    pub(super) fn view(&self) -> Option<&AccountView> {
        self.ready().then_some(&self.data)
    }

    // The caller discards the entire state on any error, including mid-batch.
    pub(super) fn apply(&mut self, text: &str) -> Result<Action, Error> {
        let mut frame: Value =
            serde_json::from_str(text).map_err(|_| protocol("invalid account JSON"))?;
        if frame.get("error").is_some_and(|v| !v.is_null()) {
            return Err(denied("Lighter account request rejected"));
        }
        let kind: String = field(&mut frame, "type")?;
        match kind.as_str() {
            "connected" if !self.connected => {
                self.connected = true;
                return Ok(Action::Subscribe);
            }
            "ping" => return Ok(Action::Pong),
            "shutdown" => return Err(transport("account server shutdown")),
            "error" => return Err(denied("Lighter account request rejected")),
            _ => {}
        }
        let (op, channel) = kind
            .split_once('/')
            .ok_or_else(|| protocol("unexpected account event"))?;
        let topic: String = field(&mut frame, "channel")?;
        if !self.connected
            || !CHANNELS.contains(&channel)
            || topic != format!("{channel}:{}", self.account)
            || frame
                .get("account")
                .is_some_and(|v| v.as_u64() != Some(self.account))
        {
            return Err(protocol("wrong account channel"));
        }
        let snapshot = match op {
            "subscribed" if !self.snapshots.contains(channel) => true,
            "update" if self.snapshots.contains(channel) => false,
            _ => return Err(protocol("unexpected account snapshot or update")),
        };
        match channel {
            "user_stats" => {
                let stats: Balances = field(&mut frame, "stats")?;
                self.data.stats = Stats {
                    portfolio_value: decimal(&stats.portfolio_value)?,
                    available_balance: decimal(&stats.available_balance)?,
                    collateral: decimal(&stats.collateral)?,
                };
            }
            "account_all_assets" => {
                let rows: BTreeMap<u32, AssetRow> = field(&mut frame, "assets")?;
                for (id, row) in rows {
                    if id != row.asset_id || row.symbol.is_empty() {
                        return Err(protocol("wrong asset identity"));
                    }
                    self.data.assets.insert(
                        id,
                        Asset {
                            symbol: row.symbol,
                            balance: decimal(&row.balance)?,
                            locked: amount(&row.locked_balance)?,
                        },
                    );
                }
            }
            "account_all_positions" => {
                let rows: BTreeMap<u32, PositionRow> = field(&mut frame, "positions")?;
                for (id, row) in rows {
                    if row.market_id != id {
                        return Err(protocol("wrong position market"));
                    }
                    if id != self.market {
                        continue;
                    }
                    if self.data.symbol.market.strip_suffix("-PERP") != Some(&row.symbol) {
                        return Err(protocol("wrong position symbol"));
                    }
                    let size = amount(&row.position)?;
                    self.data.position = if size.is_zero() {
                        None
                    } else {
                        let signed_size = match row.sign {
                            1 => size,
                            -1 => -size,
                            _ => return Err(protocol("invalid position sign")),
                        };
                        Some(Position {
                            signed_size,
                            average_entry: positive(&row.avg_entry_price)?,
                            unrealized_pnl: decimal(&row.unrealized_pnl)?,
                        })
                    };
                }
            }
            "account_all_orders" => {
                let rows: BTreeMap<u32, Vec<OrderRow>> = field(&mut frame, "orders")?;
                for (id, orders) in rows {
                    for row in orders {
                        if row.market_index != id || row.owner_account_index != self.account {
                            return Err(protocol("wrong order scope"));
                        }
                        if id == self.market {
                            self.order(row)?
                        }
                    }
                }
            }
            "account_all_trades" if snapshot => {
                let rows: Option<Vec<Trade>> = field(&mut frame, "trades")?;
                for row in rows.unwrap_or_default() {
                    self.trade(row)?
                }
            }
            "account_all_trades" => {
                let rows: BTreeMap<u32, Vec<Trade>> = field(&mut frame, "trades")?;
                for (id, trades) in rows {
                    for row in trades {
                        if row.market_id != id {
                            return Err(protocol("wrong fill market"));
                        }
                        self.trade(row)?;
                    }
                }
            }
            _ => return Err(protocol("unsupported account stream")),
        }
        self.check_limit()?;
        if snapshot {
            self.snapshots.insert(channel.into());
        }
        Ok(Action::Data)
    }

    fn check_limit(&self) -> Result<(), Error> {
        if self.data.orders.len() > RECORD_LIMIT
            || self.data.fills.len() > RECORD_LIMIT
            || self.data.assets.len() > RECORD_LIMIT
        {
            return Err(protocol("account cache limit reached"));
        }
        Ok(())
    }

    pub(super) fn inactive(&mut self, row: OrderRow) -> Result<(), Error> {
        if row.market_index != self.market
            || row.owner_account_index != self.account
            || !matches!(
                order_status(&row.status)?,
                Status::Filled | Status::Canceled
            )
        {
            return Err(protocol("unexpected inactive order scope or status"));
        }
        self.order(row)?;
        self.check_limit()
    }
    pub(super) fn execution(&mut self, row: Trade) -> Result<(), Error> {
        if row.market_id != self.market {
            return Err(protocol("unexpected trade scope"));
        }
        self.trade(row)?;
        self.check_limit()
    }
    pub(super) fn finish_history(&mut self, mut history: History) -> Result<(), Error> {
        history
            .unresolved_orders
            .retain(|id| !self.data.orders.contains_key(id));
        if self.data.orders.len() + history.unresolved_orders.len() > RECORD_LIMIT {
            return Err(protocol("too many unresolved orders"));
        }
        self.data.history = Some(history);
        Ok(())
    }

    fn order(&mut self, row: OrderRow) -> Result<(), Error> {
        let status = order_status(&row.status)?;
        let trigger = match row.kind.as_deref() {
            Some(kind @ ("stop-loss" | "take-profit")) => Some(Trigger {
                kind: kind.to_owned(),
                price: amount(
                    row.trigger_price
                        .as_deref()
                        .ok_or_else(|| protocol("missing trigger price"))?,
                )?,
                limit: amount(
                    row.price
                        .as_deref()
                        .ok_or_else(|| protocol("missing order price"))?,
                )?,
                expiry: Timestamp(
                    row.order_expiry
                        .ok_or_else(|| protocol("missing order expiry"))?,
                ),
                waiting_for_mark: row.trigger_status.as_deref() == Some("mark-price")
                    && row.time_in_force.as_deref() == Some("immediate-or-cancel")
                    && row.trigger_time == Some(0),
            }),
            _ => None,
        };
        let order = Order {
            trigger,
            id: row.order_index,
            client_index: row.client_order_index.filter(|n| *n != 0),
            side: if row.is_ask {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            },
            reduce_only: row.reduce_only,
            status,
            remaining: amount(&row.remaining_base_amount)?,
            filled: amount(&row.filled_base_amount)?,
            updated_at: Timestamp(row.updated_at),
        };
        if order.updated_at.0 == 0
            || (status == Status::Filled && (!order.remaining.is_zero() || order.filled.is_zero()))
        {
            return Err(protocol("inconsistent order state"));
        }
        if let Some(old) = self.data.orders.get(&order.id) {
            if old.updated_at > order.updated_at || old == &order {
                return Ok(());
            }
            if !old.status.active()
                || old.side != order.side
                || old.client_index != order.client_index
                || old.filled > order.filled
                || (old.status == Status::Open && status == Status::Pending)
            {
                return Err(protocol("inconsistent order transition"));
            }
        }
        if let Some(history) = &mut self.data.history {
            history.unresolved_orders.remove(&order.id);
        }
        self.data.orders.insert(order.id, order);
        Ok(())
    }

    fn trade(&mut self, row: Trade) -> Result<(), Error> {
        if row.market_id != self.market {
            return Ok(());
        }
        let (order_id, side) = match (
            row.ask_account_id == self.account,
            row.bid_account_id == self.account,
        ) {
            (true, false) => (row.ask_id, OrderSide::Sell),
            (false, true) => (row.bid_id, OrderSide::Buy),
            _ => return Err(protocol("ambiguous fill ownership")),
        };
        let rate = row.is_maker_ask.and_then(|ask| {
            if ask == (side == OrderSide::Sell) {
                row.maker_fee
            } else {
                row.taker_fee
            }
        });
        let fee = match (rate, row.usd_amount.as_deref()) {
            (Some(0), _) => Some(Decimal::ZERO),
            (Some(rate), Some(usd)) => Some(
                positive(usd)?
                    .checked_mul(Decimal::new(i64::from(rate), 6))
                    .ok_or_else(|| protocol("trade fee overflow"))?
                    .round_dp_with_strategy(6, domain::DecimalRounding::MidpointAwayFromZero),
            ),
            _ => None,
        };
        let realized_pnl = match side {
            OrderSide::Buy => row.bid_account_pnl,
            OrderSide::Sell => row.ask_account_pnl,
        }
        .as_deref()
        .map(decimal)
        .transpose()?;
        let mut fill = Fill {
            fee,
            realized_pnl,
            trade_id: row.trade_id,
            order_id,
            side,
            quantity: positive(&row.size)?,
            price: positive(&row.price)?,
            at: Timestamp(row.timestamp),
        };
        if row.timestamp == 0 {
            return Err(protocol("invalid Lighter fill time"));
        }
        if let Some(old) = self.data.fills.get(&fill.trade_id) {
            // REST and WebSocket can supply different subsets of the same evidence.
            let mut merged = old.clone();
            merged.fee = old.fee.or(fill.fee);
            merged.realized_pnl = old.realized_pnl.or(fill.realized_pnl);
            fill.fee = fill.fee.or(old.fee);
            fill.realized_pnl = fill.realized_pnl.or(old.realized_pnl);
            if merged != fill {
                return Err(protocol("conflicting Lighter fill"));
            }
        }
        self.data.fills.insert(fill.trade_id, fill);
        Ok(())
    }
}

#[derive(Deserialize)]
struct Balances {
    portfolio_value: String,
    available_balance: String,
    collateral: String,
}
#[derive(Deserialize)]
struct AssetRow {
    asset_id: u32,
    symbol: String,
    balance: String,
    locked_balance: String,
}
#[derive(Deserialize)]
struct PositionRow {
    market_id: u32,
    symbol: String,
    sign: i8,
    position: String,
    avg_entry_price: String,
    unrealized_pnl: String,
}
#[derive(Deserialize)]
pub(super) struct OrderRow {
    #[serde(rename = "type")]
    kind: Option<String>,
    price: Option<String>,
    trigger_price: Option<String>,
    trigger_status: Option<String>,
    time_in_force: Option<String>,
    trigger_time: Option<u64>,
    order_expiry: Option<u64>,
    market_index: u32,
    owner_account_index: u64,
    order_index: u64,
    client_order_index: Option<u64>,
    is_ask: bool,
    reduce_only: bool,
    status: String,
    remaining_base_amount: String,
    filled_base_amount: String,
    updated_at: u64,
}
#[derive(Deserialize)]
pub(super) struct Trade {
    usd_amount: Option<String>,
    is_maker_ask: Option<bool>,
    maker_fee: Option<u32>,
    taker_fee: Option<u32>,
    ask_account_pnl: Option<String>,
    bid_account_pnl: Option<String>,
    market_id: u32,
    trade_id: u64,
    ask_account_id: u64,
    bid_account_id: u64,
    ask_id: u64,
    bid_id: u64,
    size: String,
    price: String,
    timestamp: u64,
}

fn order_status(status: &str) -> Result<Status, Error> {
    Ok(match status {
        "pending" | "in-progress" => Status::Pending,
        "open" => Status::Open,
        "filled" => Status::Filled,
        s if s == "canceled" || s.starts_with("canceled-") => Status::Canceled,
        _ => return Err(protocol("unknown Lighter order status")),
    })
}
