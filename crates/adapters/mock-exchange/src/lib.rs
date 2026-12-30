#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! In-memory broker adapter for contract and E2E tests.
//!
//! [`MockExchange`] implements [`ExecutionClient`] and [`MarketDataStream`]
//! against a [`std::sync::Mutex`]-guarded in-memory state, so the shared
//! contract suite can run without network or credentials. It is *not* the
//! paper venue (`ARCHITECTURE.md` §7): it fills at the quoted price and does
//! not model book depth, funding accrual or the exit cursor.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use tokio::sync::mpsc;

use domain::model::{
    AccountSnapshot, AccountState, Balance, Candle, ClientOrderFill, ClientOrderId, Direction,
    Fill, FillTotals, FundingCharge, InstrumentInfo, MarketQuote, OpenOrderSnapshot, OrderId,
    OrderSide, Position, ProtectionOrderIds, ProtectionRequest, ProtectiveFill, Symbol, Timeframe,
    Timestamp,
};
use domain::trace::AccountSource;
use domain::Decimal;

use exchange_port::{ExchangeError, ExecutionClient, MarketDataStream, WriteError};

/// In-memory execution/market-data adapter.
#[derive(Debug)]
pub struct MockExchange {
    state: Mutex<State>,
}

/// Shared mutable state guarded by a `Mutex`.
#[derive(Debug)]
struct State {
    equity: Decimal,
    available_margin: Decimal,
    used_margin: Decimal,
    withdrawable: Decimal,
    unrealized_pnl: Decimal,
    positions: BTreeMap<String, Position>,
    open_orders: BTreeMap<u64, OpenOrderSnapshot>,
    orders_by_client: BTreeMap<String, u64>,
    fills: Vec<Fill>,
    protective_fills: BTreeMap<String, Vec<ProtectiveFill>>,
    funding: BTreeMap<String, Vec<FundingCharge>>,
    instruments: BTreeMap<String, InstrumentInfo>,
    balances: BTreeMap<String, Decimal>,
    subscribers: Vec<mpsc::Sender<Candle>>,
    next_order_id: u64,
    fee_rate: Decimal,
    now: Timestamp,
}

impl Default for MockExchange {
    /// A mock funded with 1000 USD at a 5 bps fee rate and a `BTC-PERP` instrument.
    fn default() -> Self {
        Self::new(Decimal::from(1000), Decimal::new(5, 4))
    }
}

impl MockExchange {
    /// Build a mock with the given quote-currency equity and fee rate, seeded
    /// with a default `BTC-PERP` instrument (tick 0.1, step 0.001, 20x max
    /// leverage, 10 USD min notional).
    pub fn new(equity: Decimal, fee_rate: Decimal) -> Self {
        let mut state = State {
            equity,
            available_margin: equity,
            used_margin: Decimal::ZERO,
            withdrawable: equity,
            unrealized_pnl: Decimal::ZERO,
            positions: BTreeMap::new(),
            open_orders: BTreeMap::new(),
            orders_by_client: BTreeMap::new(),
            fills: Vec::new(),
            protective_fills: BTreeMap::new(),
            funding: BTreeMap::new(),
            instruments: BTreeMap::new(),
            balances: BTreeMap::new(),
            subscribers: Vec::new(),
            next_order_id: 1,
            fee_rate,
            now: Timestamp(1_700_000_000_000),
        };
        state.balances.insert("USD".to_string(), equity);
        state.instruments.insert(
            "BTC-PERP".to_string(),
            InstrumentInfo {
                tick_size: Decimal::new(1, 1),
                step_size: Decimal::new(1, 3),
                size_decimals: 3,
                min_order_size: Decimal::new(1, 3),
                max_leverage: Decimal::from(20),
                min_order_value_usd: Decimal::from(10),
            },
        );
        Self {
            state: Mutex::new(state),
        }
    }

    /// Register instrument metadata for `market`.
    pub fn add_instrument(&self, market: &str, info: InstrumentInfo) {
        let mut state = self.lock();
        state.instruments.insert(market.to_string(), info);
    }

    /// Set a balance in the given asset.
    pub fn set_balance(&self, asset: &str, amount: Decimal) {
        let mut state = self.lock();
        state.balances.insert(asset.to_string(), amount);
    }

    /// Set the venue time reported by account snapshots.
    pub fn set_now(&self, now: Timestamp) {
        self.lock().now = now;
    }

    /// Set the account equity/margin fields.
    pub fn set_equity(&self, equity: Decimal) {
        let mut state = self.lock();
        state.equity = equity;
        state.available_margin = equity;
        state.withdrawable = equity;
    }

    /// Seed an open position.
    pub fn seed_position(&self, position: Position) {
        let mut state = self.lock();
        state
            .positions
            .insert(position.symbol.market.clone(), position);
    }

    /// Record a funding charge for `market`.
    pub fn add_funding(&self, market: &str, charge: FundingCharge) {
        let mut state = self.lock();
        state
            .funding
            .entry(market.to_string())
            .or_default()
            .push(charge);
    }

    /// Record a protective fill for `market`.
    pub fn add_protective_fill(&self, market: &str, fill: ProtectiveFill) {
        let mut state = self.lock();
        state
            .protective_fills
            .entry(market.to_string())
            .or_default()
            .push(fill);
    }

    /// Broadcast a candle to every subscriber.
    pub fn push_candle(&self, candle: Candle) {
        let senders = {
            let state = self.lock();
            state.subscribers.clone()
        };
        for sender in senders {
            let _ = sender.try_send(candle.clone());
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn overflow() -> ExchangeError {
    ExchangeError::MalformedInput {
        message: "decimal arithmetic overflow".to_string(),
    }
}

fn checked<T>(value: Option<T>) -> Result<T, ExchangeError> {
    value.ok_or_else(overflow)
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, ExchangeError> {
    checked(a.checked_add(b))
}

fn sub(a: Decimal, b: Decimal) -> Result<Decimal, ExchangeError> {
    checked(a.checked_sub(b))
}

fn mul(a: Decimal, b: Decimal) -> Result<Decimal, ExchangeError> {
    checked(a.checked_mul(b))
}

fn div(a: Decimal, b: Decimal) -> Result<Decimal, ExchangeError> {
    checked(a.checked_div(b))
}

/// Signed realized P&L of closing `qty` at `price` against `avg`.
fn realized_pnl(
    direction: Direction,
    avg: Decimal,
    price: Decimal,
    qty: Decimal,
) -> Result<Decimal, ExchangeError> {
    let unit = match direction {
        Direction::Long => sub(price, avg)?,
        Direction::Short => sub(avg, price)?,
    };
    mul(unit, qty)
}

/// Apply a fill to the position map, returning the realized P&L of any
/// closing leg (`Some`) or `None` for a pure entry.
fn apply_fill(
    positions: &mut BTreeMap<String, Position>,
    symbol: &Symbol,
    direction: Direction,
    quantity: Decimal,
    price: Decimal,
    reduce_only: bool,
) -> Result<Option<Decimal>, ExchangeError> {
    let key = symbol.market.clone();
    let existing = positions.get(&key).cloned();

    let Some(pos) = existing else {
        if reduce_only {
            // Reducing with no position: nothing to close.
            return Ok(None);
        }
        positions.insert(
            key,
            Position {
                symbol: symbol.clone(),
                direction,
                quantity,
                average_entry: price,
                mark_price: price,
                liquidation_price: None,
            },
        );
        return Ok(None);
    };

    if pos.direction == direction {
        if reduce_only {
            let closed = if quantity >= pos.quantity {
                pos.quantity
            } else {
                quantity
            };
            let pnl = realized_pnl(pos.direction, pos.average_entry, price, closed)?;
            let remaining = sub(pos.quantity, closed)?;
            if remaining <= Decimal::ZERO {
                positions.remove(&key);
            } else {
                let mut updated = pos;
                updated.quantity = remaining;
                updated.mark_price = price;
                positions.insert(key, updated);
            }
            Ok(Some(pnl))
        } else {
            let new_qty = add(pos.quantity, quantity)?;
            let new_avg = div(
                add(mul(pos.quantity, pos.average_entry)?, mul(quantity, price)?)?,
                new_qty,
            )?;
            let mut updated = pos;
            updated.quantity = new_qty;
            updated.average_entry = new_avg;
            updated.mark_price = price;
            positions.insert(key, updated);
            Ok(None)
        }
    } else {
        // Opposite direction: net out the existing position, open any remainder.
        let closed = if quantity >= pos.quantity {
            pos.quantity
        } else {
            quantity
        };
        let pnl = realized_pnl(pos.direction, pos.average_entry, price, closed)?;
        let remaining_old = sub(pos.quantity, closed)?;
        let remaining_new = sub(quantity, closed)?;
        if remaining_old <= Decimal::ZERO {
            positions.remove(&key);
        } else {
            let mut updated = pos;
            updated.quantity = remaining_old;
            updated.mark_price = price;
            positions.insert(key.clone(), updated);
        }
        if remaining_new > Decimal::ZERO {
            positions.insert(
                key,
                Position {
                    symbol: symbol.clone(),
                    direction,
                    quantity: remaining_new,
                    average_entry: price,
                    mark_price: price,
                    liquidation_price: None,
                },
            );
        }
        Ok(Some(pnl))
    }
}

fn total_notional(positions: &[Position]) -> Result<Decimal, ExchangeError> {
    let mut total = Decimal::ZERO;
    for position in positions {
        total = add(total, mul(position.quantity, position.mark_price)?)?;
    }
    Ok(total)
}

impl MockExchange {
    async fn execute_ioc_inner(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, ExchangeError> {
        let price = match direction {
            Direction::Long => quote.ask,
            Direction::Short => quote.bid,
        };

        let mut state = self.lock();
        let fee = mul(quantity, mul(price, state.fee_rate)?)?;
        let order_id = state.next_order_id;
        state.next_order_id = checked(state.next_order_id.checked_add(1))?;

        let realized = apply_fill(
            &mut state.positions,
            symbol,
            direction,
            quantity,
            price,
            reduce_only,
        )?;

        let fill = Fill {
            order_id,
            client_order_id: Some(client_order_id),
            price,
            quantity,
            fee: Some(fee),
            realized_pnl: realized,
        };
        state.fills.push(fill.clone());
        Ok(fill)
    }
}

impl MockExchange {
    async fn place_protection_orders_inner(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        _size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, ExchangeError> {
        let close_side = match direction {
            Direction::Long => OrderSide::Sell,
            Direction::Short => OrderSide::Buy,
        };
        let stop_id = request
            .stop
            .client_order_id
            .unwrap_or_else(|| ClientOrderId::new(format!("{trade_id}-stop")));
        let target = request.target.map(|target| {
            let id = target
                .client_order_id
                .unwrap_or_else(|| ClientOrderId::new(format!("{trade_id}-target")));
            (id, target.price)
        });
        if target.as_ref().is_some_and(|(id, _)| *id == stop_id) {
            return Err(ExchangeError::InvalidOrder {
                message: "protection requires distinct client order ids".to_string(),
            });
        }
        let mut state = self.lock();
        let first_order_id = state.next_order_id;
        state.next_order_id = checked(first_order_id.checked_add(1 + u64::from(target.is_some())))?;
        for (index, (id, price)) in std::iter::once((&stop_id, request.stop.price))
            .chain(target.iter().map(|(id, price)| (id, *price)))
            .enumerate()
        {
            let order_id = first_order_id + index as u64;
            state.open_orders.insert(
                order_id,
                OpenOrderSnapshot {
                    client_order_id: id.clone(),
                    order_id,
                    coin: symbol.market.clone(),
                    side: close_side,
                    size: quantity,
                    reduce_only: true,
                    is_trigger: true,
                    trigger_price: Some(price),
                    is_position_tpsl: true,
                },
            );
            state.orders_by_client.insert(id.0.clone(), order_id);
        }
        Ok(ProtectionOrderIds {
            stop: stop_id,
            target: target.map(|(id, _)| id),
        })
    }
}

#[async_trait]
impl ExecutionClient for MockExchange {
    fn broker_name(&self) -> &'static str {
        "mock-exchange"
    }

    async fn prepare_market(
        &self,
        symbol: &Symbol,
        _leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        let state = self.lock();
        state
            .instruments
            .get(&symbol.market)
            .map(|info| info.size_decimals)
            .ok_or_else(|| ExchangeError::InvalidOrder {
                message: format!("unknown instrument {}", symbol.market),
            })
    }

    async fn available_usd(&self) -> Result<Decimal, ExchangeError> {
        let state = self.lock();
        Ok(state.balances.get("USD").copied().unwrap_or(Decimal::ZERO))
    }

    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        let state = self.lock();
        Ok(state
            .positions
            .get(&symbol.market)
            .map(|p| p.quantity)
            .unwrap_or(Decimal::ZERO))
    }

    async fn get_account_state(&self) -> Result<AccountState, ExchangeError> {
        let state = self.lock();
        Ok(AccountState {
            equity: state.equity,
            available_margin: state.available_margin,
            used_margin: state.used_margin,
            withdrawable: state.withdrawable,
            unrealized_pnl: state.unrealized_pnl,
            open_positions: state.positions.values().cloned().collect(),
        })
    }

    async fn get_positions(&self) -> Result<Vec<Position>, ExchangeError> {
        let state = self.lock();
        Ok(state.positions.values().cloned().collect())
    }

    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        let state = self.lock();
        state
            .instruments
            .get(&symbol.market)
            .cloned()
            .ok_or_else(|| ExchangeError::InvalidOrder {
                message: format!("unknown instrument {}", symbol.market),
            })
    }

    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError> {
        // A simulated failure applies nothing, so it is always a refusal.
        self.execute_ioc_inner(
            symbol,
            direction,
            quote,
            quantity,
            reduce_only,
            client_order_id,
        )
        .await
        .map_err(WriteError::Refused)
    }

    async fn order_fills(
        &self,
        order_id: u64,
        _client_order_id: ClientOrderId,
        _start_time: Timestamp,
    ) -> Result<FillTotals, ExchangeError> {
        let state = self.lock();
        aggregate_fills(
            state.fills.iter().filter(|f| f.order_id == order_id),
            order_id,
        )
    }

    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        _start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError> {
        let state = self.lock();
        let matching: Vec<&Fill> = state
            .fills
            .iter()
            .filter(|f| {
                f.client_order_id
                    .as_ref()
                    .is_some_and(|cid| cid == &client_order_id)
            })
            .collect();
        if matching.is_empty() {
            return Ok(None);
        }

        let mut order_ids = Vec::new();
        let mut total_qty = Decimal::ZERO;
        let mut notional = Decimal::ZERO;
        let mut total_fee = Decimal::ZERO;
        let mut pnl = None;

        for fill in &matching {
            if !order_ids.contains(&fill.order_id) {
                order_ids.push(fill.order_id);
            }
            total_qty = add(total_qty, fill.quantity)?;
            notional = add(notional, mul(fill.price, fill.quantity)?)?;
            total_fee = add(total_fee, fill_fee(fill)?)?;
            if let Some(realized) = fill.realized_pnl {
                pnl = Some(add(pnl.unwrap_or(Decimal::ZERO), realized)?);
            }
        }

        let price = if total_qty > Decimal::ZERO {
            div(notional, total_qty)?
        } else {
            Decimal::ZERO
        };

        Ok(Some(ClientOrderFill {
            fill_ids: Vec::new(),
            client_order_id,
            order_ids,
            price,
            quantity: total_qty,
            fee: total_fee,
            realized_pnl: pnl,
            last_filled_at: None,
        }))
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        let state = self.lock();
        Ok(state
            .open_orders
            .values()
            .filter(|o| o.coin == symbol.market)
            .cloned()
            .collect())
    }

    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        _size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        // A simulated failure applies nothing, so it is always a refusal.
        self.place_protection_orders_inner(
            symbol,
            direction,
            quantity,
            request,
            _size_decimals,
            trade_id,
        )
        .await
        .map_err(WriteError::Refused)
    }

    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, ExchangeError> {
        let state = self.lock();
        Ok(state
            .protective_fills
            .get(&symbol.market)
            .map(|fills| {
                fills
                    .iter()
                    .filter(|f| {
                        f.time.0 >= start_time.0
                            && client_order_ids.iter().any(|cid| cid == &f.client_order_id)
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<FundingCharge>, ExchangeError> {
        let state = self.lock();
        Ok(state
            .funding
            .get(&symbol.market)
            .map(|charges| {
                charges
                    .iter()
                    .filter(|c| c.charge_time.0 >= start_time.0 && c.charge_time.0 <= end_time.0)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn cancel_order(
        &self,
        _symbol: &Symbol,
        order_id: &OrderId,
    ) -> Result<(), ExchangeError> {
        let mut state = self.lock();
        state.open_orders.remove(&order_id.0);
        state.orders_by_client.retain(|_, oid| *oid != order_id.0);
        Ok(())
    }

    async fn cancel_by_client_order_ids(
        &self,
        _symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        let mut state = self.lock();
        for cid in client_order_ids {
            if let Some(order_id) = state.orders_by_client.remove(&cid.0) {
                state.open_orders.remove(&order_id);
            }
        }
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: Option<&Symbol>) -> Result<(), ExchangeError> {
        let mut state = self.lock();
        match symbol {
            Some(symbol) => {
                let market = symbol.market.clone();
                state.open_orders.retain(|_, o| o.coin != market);
                let remaining: Vec<u64> = state.open_orders.values().map(|o| o.order_id).collect();
                state
                    .orders_by_client
                    .retain(|_, oid| remaining.contains(oid));
            }
            None => {
                state.open_orders.clear();
                state.orders_by_client.clear();
            }
        }
        Ok(())
    }

    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        let state = self.lock();
        let positions: Vec<Position> = state.positions.values().cloned().collect();
        let notional = total_notional(&positions)?;
        let open_positions = positions.len() as u32;
        Ok(AccountSnapshot {
            account_value: state.equity,
            margin_used: state.used_margin,
            notional,
            unrealized_pnl: state.unrealized_pnl,
            open_positions,
            as_of: state.now,
            source: AccountSource::Venue,
        })
    }
}

#[async_trait]
impl MarketDataStream for MockExchange {
    async fn subscribe_candles(
        &self,
        _symbol: &Symbol,
        _timeframe: Timeframe,
    ) -> Result<mpsc::Receiver<Candle>, ExchangeError> {
        let (sender, receiver) = mpsc::channel(1024);
        let mut state = self.lock();
        state.subscribers.push(sender);
        Ok(receiver)
    }
}

/// Aggregate a set of fills into [`FillTotals`].
fn fill_fee(fill: &Fill) -> Result<Decimal, ExchangeError> {
    fill.fee.ok_or_else(|| ExchangeError::MalformedInput {
        message: "mock fill is missing its fee".to_string(),
    })
}

fn aggregate_fills<'a>(
    fills: impl Iterator<Item = &'a Fill>,
    order_id: u64,
) -> Result<FillTotals, ExchangeError> {
    let mut quantity = Decimal::ZERO;
    let mut notional = Decimal::ZERO;
    let mut fee = Decimal::ZERO;
    for fill in fills {
        quantity = add(quantity, fill.quantity)?;
        notional = add(notional, mul(fill.price, fill.quantity)?)?;
        fee = add(fee, fill_fee(fill)?)?;
    }
    let price = if quantity > Decimal::ZERO {
        div(notional, quantity)?
    } else {
        Decimal::ZERO
    };
    Ok(FillTotals {
        order_id,
        price,
        quantity,
        fee,
    })
}

/// Convenience: the raw balance in a currency, for tests and E2E.
impl MockExchange {
    pub fn balance(&self, asset: &str) -> Option<Balance> {
        let state = self.lock();
        state.balances.get(asset).map(|available| Balance {
            asset: asset.to_string(),
            total: *available,
            available: *available,
        })
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;
    use exchange_port::contract_tests::{
        run_all_execution_tests, run_execution_contract_with_config, ExecutionContractConfig,
    };

    fn quote(bid: i64, ask: i64) -> MarketQuote {
        MarketQuote {
            bid: Decimal::from(bid),
            ask: Decimal::from(ask),
            bid_size: Decimal::from(1),
            ask_size: Decimal::from(1),
            bid_levels: None,
            ask_levels: None,
        }
    }

    #[tokio::test]
    async fn passes_the_shared_contract_suite() {
        let client = MockExchange::default();
        run_all_execution_tests(&client, Symbol::from("BTC-PERP"))
            .await
            .expect("mock-exchange must pass every contract test");
    }

    #[tokio::test]
    async fn contract_suite_accepts_market_specific_inputs() {
        let client = MockExchange::default();
        let config = ExecutionContractConfig {
            quote: quote(200, 201),
            quantity: Decimal::new(2, 1),
            stop: Decimal::from(180),
            target: Decimal::from(220),
            second_stop: Decimal::from(175),
            second_target: Decimal::from(225),
            expect_position_tpsl: true,
            fill_start: Timestamp(1_700_000_000_000),
        };
        run_execution_contract_with_config(&client, &client, Symbol::from("BTC-PERP"), &config)
            .await
            .expect("custom market inputs should pass the contract suite");
    }

    #[tokio::test]
    async fn contract_suite_rejects_bad_inputs_before_trading() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        let config = ExecutionContractConfig {
            quantity: Decimal::new(1, 3),
            ..ExecutionContractConfig::default()
        };
        assert!(
            run_execution_contract_with_config(&client, &client, symbol.clone(), &config)
                .await
                .is_err()
        );
        assert_eq!(client.position_size(&symbol).await.unwrap(), Decimal::ZERO);
        assert!(client.open_orders(&symbol).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn contract_suite_preserves_existing_orders_on_preflight_failure() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        client
            .place_protection(
                &symbol,
                Direction::Long,
                Decimal::new(1, 1),
                Decimal::from(95),
                Decimal::from(105),
                3,
                "existing",
                None,
            )
            .await
            .unwrap();
        let before = client.open_orders(&symbol).await.unwrap();
        assert!(run_all_execution_tests(&client, symbol.clone())
            .await
            .is_err());
        assert_eq!(client.open_orders(&symbol).await.unwrap(), before);
        assert_eq!(client.position_size(&symbol).await.unwrap(), Decimal::ZERO);
    }

    #[tokio::test]
    async fn contract_suite_enforces_the_requested_protection_flag() {
        let client = MockExchange::default();
        let config = ExecutionContractConfig {
            expect_position_tpsl: false,
            ..ExecutionContractConfig::default()
        };
        let error =
            run_execution_contract_with_config(&client, &client, Symbol::from("BTC-PERP"), &config)
                .await
                .unwrap_err();
        assert!(error.to_string().contains("trigger/TPSL"));
    }

    #[tokio::test]
    async fn ioc_buys_the_ask_and_sells_the_bid() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        let q = quote(100, 101);

        let buy = client
            .execute_ioc(
                &symbol,
                Direction::Long,
                &q,
                Decimal::from(1),
                false,
                ClientOrderId::new("b"),
            )
            .await
            .unwrap();
        assert_eq!(buy.price, Decimal::from(101));

        let sell = client
            .execute_ioc(
                &symbol,
                Direction::Short,
                &q,
                Decimal::from(1),
                true,
                ClientOrderId::new("s"),
            )
            .await
            .unwrap();
        assert_eq!(sell.price, Decimal::from(100));
    }

    #[tokio::test]
    async fn reduce_only_realizes_long_pnl() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        let entry = quote(100, 100);
        let exit = quote(110, 110);

        client
            .execute_ioc(
                &symbol,
                Direction::Long,
                &entry,
                Decimal::from(1),
                false,
                ClientOrderId::new("in"),
            )
            .await
            .unwrap();

        let close = client
            .execute_ioc(
                &symbol,
                Direction::Short,
                &exit,
                Decimal::from(1),
                true,
                ClientOrderId::new("out"),
            )
            .await
            .unwrap();

        assert_eq!(close.realized_pnl, Some(Decimal::from(10)));
        let flat = client.position_size(&symbol).await.unwrap();
        assert_eq!(flat, Decimal::ZERO);
    }

    #[tokio::test]
    async fn market_data_delivers_pushed_candles() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        let mut receiver = client
            .subscribe_candles(&symbol, Timeframe("5m".to_string()))
            .await
            .unwrap();

        let candle = Candle {
            symbol: symbol.clone(),
            timeframe: Timeframe("5m".to_string()),
            open_time: Timestamp(0),
            close_time: Timestamp(1),
            open: Decimal::from(100),
            high: Decimal::from(101),
            low: Decimal::from(99),
            close: Decimal::from(100),
            volume: Decimal::from(1),
            source: domain::trace::PriceSource("mock".to_string()),
            observed_at: Timestamp(1),
        };
        client.push_candle(candle.clone());

        let received = receiver.recv().await.expect("candle must be delivered");
        assert_eq!(received, candle);
    }

    #[tokio::test]
    async fn funding_charges_are_filtered_by_window() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        client.add_funding(
            "BTC-PERP",
            FundingCharge {
                charge_time: Timestamp(100),
                amount: Decimal::new(-1, 2),
            },
        );
        client.add_funding(
            "BTC-PERP",
            FundingCharge {
                charge_time: Timestamp(200),
                amount: Decimal::new(-2, 2),
            },
        );

        let charges = client
            .funding_charges(&symbol, Timestamp(100), Timestamp(150))
            .await
            .unwrap();
        assert_eq!(charges.len(), 1);
        assert_eq!(charges[0].charge_time, Timestamp(100));
    }

    #[tokio::test]
    async fn emergency_stop_clears_every_symbol_when_unscoped() {
        let client = MockExchange::default();
        let symbol = Symbol::from("BTC-PERP");
        client
            .place_protection(
                &symbol,
                Direction::Long,
                Decimal::from(1),
                Decimal::from(95),
                Decimal::from(105),
                3,
                "t",
                None,
            )
            .await
            .unwrap();

        client.cancel_all_orders(None).await.unwrap();
        let orders = client.open_orders(&symbol).await.unwrap();
        assert!(orders.is_empty());
    }
}
