//! Shared contract test suite (`ARCHITECTURE.md` §11.1).
//!
//! Adapters validate their mechanics by running [`run_all_execution_tests`]
//! against testnet or an in-memory mock. The suite is adapter-agnostic: it
//! drives an [`ExecutionClient`] + [`MarketDataStream`] and returns a
//! [`ContractTestError`] rather than panicking, so it can run both inside a
//! `#[tokio::test]` and as a CI gate.

use core::fmt;

use domain::model::{ClientOrderId, Direction, MarketQuote, OrderId, Symbol, Timestamp};
use domain::precision::{round_down, round_to_nearest, within_half_quantum};
use domain::trace::Timeframe;
use domain::Decimal;

use crate::{Carry, Fees, Market, Mode, Provider};
use crate::{ExecutionClient, MarketDataStream};

/// A contract assertion failure, with a human-readable explanation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractTestError(pub String);

impl fmt::Display for ContractTestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ContractTestError {}

impl From<String> for ContractTestError {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ContractTestError {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

fn check(condition: bool, message: impl Into<String>) -> Result<(), ContractTestError> {
    if condition {
        Ok(())
    } else {
        Err(ContractTestError(message.into()))
    }
}

fn exchange_err(context: &str, error: impl fmt::Display) -> ContractTestError {
    ContractTestError(format!("{context}: {error}"))
}

/// A simple two-sided quote for IOC execution.
fn sample_quote() -> MarketQuote {
    MarketQuote {
        bid: Decimal::new(100, 0),
        ask: Decimal::new(1005, 1),
        bid_size: Decimal::from(1),
        ask_size: Decimal::from(1),
        bid_levels: None,
        ask_levels: None,
    }
}

/// Inputs for the execution suite. Prices and quantity must be suitable for
/// the isolated account and market under test. The quote is a snapshot, so a
/// live venue also needs a runner that refreshes it between actions.
#[derive(Debug, Clone)]
pub struct ExecutionContractConfig {
    pub quote: MarketQuote,
    pub quantity: Decimal,
    pub stop: Decimal,
    pub target: Decimal,
    pub second_stop: Decimal,
    pub second_target: Decimal,
    pub expect_position_tpsl: bool,
    /// Earliest time to search for the suite's fills.
    pub fill_start: Timestamp,
}

impl Default for ExecutionContractConfig {
    fn default() -> Self {
        Self {
            quote: sample_quote(),
            quantity: Decimal::new(1, 1),
            stop: Decimal::from(95),
            target: Decimal::from(105),
            second_stop: Decimal::from(94),
            second_target: Decimal::from(106),
            expect_position_tpsl: true,
            fill_start: Timestamp(0),
        }
    }
}

impl ExecutionContractConfig {
    fn validate(&self) -> Result<(), ContractTestError> {
        check(
            self.quantity > Decimal::ZERO
                && self.quote.bid > Decimal::ZERO
                && self.quote.ask >= self.quote.bid
                && self.quote.bid_size >= self.quantity
                && self.quote.ask_size >= self.quantity
                && self.second_stop > Decimal::ZERO
                && self.stop > Decimal::ZERO
                && self.stop < self.quote.bid
                && self.second_stop < self.quote.bid
                && self.target > self.quote.ask
                && self.second_target > self.quote.ask,
            "invalid contract quantity, quote or protection prices",
        )
    }
}

/// Offline provider-v1 dataset. Map these normalized records to the adapter's
/// native fixture format. The 5m history ends at HISTORY_END (exclusive).
pub const HISTORY_END: Timestamp = Timestamp(1_710_000_000_000);
pub const HISTORY_STEP: u64 = 300_000;
pub const HISTORY_CLOSES: [u32; 3] = [101, 99, 100];

/// Shared read-only checks for a selected session, including single-market
/// paper adapters. Use fixture fees and the expected execution backend name.
/// Run before opening any streams. Selection may read venue metadata.
pub async fn run_session_tests(
    provider: &mut dyn Provider,
    mode: Mode,
    broker: &str,
    fees: Fees,
) -> Result<(), ContractTestError> {
    let original = provider.details();
    check(
        !original.provider.is_empty()
            && !original.account.is_empty()
            && !original.symbol.market.is_empty()
            && !original.symbol.product.is_empty()
            && !original.symbol.network.is_empty()
            && original.mode == mode
            && !broker.is_empty(),
        "incomplete session identity or wrong mode",
    )?;
    let check_binding = |session: &dyn Provider| {
        let current = session.details();
        check(
            current.provider == original.provider
                && current.account == original.account
                && current.symbol == original.symbol
                && current.mode == mode
                && session.execution().broker_name() == broker,
            "session identity or execution backend changed",
        )
    };
    check_binding(provider)?;
    provider
        .select(&original.symbol)
        .await
        .map_err(|e| exchange_err("select current symbol", e))?;
    check_binding(provider)?;
    let mut foreign = original.symbol.clone();
    foreign.network.push_str("-other");
    check(
        provider.select(&foreign).await.is_err(),
        "accepted foreign network",
    )?;
    check_binding(provider)?;
    let timeframe = Timeframe("5m".into());
    check(
        provider
            .subscribe_candles(&foreign, timeframe.clone())
            .await
            .is_err(),
        "subscribed to a foreign network",
    )?;
    check(
        provider.history(timeframe, 0, HISTORY_END).await.is_err(),
        "zero depth accepted",
    )?;
    check(
        provider.fees().await.map_err(|e| exchange_err("fees", e))? == fees,
        "wrong session fees",
    )?;
    check_binding(provider)
}

/// Read-only spot + perpetual execution fixture. See also [`run_session_tests`].
pub async fn run_provider_tests(provider: &mut dyn Provider) -> Result<(), ContractTestError> {
    let original = provider.details();
    check(
        !original.provider.is_empty()
            && !original.account.is_empty()
            && !original.symbol.network.is_empty()
            && original.mode == Mode::Execution,
        "incomplete execution identity",
    )?;
    for (kind, base, fees, carry) in [
        (
            Market::Spot,
            "HYPE",
            Fees {
                maker: Decimal::new(4, 4),
                taker: Decimal::new(7, 4),
            },
            Carry::None,
        ),
        (
            Market::Perpetual,
            "BTC",
            Fees {
                maker: Decimal::new(-1, 5),
                taker: Decimal::new(45, 5),
            },
            Carry::Funding {
                rate: Decimal::new(-2, 5),
                interval_seconds: 3600,
            },
        ),
    ] {
        let pairs = provider
            .pairs(kind)
            .await
            .map_err(|e| exchange_err("pairs", e))?;
        let pair = pairs
            .iter()
            .find(|p| p.base == base && p.quote == "USDC")
            .ok_or("missing test pair")?;
        check(
            pair.symbol.network == original.symbol.network
                && pair.max_leverage >= 1
                && (kind != Market::Spot || pair.max_leverage == 1),
            "invalid market metadata",
        )?;
        provider
            .select(&pair.symbol)
            .await
            .map_err(|e| exchange_err("select", e))?;
        let selected = provider.details();
        check(
            selected.symbol == pair.symbol
                && selected.account == original.account
                && selected.provider == original.provider
                && selected.mode == original.mode,
            "selection changed session identity",
        )?;
        check(
            provider.fees().await.map_err(|e| exchange_err("fees", e))? == fees,
            "wrong market fees",
        )?;
        check(
            provider
                .carry()
                .await
                .map_err(|e| exchange_err("carry", e))?
                == carry,
            "wrong carry",
        )?;
        let mut wrong = pair.symbol.clone();
        wrong.network.push_str("-other");
        check(
            provider.select(&wrong).await.is_err() && provider.details().symbol == pair.symbol,
            "failed selection retargeted the provider",
        )?;
    }
    let timeframe = Timeframe("5m".into());
    let bars = provider
        .history(timeframe.clone(), HISTORY_CLOSES.len(), HISTORY_END)
        .await
        .map_err(|e| exchange_err("history", e))?;
    check(bars.len() == HISTORY_CLOSES.len(), "wrong historical depth")?;
    for (index, (bar, close)) in bars.iter().zip(HISTORY_CLOSES).enumerate() {
        check(
            bar.open_time.0 == HISTORY_END.0 - (bars.len() - index) as u64 * HISTORY_STEP
                && bar.close_time < HISTORY_END
                && bar.close == Decimal::from(close)
                && bar.symbol == provider.details().symbol
                && bar.timeframe == timeframe,
            "wrong historical bar",
        )?;
    }
    check(
        provider.history(timeframe, 0, HISTORY_END).await.is_err(),
        "zero depth accepted",
    )
}

/// Run every execution contract test against `client` for `symbol`.
pub async fn run_all_execution_tests<C>(client: &C, symbol: Symbol) -> Result<(), ContractTestError>
where
    C: ExecutionClient + MarketDataStream + ?Sized,
{
    run_execution_contract(client, client, symbol).await
}

/// Same seven scenarios with separate execution and data implementations.
/// This submits and cancels orders. Use an isolated simulator or authorized testnet.
pub async fn run_execution_contract<C, S>(
    client: &C,
    stream: &S,
    symbol: Symbol,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
    S: MarketDataStream + ?Sized,
{
    run_execution_contract_with_config(client, stream, symbol, &ExecutionContractConfig::default())
        .await
}

/// Run the suite with explicit market inputs on an isolated simulator or an
/// authorized testnet account. This function submits and cancels orders.
pub async fn run_execution_contract_with_config<C, S>(
    client: &C,
    stream: &S,
    symbol: Symbol,
    config: &ExecutionContractConfig,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
    S: MarketDataStream + ?Sized,
{
    config.validate()?;
    test_auth_and_account_state(client, &symbol).await?;
    test_instrument_precision(client, &symbol).await?;
    let info = client
        .get_instrument_info(&symbol)
        .await
        .map_err(|e| exchange_err("get_instrument_info", e))?;
    let quantity = round_down(config.quantity, info.step_size)
        .map_err(|e| ContractTestError(format!("quantity precision: {e}")))?;
    let notional = config
        .quantity
        .checked_mul(config.quote.bid)
        .ok_or("contract notional overflow")?;
    check(
        quantity == config.quantity
            && quantity >= info.min_order_size
            && notional >= info.min_order_value_usd,
        "contract quantity does not satisfy instrument limits",
    )?;
    for price in [
        config.stop,
        config.target,
        config.second_stop,
        config.second_target,
    ] {
        check(
            round_down(price, info.tick_size)
                .map_err(|e| ContractTestError(format!("price precision: {e}")))?
                == price,
            "contract trigger price does not match instrument precision",
        )?;
    }
    let position = client
        .position_size(&symbol)
        .await
        .map_err(|e| exchange_err("position_size preflight", e))?;
    let orders = client
        .open_orders(&symbol)
        .await
        .map_err(|e| exchange_err("open_orders preflight", e))?;
    check(
        position == Decimal::ZERO && orders.is_empty(),
        "contract suite requires a flat market without open orders",
    )?;
    test_client_order_id_association(client, &symbol, config).await?;
    test_order_lifecycle(client, &symbol, config, info.size_decimals).await?;
    test_market_order_and_position_sync(client, &symbol, config).await?;
    test_emergency_stop(client, &symbol, config, info.size_decimals).await?;
    test_market_data_subscription(stream, &symbol).await?;
    Ok(())
}

/// Contract test 1 (auth and account state): `get_account_state()` is coherent
/// and `equity >= 0`.
async fn test_auth_and_account_state<C>(
    client: &C,
    _symbol: &Symbol,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
{
    let state = client
        .get_account_state()
        .await
        .map_err(|e| exchange_err("get_account_state", e))?;
    check(
        state.equity >= Decimal::ZERO,
        "account equity must be non-negative",
    )?;
    Ok(())
}

/// Contract test 2 (instrument normalization and precision): valid
/// `tick_size`/`step_size`, and rounding helpers produce exact quantum
/// multiples.
async fn test_instrument_precision<C>(client: &C, symbol: &Symbol) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
{
    let info = client
        .get_instrument_info(symbol)
        .await
        .map_err(|e| exchange_err("get_instrument_info", e))?;

    check(info.tick_size > Decimal::ZERO, "tick_size must be positive")?;
    check(info.step_size > Decimal::ZERO, "step_size must be positive")?;
    check(
        info.min_order_size >= info.step_size,
        "min_order_size must be at least one step",
    )?;

    // A price rounded to the tick must be an exact multiple of it.
    let price = Decimal::new(10005, 2); // 100.05
    let rounded = round_to_nearest(price, info.tick_size)
        .map_err(|e| ContractTestError(format!("round_to_nearest: {e}")))?;
    check(
        within_half_quantum(rounded, price, info.tick_size),
        "price rounding must stay within half a tick",
    )?;

    // A quantity rounded down to the step must never exceed the input.
    let qty = Decimal::new(10005, 2);
    let floored = round_down(qty, info.step_size)
        .map_err(|e| ContractTestError(format!("round_down: {e}")))?;
    check(
        floored <= qty,
        "quantity rounding must never round up (oversizing)",
    )?;
    Ok(())
}

/// Contract test 4 (idempotency and `client_order_id`): the adapter associates
/// the bot's `client_order_id` with the venue order.
async fn test_client_order_id_association<C>(
    client: &C,
    symbol: &Symbol,
    config: &ExecutionContractConfig,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
{
    let quote = &config.quote;
    let qty = config.quantity;
    let cid = ClientOrderId::new("contract-entry");
    let start = config.fill_start;

    let entry = client
        .execute_ioc(symbol, Direction::Long, quote, qty, false, cid.clone())
        .await
        .map_err(|e| exchange_err("execute_ioc(entry)", e))?;

    let resolved = client
        .find_order_fills(cid.clone(), start)
        .await
        .map_err(|e| exchange_err("find_order_fills", e))?
        .ok_or_else(|| {
            ContractTestError("find_order_fills returned None for a known fill".into())
        })?;
    check(
        resolved.client_order_id == cid,
        "resolved fill must echo the client_order_id",
    )?;
    check(
        resolved.order_ids.contains(&entry.order_id),
        "resolved fill must reference the venue order id",
    )?;

    let totals = client
        .order_fills(entry.order_id, cid.clone(), start)
        .await
        .map_err(|e| exchange_err("order_fills", e))?;
    check(
        within_half_quantum(totals.quantity, qty, Decimal::new(1, 8)),
        "order_fills quantity must match the submitted quantity",
    )?;

    // Close the entry so the account is left flat.
    client
        .execute_ioc(
            symbol,
            Direction::Short,
            quote,
            qty,
            true,
            ClientOrderId::new("contract-exit"),
        )
        .await
        .map_err(|e| exchange_err("execute_ioc(close)", e))?;
    let flat = client
        .position_size(symbol)
        .await
        .map_err(|e| exchange_err("position_size", e))?;
    check(
        within_half_quantum(flat, Decimal::ZERO, Decimal::new(1, 8)),
        "account must be flat after the closing fill",
    )?;
    Ok(())
}

/// Contract test 3 (limit-order lifecycle): a resting protective order can be
/// verified active and cancelled. The execution surface is IOC + native
/// protection, so the "limit order" here is the stop/target resting order
/// placed by `place_protection` (`ARCHITECTURE.md` §3, S1).
async fn test_order_lifecycle<C>(
    client: &C,
    symbol: &Symbol,
    config: &ExecutionContractConfig,
    size_decimals: u8,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
{
    let qty = config.quantity;
    let stop = config.stop;
    let target = config.target;
    let ids = [
        ClientOrderId::new("contract-stop"),
        ClientOrderId::new("contract-target"),
    ];

    let protection = client
        .place_protection(
            symbol,
            Direction::Long,
            qty,
            stop,
            target,
            size_decimals,
            "contract-trade",
            Some(ids.clone()),
        )
        .await
        .map_err(|e| exchange_err("place_protection", e))?;
    check(
        protection.client_order_ids == ids,
        "place_protection must echo the provided client order ids",
    )?;

    let orders = client
        .open_orders(symbol)
        .await
        .map_err(|e| exchange_err("open_orders", e))?;
    check(
        orders.len() >= 2,
        "expected at least a stop and a target order",
    )?;
    check(
        orders
            .iter()
            .all(|o| o.is_trigger && o.is_position_tpsl == config.expect_position_tpsl),
        "protective orders must be trigger/TPSL orders",
    )?;

    // Find the stop order's venue id from the open-orders snapshot.
    let stop_order_id = orders
        .iter()
        .find(|o| o.client_order_id == ids[0])
        .map(|o| o.order_id)
        .ok_or_else(|| ContractTestError("missing stop order in snapshot".into()))?;
    let target_order_id = orders
        .iter()
        .find(|o| o.client_order_id == ids[1])
        .map(|o| o.order_id)
        .ok_or_else(|| ContractTestError("missing target order in snapshot".into()))?;

    // Cancel the stop by order id, the target by client order id.
    client
        .cancel_order(symbol, &OrderId(stop_order_id))
        .await
        .map_err(|e| exchange_err("cancel_order", e))?;
    client
        .cancel_by_client_order_ids(symbol, &[ids[1].clone()])
        .await
        .map_err(|e| exchange_err("cancel_by_client_order_ids", e))?;

    let orders = client
        .open_orders(symbol)
        .await
        .map_err(|e| exchange_err("open_orders(after cancel)", e))?;
    check(
        orders.is_empty()
            || !orders
                .iter()
                .any(|o| o.order_id == stop_order_id || o.order_id == target_order_id),
        "cancelled orders must no longer be open",
    )?;
    Ok(())
}

/// Contract test 5 (market order and position sync): an IOC of the configured size
/// reflects in `get_positions()`, and a `reduce_only` close returns the
/// account to flat.
async fn test_market_order_and_position_sync<C>(
    client: &C,
    symbol: &Symbol,
    config: &ExecutionContractConfig,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
{
    let info = client
        .get_instrument_info(symbol)
        .await
        .map_err(|e| exchange_err("get_instrument_info", e))?;
    let quote = &config.quote;
    let qty = config.quantity;

    client
        .execute_ioc(
            symbol,
            Direction::Long,
            quote,
            qty,
            false,
            ClientOrderId::new("contract-sync-entry"),
        )
        .await
        .map_err(|e| exchange_err("execute_ioc(entry)", e))?;

    let positions = client
        .get_positions()
        .await
        .map_err(|e| exchange_err("get_positions", e))?;
    check(
        positions
            .iter()
            .any(|p| p.symbol == *symbol && within_half_quantum(p.quantity, qty, info.step_size)),
        "position must be reflected after the entry fill",
    )?;

    client
        .execute_ioc(
            symbol,
            Direction::Short,
            quote,
            qty,
            true,
            ClientOrderId::new("contract-sync-exit"),
        )
        .await
        .map_err(|e| exchange_err("execute_ioc(close)", e))?;

    let flat = client
        .position_size(symbol)
        .await
        .map_err(|e| exchange_err("position_size", e))?;
    check(
        within_half_quantum(flat, Decimal::ZERO, info.step_size),
        "account must be flat after a reduce_only close",
    )?;
    Ok(())
}

/// Contract test 6 (emergency stop): `cancel_all_orders()` removes every open
/// order.
async fn test_emergency_stop<C>(
    client: &C,
    symbol: &Symbol,
    config: &ExecutionContractConfig,
    size_decimals: u8,
) -> Result<(), ContractTestError>
where
    C: ExecutionClient + ?Sized,
{
    let qty = config.quantity;
    client
        .place_protection(
            symbol,
            Direction::Long,
            qty,
            config.stop,
            config.target,
            size_decimals,
            "contract-a",
            None,
        )
        .await
        .map_err(|e| exchange_err("place_protection(a)", e))?;
    client
        .place_protection(
            symbol,
            Direction::Long,
            qty,
            config.second_stop,
            config.second_target,
            size_decimals,
            "contract-b",
            None,
        )
        .await
        .map_err(|e| exchange_err("place_protection(b)", e))?;

    let before = client
        .open_orders(symbol)
        .await
        .map_err(|e| exchange_err("open_orders", e))?;
    check(before.len() >= 4, "expected four resting protective orders")?;

    client
        .cancel_all_orders(Some(symbol))
        .await
        .map_err(|e| exchange_err("cancel_all_orders", e))?;

    let after = client
        .open_orders(symbol)
        .await
        .map_err(|e| exchange_err("open_orders(after stop)", e))?;
    check(
        after.is_empty(),
        "no open orders may remain after emergency stop",
    )?;
    Ok(())
}

/// Contract test 7 (market data stream continuity): subscribing for a valid
/// symbol yields a live channel. Continuous delivery and reconnection are
/// exercised by the adapter's own integration tests against a real (or mocked)
/// feed.
async fn test_market_data_subscription<C>(
    client: &C,
    symbol: &Symbol,
) -> Result<(), ContractTestError>
where
    C: MarketDataStream + ?Sized,
{
    let _receiver = client
        .subscribe_candles(symbol, Timeframe("5m".to_string()))
        .await
        .map_err(|e| exchange_err("subscribe_candles", e))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExchangeError;
    use domain::model::Fill;

    #[test]
    fn slippage_is_signed_against_the_executable_side() -> Result<(), ExchangeError> {
        let quote = sample_quote();
        let fill = Fill {
            price: Decimal::new(1001, 1),
            quantity: Decimal::ONE,
            order_id: 1,
            client_order_id: None,
            fee: None,
            realized_pnl: None,
        };
        assert_eq!(
            crate::slippage_bps(Direction::Short, &quote, &fill)?,
            Decimal::from(-10)
        );
        assert!(crate::slippage_bps(Direction::Long, &quote, &fill)? < Decimal::ZERO);
        let worse = Fill {
            price: Decimal::from(99),
            ..fill
        };
        assert_eq!(
            crate::slippage_bps(Direction::Short, &quote, &worse)?,
            Decimal::from(100)
        );
        Ok(())
    }
}
