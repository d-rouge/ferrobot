//! Broker boundary traits.
//!
//! Every adapter implements [`ExecutionClient`] (the order/account surface) and
//! [`MarketDataStream`] (the candle feed). These traits are a superset of the
//! original `ExecutionVenue` interface (`ARCHITECTURE.md` §3): the generic
//! `place_order`/`get_account_state` surface is preserved but expanded into
//! IOC execution, fill lookup, native protection, funding and account-snapshot
//! methods so the safety layer can rely on the same guarantees it has today.

use async_trait::async_trait;
use tokio::sync::mpsc;

use domain::model::{
    AccountSnapshot, AccountState, Candle, ClientOrderFill, ClientOrderId, Direction, Fill,
    FillTotals, FundingCharge, InstrumentInfo, MarketQuote, OpenOrderSnapshot, OrderId, Position,
    Protection, ProtectionLeg, ProtectionOrderIds, ProtectionRequest, ProtectiveFill, Symbol,
    Timeframe, Timestamp,
};
use domain::Decimal;

use crate::{ExchangeError, WriteError};

/// The execution surface every broker adapter must implement.
#[async_trait]
pub trait ExecutionClient: Send + Sync {
    /// Unique broker identifier (e.g. `"hyperliquid"`, `"bybit"`).
    fn broker_name(&self) -> &'static str;

    /// Apply leverage where supported; return the instrument size precision.
    async fn prepare_market(&self, symbol: &Symbol, leverage: Decimal)
        -> Result<u8, ExchangeError>;

    /// Available (usable) balance in the quote currency.
    async fn available_usd(&self) -> Result<Decimal, ExchangeError>;

    /// Current position size for the market (0 when flat).
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError>;

    /// Account-level state (equity, margin, withdrawable, unrealized P&L).
    async fn get_account_state(&self) -> Result<AccountState, ExchangeError>;

    /// All currently open positions.
    async fn get_positions(&self) -> Result<Vec<Position>, ExchangeError>;

    /// Instrument metadata (tick size, step size, max leverage, min order value).
    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError>;

    /// Submit a protected IOC order with a client-generated id; returns the fill.
    /// Every failure after the request may have left the process, including a
    /// server error reply, is [`WriteError::Unknown`].
    #[allow(clippy::too_many_arguments)]
    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError>;

    /// Resolve fills for a known venue order id + client order id.
    async fn order_fills(
        &self,
        order_id: u64,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<FillTotals, ExchangeError>;

    /// Venue-neutral fill lookup by client order id. Returns `None` only when
    /// the venue evidence is strong enough to conclude no fill exists;
    /// ambiguous or truncated evidence must return an error instead.
    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError>;

    /// Resting orders for the account, filtered to the traded market.
    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError>;

    /// Place native stop/target protective orders tied to a trade.
    #[allow(clippy::too_many_arguments)]
    async fn place_protection(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        stop: Decimal,
        target: Decimal,
        size_decimals: u8,
        trade_id: &str,
        client_order_ids: Option<[ClientOrderId; 2]>,
    ) -> Result<Protection, WriteError> {
        let (stop_id, target_id) = client_order_ids
            .map(|[stop, target]| (Some(stop), Some(target)))
            .unwrap_or_default();
        let ids = self
            .place_protection_orders(
                symbol,
                direction,
                quantity,
                ProtectionRequest {
                    stop: ProtectionLeg {
                        price: stop,
                        client_order_id: stop_id,
                    },
                    target: Some(ProtectionLeg {
                        price: target,
                        client_order_id: target_id,
                    }),
                },
                size_decimals,
                trade_id,
            )
            .await?;
        let target = ids.target.ok_or_else(|| {
            WriteError::unknown("protection response omitted the requested target")
        })?;
        Ok(Protection {
            client_order_ids: [ids.stop, target],
        })
    }

    /// Place the mandatory stop and, when requested, a take-profit trigger.
    /// [`WriteError::Refused`] means that no leg can be resting.
    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError>;

    /// Protective fills for the given client order ids.
    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, ExchangeError>;

    /// Real funding debits for the interval, each with its exchange hour.
    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<FundingCharge>, ExchangeError>;

    /// Cancel a specific order by order id.
    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<(), ExchangeError>;

    /// Cancel all orders with the given client order ids (emergency stop).
    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError>;

    /// Cancel every open order (used for emergency stop).
    async fn cancel_all_orders(&self, symbol: Option<&Symbol>) -> Result<(), ExchangeError>;

    /// Account-wide value, margin, notional, unrealized P&L and open positions
    /// for the portfolio guard. `source` distinguishes venue-reported values
    /// from journal-derived values (paper).
    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError>;
}

/// The market-data surface every broker adapter must implement.
#[async_trait]
pub trait MarketDataStream: Send + Sync {
    async fn subscribe_candles(
        &self,
        symbol: &Symbol,
        timeframe: Timeframe,
    ) -> Result<mpsc::Receiver<Candle>, ExchangeError>;
}
