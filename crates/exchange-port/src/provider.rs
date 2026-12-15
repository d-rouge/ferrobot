use async_trait::async_trait;
use domain::model::{
    Candle, ClientOrderId, Direction, Fill, MarketQuote, OpenOrderSnapshot, Protection, Symbol,
    Timeframe, Timestamp,
};
use domain::Decimal;

use crate::{ExchangeError, ExecutionClient, MarketDataStream};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Market {
    Spot,
    Perpetual,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pair {
    pub symbol: Symbol,
    pub base: String,
    pub quote: String,
    pub max_leverage: u64,
    pub native_protection: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Paper,
    Execution,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Intent {
    Open(Direction),
    Close(Direction),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionReport {
    pub fill: Fill,
    pub quoted_at: Timestamp,
    pub slippage_bps: Decimal,
}

/// Only simulators that never submit venue actions implement this port.
pub trait PaperExecution: ExecutionClient {
    fn market(&self) -> &str;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionDetails {
    pub provider: &'static str,
    pub symbol: Symbol,
    pub account: String,
    pub websocket_connected: bool,
    pub reconnects: u64,
    pub http_fallbacks: u64,
    pub mode: Mode,
}

/// Fraction of notional, not basis points. Negative maker rates are rebates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fees {
    pub maker: Decimal,
    pub taker: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Carry {
    None,
    Funding {
        rate: Decimal,
        interval_seconds: u64,
    },
    Overnight {
        rate: Decimal,
    },
}

/// A session is bound to one pair. Selection must not retarget existing streams.
#[async_trait]
pub trait Provider: MarketDataStream {
    fn details(&self) -> ConnectionDetails;
    fn execution(&self) -> &dyn ExecutionClient;
    async fn pairs(&self, market: Market) -> Result<Vec<Pair>, ExchangeError>;
    async fn select(&mut self, symbol: &Symbol) -> Result<(), ExchangeError>;
    async fn fees(&self) -> Result<Fees, ExchangeError>;
    async fn carry(&self) -> Result<Carry, ExchangeError>;
    async fn quote(&self) -> Result<(MarketQuote, Timestamp), ExchangeError>;
    /// Exactly `depth` contiguous closed bars through `as_of`, oldest first.
    async fn history(
        &self,
        timeframe: Timeframe,
        depth: usize,
        as_of: Timestamp,
    ) -> Result<Vec<Candle>, ExchangeError>;

    /// Direction identifies the position, not the side of the closing order.
    async fn trade(
        &self,
        intent: Intent,
        quantity: Decimal,
        id: ClientOrderId,
    ) -> Result<ExecutionReport, ExchangeError> {
        let details = self.details();
        let spot = details.symbol.product == "spot";
        if quantity <= Decimal::ZERO || id.0.is_empty() {
            return Err(input(
                "positive quantity and a client order id are required",
            ));
        }
        if spot
            && matches!(
                intent,
                Intent::Open(Direction::Short) | Intent::Close(Direction::Short)
            )
        {
            return Err(input("cash spot has no short positions"));
        }
        let side = match intent {
            Intent::Open(side) => side,
            Intent::Close(Direction::Long) => Direction::Short,
            Intent::Close(Direction::Short) => Direction::Long,
        };
        let client = self.execution();
        let closing = matches!(intent, Intent::Close(_));
        if spot
            && closing
            && details.mode == Mode::Paper
            && client.position_size(&details.symbol).await? < quantity
        {
            return Err(input("insufficient paper spot inventory"));
        }
        let (quote, quoted_at) = self.quote().await?;
        let reduce_only = closing && (!spot || details.mode == Mode::Paper);
        let fill = client
            .execute_ioc(&details.symbol, side, &quote, quantity, reduce_only, id)
            .await?;
        let slippage_bps =
            slippage_bps(side, &quote, &fill).map_err(|_| ExchangeError::Ambiguous {
                message: format!(
                    "order {} acknowledged with invalid execution prices; reconcile before retry",
                    fill.order_id
                ),
            })?;
        Ok(ExecutionReport {
            fill,
            quoted_at,
            slippage_bps,
        })
    }

    async fn set_leverage(
        &self,
        requested: Decimal,
        strategy_cap: Decimal,
    ) -> Result<u8, ExchangeError> {
        if requested < Decimal::ONE || requested > strategy_cap || !requested.fract().is_zero() {
            return Err(input("invalid leverage or strategy limit exceeded"));
        }
        let symbol = self.details().symbol;
        let client = self.execution();
        if (symbol.product == "spot" && requested != Decimal::ONE)
            || requested > client.get_instrument_info(&symbol).await?.max_leverage
        {
            return Err(input("market leverage limit exceeded"));
        }
        client.prepare_market(&symbol, requested).await
    }

    /// In placement order: stop loss, take profit. A missing leg stays visible.
    async fn protections(
        &self,
        protection: &Protection,
    ) -> Result<[Option<OpenOrderSnapshot>; 2], ExchangeError> {
        let orders = self.execution().open_orders(&self.details().symbol).await?;
        Ok(protection.client_order_ids.each_ref().map(|id| {
            orders
                .iter()
                .find(|order| order.is_trigger && &order.client_order_id == id)
                .cloned()
        }))
    }
}

fn input(message: &str) -> ExchangeError {
    ExchangeError::MalformedInput {
        message: message.into(),
    }
}

/// Positive values mean adverse execution, negative values price improvement.
pub fn slippage_bps(
    side: Direction,
    quote: &MarketQuote,
    fill: &Fill,
) -> Result<Decimal, ExchangeError> {
    let (reference, sign) = match side {
        Direction::Long => (quote.ask, 10_000),
        Direction::Short => (quote.bid, -10_000),
    };
    if reference <= Decimal::ZERO || fill.price <= Decimal::ZERO {
        return Err(input("slippage requires positive prices"));
    }
    fill.price
        .checked_sub(reference)
        .and_then(|delta| delta.checked_div(reference))
        .and_then(|ratio| ratio.checked_mul(Decimal::from(sign)))
        .ok_or_else(|| input("slippage overflow"))
}
