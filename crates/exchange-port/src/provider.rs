use async_trait::async_trait;
use domain::model::{
    Candle, ClientOrderId, ConnectionFailure, Direction, Fill, LinkState, MarketQuote,
    OpenOrderSnapshot, OrderSide, Protection, Symbol, Timeframe, Timestamp,
};
use domain::Decimal;

use crate::{ExchangeError, ExecutionClient, MarketDataStream, WriteError};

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
    pub link: LinkState,
    /// Most recent known failure. It may outlive a recovery, so it explains
    /// `link` only while that is not [`LinkState::Live`].
    pub last_failure: Option<ConnectionFailure>,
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

/// Expected protection coverage for an open position. `quantity` is the full
/// absolute position size, and the trigger prices are the approved levels the
/// venue orders must rest at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionProtection {
    pub direction: Direction,
    pub quantity: Decimal,
    pub stop_trigger: Decimal,
    pub target_trigger: Option<Decimal>,
}

/// Whether a resting trigger order actually covers the requested position
/// protection leg: it must be a reduce-only trigger on the closing side, at
/// the exact expected trigger price, with at least the full position size.
pub fn covers(
    order: &OpenOrderSnapshot,
    position: &PositionProtection,
    trigger_price: Decimal,
) -> bool {
    if !order.is_trigger
        || !order.reduce_only
        || position.quantity <= Decimal::ZERO
        || trigger_price <= Decimal::ZERO
        || order.size <= Decimal::ZERO
        || order.trigger_price != Some(trigger_price)
    {
        return false;
    }
    let expected_side = match position.direction {
        Direction::Long => OrderSide::Sell,
        Direction::Short => OrderSide::Buy,
    };
    order.side == expected_side && order.size >= position.quantity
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
    ) -> Result<ExecutionReport, WriteError> {
        let details = self.details();
        let spot = details.symbol.product == "spot";
        if quantity <= Decimal::ZERO || id.0.is_empty() {
            return Err(refused(
                "positive quantity and a client order id are required",
            ));
        }
        if spot
            && matches!(
                intent,
                Intent::Open(Direction::Short) | Intent::Close(Direction::Short)
            )
        {
            return Err(refused("cash spot has no short positions"));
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
            && client
                .position_size(&details.symbol)
                .await
                .map_err(WriteError::Refused)?
                < quantity
        {
            return Err(refused("insufficient paper spot inventory"));
        }
        let (quote, quoted_at) = self.quote().await.map_err(WriteError::Refused)?;
        let reduce_only = closing && (!spot || details.mode == Mode::Paper);
        let fill = client
            .execute_ioc(&details.symbol, side, &quote, quantity, reduce_only, id)
            .await?;
        if fill.quantity <= Decimal::ZERO || fill.quantity > quantity {
            return Err(WriteError::unknown(format!(
                "order {} acknowledged with an impossible quantity {}; reconcile before retry",
                fill.order_id, fill.quantity
            )));
        }
        let slippage_bps = slippage_bps(side, &quote, &fill).map_err(|_| {
            WriteError::unknown(format!(
                "order {} acknowledged with invalid execution prices; reconcile before retry",
                fill.order_id
            ))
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
    /// An order matches only when it actually covers the position (side,
    /// reduce-only, trigger price and full quantity), not merely by cloid.
    async fn protections(
        &self,
        position: &PositionProtection,
        protection: &Protection,
    ) -> Result<[Option<OpenOrderSnapshot>; 2], ExchangeError> {
        let orders = self.execution().open_orders(&self.details().symbol).await?;
        let [stop_id, target_id] = &protection.client_order_ids;
        let find = |id: &ClientOrderId, trigger: Decimal| {
            orders
                .iter()
                .find(|order| &order.client_order_id == id && covers(order, position, trigger))
                .cloned()
        };
        let stop = find(stop_id, position.stop_trigger);
        let target = position
            .target_trigger
            .and_then(|trigger| find(target_id, trigger));
        Ok([stop, target])
    }
}

fn refused(message: &str) -> WriteError {
    WriteError::Refused(input(message))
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

/// Extra observations for an automatic perpetual paper session. Polling a
/// quote must never block the risk timer. Funding is settled, not predicted.
#[async_trait]
pub trait PaperFeed: Provider {
    fn latest_quote(&self) -> Result<Option<(MarketQuote, Timestamp)>, ExchangeError>;
    async fn settlement(&self) -> Result<(Timestamp, Decimal), ExchangeError>;
    async fn settlement_at(&self, at: Timestamp) -> Result<Decimal, ExchangeError>;
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use domain::model::OpenOrderSnapshot;

    fn order() -> OpenOrderSnapshot {
        OpenOrderSnapshot {
            client_order_id: ClientOrderId::new("0xstop"),
            order_id: 1,
            coin: "BTC".into(),
            side: OrderSide::Sell,
            size: Decimal::from(2),
            reduce_only: true,
            is_trigger: true,
            trigger_price: Some(Decimal::from(90)),
            is_position_tpsl: true,
        }
    }

    fn position() -> PositionProtection {
        PositionProtection {
            direction: Direction::Long,
            quantity: Decimal::from(2),
            stop_trigger: Decimal::from(90),
            target_trigger: Some(Decimal::from(110)),
        }
    }

    #[test]
    fn covers_requires_side_quantity_trigger_and_reduce_only() {
        let position = position();
        let order = order();
        assert!(covers(&order, &position, Decimal::from(90)));

        let mut small = order.clone();
        small.size = Decimal::new(19, 1);
        assert!(!covers(&small, &position, Decimal::from(90)));

        let mut wrong_side = order.clone();
        wrong_side.side = OrderSide::Buy;
        assert!(!covers(&wrong_side, &position, Decimal::from(90)));

        let mut not_reduce_only = order.clone();
        not_reduce_only.reduce_only = false;
        assert!(!covers(&not_reduce_only, &position, Decimal::from(90)));

        let mut not_trigger = order.clone();
        not_trigger.is_trigger = false;
        assert!(!covers(&not_trigger, &position, Decimal::from(90)));

        assert!(!covers(&order, &position, Decimal::from(91)));

        let short = PositionProtection {
            direction: Direction::Short,
            quantity: Decimal::from(2),
            stop_trigger: Decimal::from(110),
            target_trigger: Some(Decimal::from(90)),
        };
        let mut buy = order.clone();
        buy.side = OrderSide::Buy;
        buy.trigger_price = Some(Decimal::from(110));
        assert!(covers(&buy, &short, Decimal::from(110)));
    }
}
