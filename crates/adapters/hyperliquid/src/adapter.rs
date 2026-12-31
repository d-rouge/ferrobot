//! The Hyperliquid execution adapter, implementing the broker contract.
//!
//! Built on [`hypersdk`] for the wire protocol (EIP-712 signing, typed
//! responses) and on [`crate::transport::HyperliquidConnection`] for the
//! WebSocket-first transport. The deterministic parts — protected price
//! rounding, funding mapping, fill aggregation, client-order-id derivation —
//! match the reference `sampleBot` adapter, so parity is preserved.
//!
//! The private key is held process-local via [`secrecy`] and never logged.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use provider::Spot;
pub(crate) use provider::{active_perps, PerpMeta, Rates};

use async_trait::async_trait;
use domain::model::{
    AccountSnapshot, AccountState, BookLevel as DomainBookLevel, Candle, ClientOrderFill,
    ClientOrderId, Direction, Fill, FillTotals, FundingCharge, InstrumentInfo, MarketQuote,
    OpenOrderSnapshot, OrderId, OrderSide, Position, ProtectionOrderIds, ProtectionRequest,
    ProtectiveFill, ReconciliationFill, Symbol, Timeframe, Timestamp, VenueBoundary, VenueHistory,
    FUNDING_SETTLEMENT_OFFSET_MS,
};
use domain::trace::{AccountSource, ExitPriceSource, PriceSource};
use domain::Decimal;
use exchange_port::{
    valid_clock_skew_ms, ExchangeError, ExecutionClient, MarketDataStream, WriteError,
    DEFAULT_MAX_CLOCK_SKEW_MS,
};
use hypersdk::hypercore::types::api::UpdateLeverage;
use hypersdk::hypercore::types::{
    Action, BasicOrder, BatchCancel, BatchCancelCloid, BatchOrder, BookLevel as VenueBookLevel,
    Cancel, CancelByCloid, ClearinghouseState, Fill as VenueFill, Incoming, OkResponse,
    OrderGrouping, OrderRequest, OrderResponseStatus, OrderStatus, OrderTypePlacement, Response,
    Side, Subscription, TimeInForce, TpSl, UserFundingEntry,
};
use hypersdk::hypercore::{AbstractionMode, CandleInterval, Chain, Cloid, PriceTick};
use hypersdk::Address;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::RoundingStrategy;
use secrecy::SecretString;
use serde_json::Value;
use tokio::sync::{mpsc, watch, OnceCell};

use crate::transport::{
    parse_cloid, ConnectionConfig, ConnectionState, Endpoints, HyperliquidConnection,
    SubscriptionLease, TransportError,
};

mod account;
mod candles;
mod execution;
mod history;
mod ledger;
mod market;
mod orders;
mod paging;
mod provider;
mod quotes;

use account::*;
use candles::*;
use history::*;
use market::*;
use orders::*;

/// Readiness of a candle stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarketDataState {
    /// Waiting for the socket / initial snapshot.
    Connecting,
    /// Snapshot and live bars are contiguous.
    Live,
    /// A gap is being filled from `candleSnapshot`.
    GapFilling,
    /// A gap could not be resolved; the stream is closed.
    Degraded(String),
    /// The consumer or the transport closed the stream.
    Closed,
}

/// The Hyperliquid execution + market-data adapter.
pub struct HyperliquidAdapter {
    connection: HyperliquidConnection,
    market: String,
    spot: Option<Spot>,
    paper: Option<Box<dyn exchange_port::PaperExecution>>,
    slippage_bps: f64,
    quote_max_age: Duration,
    max_clock_skew_ms: i64,
    clock_skew_ms: AtomicI64,
    clock_skew_observed: AtomicBool,
    clock_skew_alarm: AtomicBool,
    clock_skew_alarm_count: AtomicU64,
    spec: OnceCell<MarketSpec>,
    identity: OnceCell<()>,
    unified_usdc: OnceCell<usize>,
    recent_carry: Mutex<Option<provider::RecentCarry>>,
}

impl HyperliquidAdapter {
    /// Observe the IOC limit without fetching metadata on the reduce-only path.
    pub fn cached_ioc_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Option<Decimal> {
        self.validate_symbol(symbol).ok()?;
        self.spec
            .get()?
            .ioc_limit_price(direction, quote, self.slippage_bps)
            .ok()
    }

    /// Compute the venue-precision limit used by IOC submission.
    pub async fn ioc_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Result<Decimal, ExchangeError> {
        self.validate_symbol(symbol)?;
        self.resolve_market()
            .await?
            .ioc_limit_price(direction, quote, self.slippage_bps)
    }

    /// Round a protective trigger exactly as order placement does.
    pub async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        self.validate_symbol(symbol)?;
        self.resolve_market()
            .await?
            .protection_trigger(direction, price)
    }

    /// Build an adapter for a native USDC perpetual market.
    ///
    /// Must be called inside a Tokio runtime (the WebSocket supervisor is
    /// spawned on it). The connection is established lazily in the background:
    /// the first operation waits for it and falls back to HTTP if needed.
    pub fn new(
        account_address: impl AsRef<str>,
        agent_secret: SecretString,
        is_testnet: bool,
        market: impl Into<String>,
    ) -> Result<Self, ExchangeError> {
        Self::with_config(
            account_address,
            agent_secret,
            is_testnet,
            market,
            ConnectionConfig::default(),
        )
    }

    /// Build an adapter with an explicit connection policy and endpoints.
    pub fn with_config(
        account_address: impl AsRef<str>,
        agent_secret: SecretString,
        is_testnet: bool,
        market: impl Into<String>,
        config: ConnectionConfig,
    ) -> Result<Self, ExchangeError> {
        let chain = if is_testnet {
            Chain::Testnet
        } else {
            Chain::Mainnet
        };
        let endpoints = Endpoints::for_chain(chain);
        Self::with_endpoints(
            account_address,
            agent_secret,
            chain,
            market,
            endpoints,
            config,
        )
    }

    /// Build an adapter against explicit endpoints (custom node, proxy, tests).
    pub fn with_endpoints(
        account_address: impl AsRef<str>,
        agent_secret: SecretString,
        chain: Chain,
        market: impl Into<String>,
        endpoints: Endpoints,
        config: ConnectionConfig,
    ) -> Result<Self, ExchangeError> {
        let account = parse_address(account_address.as_ref(), "account")?;
        let connection =
            HyperliquidConnection::new(chain, account, &agent_secret, endpoints, config)?;
        Ok(Self::from_connection(connection, market.into(), None))
    }

    /// Build a testnet adapter against another address of the testnet API.
    pub fn testnet_at(
        account_address: impl AsRef<str>,
        agent_secret: SecretString,
        market: impl Into<String>,
        endpoints: Endpoints,
        config: ConnectionConfig,
    ) -> Result<Self, ExchangeError> {
        Self::with_endpoints(
            account_address,
            agent_secret,
            Chain::Testnet,
            market,
            endpoints,
            config,
        )
    }

    fn from_connection(
        connection: HyperliquidConnection,
        market: String,
        paper: Option<Box<dyn exchange_port::PaperExecution>>,
    ) -> Self {
        Self {
            connection,
            market,
            spot: None,
            paper,
            slippage_bps: 2.0,
            quote_max_age: Duration::from_secs(5),
            max_clock_skew_ms: DEFAULT_MAX_CLOCK_SKEW_MS,
            clock_skew_ms: AtomicI64::new(0),
            clock_skew_observed: AtomicBool::new(false),
            clock_skew_alarm: AtomicBool::new(false),
            clock_skew_alarm_count: AtomicU64::new(0),
            spec: OnceCell::new(),
            identity: OnceCell::new(),
            unified_usdc: OnceCell::new(),
            recent_carry: Mutex::new(None),
        }
    }

    /// Access the underlying WebSocket-first transport (health, subscriptions).
    pub fn connection(&self) -> &HyperliquidConnection {
        &self.connection
    }

    /// The market this adapter trades.
    pub fn market(&self) -> &str {
        &self.market
    }

    /// Override the entry slippage band (basis points, default 2).
    /// Non-finite, negative or >= 10,000 bps values are rejected.
    pub fn with_slippage_bps(mut self, slippage_bps: f64) -> Result<Self, ExchangeError> {
        if !slippage_bps.is_finite() || !(0.0..10_000.0).contains(&slippage_bps) {
            return Err(invalid("slippage_bps is outside the accepted range"));
        }
        self.slippage_bps = slippage_bps;
        Ok(self)
    }

    /// The configured entry slippage band in basis points.
    pub fn slippage_bps(&self) -> f64 {
        self.slippage_bps
    }

    /// Override the maximum accepted age of an order-book snapshot. Zero is
    /// rejected so the freshness check cannot be silently disabled.
    pub fn with_quote_max_age(mut self, max_age: Duration) -> Result<Self, ExchangeError> {
        if max_age.is_zero() {
            return Err(invalid("quote_max_age must be positive"));
        }
        self.quote_max_age = max_age;
        Ok(self)
    }

    /// Override the tolerated lead of a venue timestamp ahead of the local
    /// clock. Values outside `0..=MAX_CLOCK_SKEW_LIMIT_MS` are rejected,
    /// matching the risk-policy validation, so the future-timestamp check can
    /// never be silently disabled.
    pub fn with_max_clock_skew_ms(mut self, max_clock_skew_ms: i64) -> Result<Self, ExchangeError> {
        if !valid_clock_skew_ms(max_clock_skew_ms) {
            return Err(invalid("max_clock_skew_ms is outside the accepted range"));
        }
        self.max_clock_skew_ms = max_clock_skew_ms;
        Ok(self)
    }

    /// Reject a symbol that does not identify this adapter's market.
    fn validate_symbol(&self, symbol: &Symbol) -> Result<(), ExchangeError> {
        if let Some(spot) = &self.spot {
            return if *symbol == spot.pair.symbol {
                Ok(())
            } else {
                Err(invalid("expected the selected spot symbol and network"))
            };
        }
        validate_market_symbol(&self.market, self.connection.chain().is_mainnet(), symbol)
    }

    /// Read once what every order needs, before there is one to send.
    pub async fn prepare(&self) -> Result<(), ExchangeError> {
        self.ensure_identity().await?;
        self.resolve_market().await.map(|_| ())
    }

    /// Verify once that the signing key may act for the configured account.
    ///
    /// Reads do not need this; every signed action passes through `submit`.
    async fn ensure_identity(&self) -> Result<(), ExchangeError> {
        self.identity
            .get_or_try_init(|| async {
                self.connection
                    .verify_signer(self.connection.account())
                    .await
                    .map_err(TransportError::into_exchange_error)
            })
            .await
            .map(|_| ())
    }

    /// Resolve the market's asset index, size precision and max leverage.
    ///
    /// Cached until the next explicit market selection.
    async fn resolve_market(&self) -> Result<&MarketSpec, ExchangeError> {
        self.spec
            .get_or_try_init(|| async {
                if let Some(spot) = &self.spot {
                    return Ok(spot.spec);
                }
                self.perp_spec(&self.market).await
            })
            .await
    }
}

fn parse_address(value: &str, label: &str) -> Result<Address, ExchangeError> {
    value
        .parse()
        .map_err(|error| ExchangeError::MalformedInput {
            message: format!("invalid Hyperliquid {label} address `{value}`: {error}"),
        })
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn invalid(message: impl Into<String>) -> ExchangeError {
    ExchangeError::InvalidOrder {
        message: message.into(),
    }
}

fn order_side(side: Side) -> OrderSide {
    match side {
        Side::Bid => OrderSide::Buy,
        Side::Ask => OrderSide::Sell,
    }
}

fn overflow(context: &str) -> ExchangeError {
    ExchangeError::Protocol {
        message: format!("numeric overflow while aggregating {context}"),
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
