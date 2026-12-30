//! Operational domain model (broker-neutral).
//!
//! These types are the normalized vocabulary shared by the strategy, risk,
//! safety, journal and adapter crates (`ARCHITECTURE.md` §2). They are
//! deliberately free of broker-specific fields so a new exchange is added by
//! implementing one adapter against them.
//!
//! Scalar concepts that carry identical meaning on the wire are reused from
//! [`crate::trace`] instead of being duplicated: [`Direction`], [`Timeframe`],
//! [`MarketId`], [`PriceSource`], [`AccountSource`], [`ExitPriceSource`] and
//! the millisecond timestamp wrapper. Prices and quantities are always
//! [`Decimal`], never `f64`.

use core::fmt;

use rust_decimal::Decimal;

use crate::trace::CandleSnapshot;
pub use crate::trace::{AccountSource, Direction, ExitPriceSource, PriceSource, Timeframe};

/// Milliseconds since the Unix epoch. The unit matches the `trace/v1` wire
/// schema (`TimestampMs`), so the operational model and the wire format agree.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct Timestamp(pub u64);

/// Read-only behavior advertised to execution clients and controller UIs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct RiskContract {
    pub id: &'static str,
    pub instrument: &'static str,
    pub trading_day_timezone: &'static str,
    pub entry_risk: &'static str,
    pub daily_pnl: &'static str,
    pub strategy_evaluation: &'static str,
    pub open_risk_evaluation: &'static str,
    pub intervention: &'static str,
}

pub const PERPETUAL_BOT_RISK: RiskContract = RiskContract {
    id: "perpetual-bot-risk/v1",
    instrument: "perpetual",
    trading_day_timezone: "UTC",
    entry_risk: "min(settled_operating_balance_fraction,daily_limit,daily_remaining)",
    daily_pnl: "equity_change_since_utc_open_net_of_transfers",
    strategy_evaluation: "closed_strategy_candle",
    open_risk_evaluation: "market_and_execution_events_with_configurable_watchdog",
    intervention: "confirmed_native_stop_reduce_or_close",
};

/// A reduce-only execution request bound to an evaluated trade and risk event.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RiskExit {
    pub decision_id: String,
    pub trade_id: String,
    pub market: String,
    pub position_direction: Direction,
    pub decided_at_ms: i64,
    #[serde(with = "rust_decimal::serde::str")]
    pub quantity: Decimal,
}

impl RiskExit {
    pub fn id(&self) -> String {
        format!("{}:risk-exit:{}", self.trade_id, self.decision_id)
    }
}

/// A strategy's request to close a specific open position at a candle close.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StrategyExit {
    pub trade_id: String,
    pub market: String,
    pub position_direction: Direction,
    pub candle_closed_at: Timestamp,
}

impl StrategyExit {
    pub fn closing_direction(&self) -> Direction {
        match self.position_direction {
            Direction::Long => Direction::Short,
            Direction::Short => Direction::Long,
        }
    }

    /// Stable across reevaluation of the same candle for this trade.
    pub fn id(&self) -> String {
        format!(
            "{}:strategy-exit:{}",
            self.trade_id, self.candle_closed_at.0
        )
    }
}

/// A canonical instrument: normalized ticker plus network and product kind.
///
/// Example: `market = "BTC-PERP"`, `network = "testnet"`, `product = "perp"`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Symbol {
    /// Normalized ticker, e.g. `"BTC-PERP"`.
    pub market: String,
    /// Network label, e.g. `"mainnet"` / `"testnet"`.
    pub network: String,
    /// Product kind, e.g. `"perp"`.
    pub product: String,
}

impl Symbol {
    /// Build a canonical symbol from its three parts.
    pub fn new(
        market: impl Into<String>,
        network: impl Into<String>,
        product: impl Into<String>,
    ) -> Self {
        Self {
            market: market.into(),
            network: network.into(),
            product: product.into(),
        }
    }
}

impl From<&str> for Symbol {
    /// Shorthand for the common case of a normalized ticker alone; `network`
    /// and `product` are left empty.
    fn from(market: &str) -> Self {
        Self {
            market: market.to_string(),
            network: String::new(),
            product: String::new(),
        }
    }
}

impl From<String> for Symbol {
    fn from(market: String) -> Self {
        Self {
            market,
            network: String::new(),
            product: String::new(),
        }
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.market)
    }
}

/// Instrument metadata used for precision and sizing (Section 2, precision
/// rules 2–4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstrumentInfo {
    /// Price quantum; prices round to this.
    pub tick_size: Decimal,
    /// Quantity quantum; quantities round **down** to this.
    pub step_size: Decimal,
    /// Number of decimal places for size (venue-provided).
    pub size_decimals: u8,
    /// Minimum order size in base units.
    pub min_order_size: Decimal,
    /// Maximum leverage the venue allows on this instrument.
    pub max_leverage: Decimal,
    /// Minimum order notional in USD, rejected **before** sending.
    pub min_order_value_usd: Decimal,
}

/// A balance in a single currency/asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Balance {
    /// Asset code, e.g. `"USD"`, `"USDC"`, `"ETH"`.
    pub asset: String,
    /// Total balance.
    pub total: Decimal,
    /// Spendable/available balance.
    pub available: Decimal,
}

/// Account-level state (equity, margin, withdrawable, unrealized P&L).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountState {
    pub equity: Decimal,
    pub available_margin: Decimal,
    pub used_margin: Decimal,
    pub withdrawable: Decimal,
    pub unrealized_pnl: Decimal,
    pub open_positions: Vec<Position>,
}

/// An open position on one instrument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    pub symbol: Symbol,
    pub direction: Direction,
    /// Signed-free size (positive magnitude).
    pub quantity: Decimal,
    pub average_entry: Decimal,
    pub mark_price: Decimal,
    pub liquidation_price: Option<Decimal>,
}

/// A client-generated order id, unique per intent and stable across retries.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClientOrderId(pub String);

impl ClientOrderId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

impl fmt::Display for ClientOrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for ClientOrderId {
    fn from(id: &str) -> Self {
        Self(id.to_string())
    }
}

impl From<String> for ClientOrderId {
    fn from(id: String) -> Self {
        Self(id)
    }
}

/// A venue-assigned order id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OrderId(pub u64);

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Order parameters (a generic limit/market order).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOrder {
    pub symbol: Symbol,
    pub direction: Direction,
    pub quantity: Decimal,
    /// `None` for a market order.
    pub price: Option<Decimal>,
    pub reduce_only: bool,
    pub client_order_id: ClientOrderId,
}

/// Acknowledgement of an accepted order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderAck {
    pub order_id: OrderId,
    pub client_order_id: ClientOrderId,
}

/// A single fill (entry, exit or protective).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fill {
    pub order_id: u64,
    pub client_order_id: Option<ClientOrderId>,
    pub price: Decimal,
    pub quantity: Decimal,
    /// `None` until the venue has indexed the fill (an IOC acknowledgement
    /// carries execution details but no fee).
    pub fee: Option<Decimal>,
    /// `None` for entry fills; present for exit/protective fills.
    pub realized_pnl: Option<Decimal>,
}

/// Fill totals aggregated for one venue order id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillTotals {
    pub order_id: u64,
    /// Volume-weighted average fill price.
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
}

/// Fill totals resolved by `client_order_id`, across venue order ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientOrderFill {
    /// Individual trade IDs contributing to this aggregate, when supplied by the venue.
    pub fill_ids: Vec<u64>,
    pub client_order_id: ClientOrderId,
    pub order_ids: Vec<u64>,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
    pub realized_pnl: Option<Decimal>,
    /// Timestamp of the latest execution included in the aggregate, if the
    /// venue reports it.
    pub last_filled_at: Option<Timestamp>,
}

/// A protective (stop/target) fill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectiveFill {
    /// Venue trade id.
    pub tid: u64,
    pub client_order_id: ClientOrderId,
    pub order_id: u64,
    pub price: Decimal,
    pub size: Decimal,
    pub fee: Decimal,
    pub closed_pnl: Decimal,
    pub time: Timestamp,
    pub price_source: ExitPriceSource,
    /// Verified trigger candle for a paper OHLC fill; `None` for an exchange
    /// fill whose trigger candle is not observable.
    pub trigger_candle: Option<CandleSnapshot>,
}

/// Order side (`"B"` buys, `"A"` sells), matching the venue's resting-order
/// representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderSide {
    Buy,
    Sell,
}

impl OrderSide {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Buy => "B",
            Self::Sell => "A",
        }
    }
}

/// A resting order visible to the venue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOrderSnapshot {
    pub client_order_id: ClientOrderId,
    pub order_id: u64,
    /// Canonical instrument ticker.
    pub coin: String,
    pub side: OrderSide,
    pub size: Decimal,
    pub reduce_only: bool,
    pub is_trigger: bool,
    pub trigger_price: Option<Decimal>,
    pub is_position_tpsl: bool,
}

/// Maximum offset accepted when matching a published hourly settlement to its
/// scheduled UTC boundary.
pub const FUNDING_SETTLEMENT_OFFSET_MS: u64 = 5_000;

/// An hourly funding charge. `amount` is signed: positive means the position
/// paid, negative means it received.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FundingCharge {
    /// Actual exchange charge time near the hourly boundary.
    pub charge_time: Timestamp,
    pub amount: Decimal,
}

/// Protection parameters that remain relative to an authoritative entry fill.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FillRelativeProtection {
    /// Signed offset from the fill. An absolute stop has no offset.
    pub stop_offset: Option<Decimal>,
    /// Optional target in multiples of the distance between fill and stop.
    pub target_r_multiple: Option<Decimal>,
}

impl FillRelativeProtection {
    pub fn prices(
        self,
        entry: Decimal,
        approved_stop: Decimal,
        approved_target: Option<Decimal>,
    ) -> (Decimal, Option<Decimal>) {
        let stop = self
            .stop_offset
            .and_then(|offset| entry.checked_add(offset))
            .filter(|price| *price > Decimal::ZERO)
            .unwrap_or(approved_stop);
        let target = approved_target.map(|approved| {
            self.target_r_multiple
                .and_then(|multiple| {
                    entry
                        .checked_sub(stop)
                        .and_then(|distance| distance.checked_mul(multiple))
                        .and_then(|offset| entry.checked_add(offset))
                })
                .filter(|price| {
                    *price > Decimal::ZERO
                        && ((*price > entry && approved > approved_stop)
                            || (*price < entry && approved < approved_stop))
                })
                .unwrap_or(approved)
        });
        (stop, target)
    }
}

/// Account-wide snapshot used by the portfolio guard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSnapshot {
    pub account_value: Decimal,
    pub margin_used: Decimal,
    pub notional: Decimal,
    pub unrealized_pnl: Decimal,
    /// Number of open positions (a count, matching the venue snapshot).
    pub open_positions: u32,
    pub as_of: Timestamp,
    /// Venue-reported vs journal-derived (paper).
    pub source: AccountSource,
}

/// A single book level with executable size.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

/// A validated book quote.
///
/// For an execution quote (`top_of_book_quote`, `Provider::quote`)
/// `bid_size`/`ask_size` are summed across levels within the protection band,
/// never the top-of-book touch (Section 2, precision rule 5). For a risk quote
/// (`risk_book_quote`) they cover the full displayed depth and must not be used
/// to size an order.
///
/// The optional `bid_levels`/`ask_levels` always carry the full displayed
/// depth, best level first, so the risk engine can estimate the cost of
/// closing a position. Any executor walking them (such as the paper model)
/// must apply its own slippage band.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketQuote {
    pub bid: Decimal,
    pub ask: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub bid_levels: Option<Vec<BookLevel>>,
    pub ask_levels: Option<Vec<BookLevel>>,
}

/// Result of placing native stop/target protection for a trade.
///
/// Carries the client order ids (matching the reference `ExchangeProtection`),
/// which the venue uses later to look up protective fills.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Protection {
    pub client_order_ids: [ClientOrderId; 2],
}

/// A protective trigger requested for an open position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectionLeg {
    pub price: Decimal,
    pub client_order_id: Option<ClientOrderId>,
}

/// A mandatory protective stop and an optional resting take-profit order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectionRequest {
    pub stop: ProtectionLeg,
    pub target: Option<ProtectionLeg>,
}

/// Client IDs confirmed for the requested protection legs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectionOrderIds {
    pub stop: ClientOrderId,
    pub target: Option<ClientOrderId>,
}

/// A closed candle, with source observation timestamps preserved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candle {
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    pub open_time: Timestamp,
    pub close_time: Timestamp,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub source: PriceSource,
    pub observed_at: Timestamp,
}

/// Venue time is inclusive: size includes executions through this millisecond.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VenueBoundary {
    pub at_ms: i64,
    pub size: Decimal,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReconciliationFill {
    pub tid: u64,
    pub oid: u64,
    pub at_ms: i64,
    pub signed_size: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
}

/// An atomic pair of snapshots and the intervening history. Funding queries
/// overlap earlier batches so delayed settlements retain their original time.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct VenueHistory {
    pub scope: String,
    pub start: VenueBoundary,
    pub end: VenueBoundary,
    pub received_ms: i64,
    pub fill_pages: u32,
    pub fills: Vec<ReconciliationFill>,
    pub funding_from_ms: i64,
    pub funding_pages: u32,
    pub funding: Vec<FundingCharge>,
}

/// Public transport diagnostics never carry venue messages, URLs or response bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionFailure {
    NotConnected,
    Disconnected,
    Ambiguous,
    Busy,
    Timeout,
    Network,
    Http,
    Venue,
    Malformed,
    Signing,
    Shutdown,
}

/// Whether a session currently receives live venue data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkState {
    /// No live data has been received yet.
    Connecting,
    /// The live feed is up and its data is current.
    Live,
    /// The live feed was up and is now down or stale. Requests that do not
    /// need it may still succeed.
    Degraded,
}

/// Cumulative counters for a single exchange connection session.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionSnapshot {
    pub as_of_ms: i64,
    pub connected: bool,
    pub connects: u64,
    pub disconnects: u64,
    pub reconnects: u64,
    pub requests_sent: u64,
    pub requests_failed: u64,
    pub retries: u64,
    pub http_fallbacks: u64,
    pub throttled: u64,
    pub pending_requests: u64,

    pub last_error: Option<ConnectionFailure>,
    /// Distinct venue messages that the adapter could not recognize.
    #[serde(default)]
    pub unrecognized_errors: u64,
}
