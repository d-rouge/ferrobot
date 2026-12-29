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
use std::time::Duration;

mod provider;
use provider::Spot;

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
    valid_clock_skew_ms, ExchangeError, ExecutionClient, MarketDataStream,
    DEFAULT_MAX_CLOCK_SKEW_MS,
};
use hypersdk::hypercore::types::api::UpdateLeverage;
use hypersdk::hypercore::types::{
    Action, BasicOrder, BatchCancel, BatchCancelCloid, BatchOrder, BookLevel as VenueBookLevel,
    Cancel, CancelByCloid, ClearinghouseState, Fill as VenueFill, Incoming, OkResponse,
    OrderGrouping, OrderRequest, OrderResponseStatus, OrderStatus, OrderTypePlacement, Response,
    Side, Subscription, TimeInForce, TpSl,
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

/// Resolved venue metadata for the traded market.
#[derive(Debug, Clone, Copy)]
struct MarketSpec {
    asset: usize,
    sz_decimals: u8,
    max_leverage: u64,
    tick_size: Decimal,
    step_size: Decimal,
    table: PriceTick,
}

impl MarketSpec {
    fn ioc_limit_price(
        &self,
        direction: Direction,
        quote: &MarketQuote,
        slippage_bps: f64,
    ) -> Result<Decimal, ExchangeError> {
        let reference = match direction {
            Direction::Long => quote.ask,
            Direction::Short => quote.bid,
        };
        let slippage = Decimal::from_f64_retain(slippage_bps / 10_000.0).ok_or_else(|| {
            ExchangeError::MalformedInput {
                message: "invalid slippage band".to_string(),
            }
        })?;
        if slippage < Decimal::ZERO {
            return Err(ExchangeError::MalformedInput {
                message: "negative slippage band".to_string(),
            });
        }
        let protected = match direction {
            Direction::Long => reference
                .checked_mul(
                    Decimal::ONE
                        .checked_add(slippage)
                        .ok_or_else(|| overflow("entry slippage band"))?,
                )
                .ok_or_else(|| overflow("protected entry price"))?,
            Direction::Short => reference
                .checked_mul(
                    Decimal::ONE
                        .checked_sub(slippage)
                        .ok_or_else(|| overflow("entry slippage band"))?,
                )
                .ok_or_else(|| overflow("protected entry price"))?,
        };
        // Round with the venue's table: 5 significant figures plus the
        // sz-decimals cap, conservatively by side.
        let price_side = match direction {
            Direction::Long => Side::Bid,
            Direction::Short => Side::Ask,
        };
        self.table
            .round_by_side(price_side, protected, true)
            .ok_or_else(|| ExchangeError::MalformedInput {
                message: format!("invalid protected price {protected}"),
            })
    }

    fn protection_trigger(
        &self,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        self.table
            .round_by_side(protection_side(direction), price, true)
            .filter(|rounded| *rounded > Decimal::ZERO)
            .ok_or_else(|| invalid(format!("invalid protective trigger price {price}")))
    }
}

fn protection_side(direction: Direction) -> Side {
    match direction {
        Direction::Long => Side::Ask,
        Direction::Short => Side::Bid,
    }
}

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
}

impl HyperliquidAdapter {
    /// A zero public funding rate establishes that an absent account payment
    /// for the same market and hour carries no debit or credit.
    pub async fn zero_funding_at(
        &self,
        symbol: &Symbol,
        settlement: Timestamp,
    ) -> Result<bool, ExchangeError> {
        self.validate_symbol(symbol)?;
        let last = settlement.0.saturating_add(FUNDING_SETTLEMENT_OFFSET_MS);
        let rates = self
            .connection
            .funding_rates(&self.market, settlement.0, last)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let mut matching = rates
            .iter()
            .filter(|rate| rate.coin == self.market && (settlement.0..=last).contains(&rate.time));
        Ok(
            matches!((matching.next(), matching.next()), (Some(rate), None) if rate.funding_rate.is_zero()),
        )
    }
    /// Signed net external USDC movements (deposits, withdrawals, vault and
    /// account transfers) that change this account's equity between
    /// `start_ms` and `end_ms`, inclusive. The amount is read from the venue's
    /// non-funding ledger and is independent of any bot-internal capital
    /// allocation. Unknown or ambiguous USDC movements fail closed.
    pub async fn net_transfers_between(
        &self,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError> {
        if start_ms < 0 || end_ms < start_ms {
            return Err(invalid("invalid non-funding ledger window"));
        }
        let start =
            u64::try_from(start_ms).map_err(|_| invalid("invalid non-funding ledger window"))?;
        let end =
            u64::try_from(end_ms).map_err(|_| invalid("invalid non-funding ledger window"))?;
        let account = self.connection.account();
        let mode = self
            .connection
            .abstraction_mode(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let equity = match mode {
            AbstractionMode::UnifiedAccount => EquityLedger::UnifiedSpotUsdc,
            AbstractionMode::Standard => EquityLedger::PerpAccount,
            AbstractionMode::PortfolioMargin => {
                return Err(ExchangeError::MalformedInput {
                    message: "portfolioMargin account mode is not supported by this adapter yet"
                        .to_string(),
                })
            }
        };
        // Time-range info replies are capped per page; continue from the last
        // timestamp and de-duplicate by hash until a short page arrives.
        let mut updates: Vec<Value> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut cursor = start;
        loop {
            let page = self
                .connection
                .user_non_funding_ledger_updates(account, cursor, end)
                .await
                .map_err(TransportError::into_exchange_error)?;
            let page_len = page.len();
            let mut last_time = cursor;
            let mut added = 0usize;
            for update in page {
                let time = ledger_time(&update)?;
                last_time = last_time.max(time);
                let key = update
                    .get("hash")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| update.to_string());
                if seen.insert(key) {
                    updates.push(update);
                    added += 1;
                }
            }
            if page_len < LEDGER_PAGE_LIMIT {
                break;
            }
            if added == 0 {
                // A full page of already-seen entries cannot be advanced past
                // without skipping movements.
                return Err(ExchangeError::Protocol {
                    message: "non-funding ledger page cannot be advanced".into(),
                });
            }
            cursor = last_time;
        }
        net_transfer_sum(&updates, start, end, &account.to_string(), equity)
    }

    /// A definitive zero fill requires a terminal venue status with the full
    /// original size remaining. An unknown client ID is inconclusive.
    pub async fn order_definitively_unfilled(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<bool, ExchangeError> {
        self.validate_symbol(symbol)?;
        let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
        let status = self
            .connection
            .order_status_by_cloid(self.connection.account(), cloid)
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(status.is_some_and(|update| {
            update.order.coin == symbol.market
                && update.order.orig_sz > Decimal::ZERO
                && update.order.orig_sz == update.order.sz
                && !matches!(
                    update.status,
                    OrderStatus::Open | OrderStatus::Triggered | OrderStatus::Filled
                )
        }))
    }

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

    /// The configured venue-clock lead tolerance in milliseconds.
    pub fn max_clock_skew_ms(&self) -> i64 {
        self.max_clock_skew_ms
    }

    /// Latest estimated signed clock skew (`venue - local`, milliseconds),
    /// measured against the midpoint of the request round trip, if any venue
    /// timestamp has been read.
    pub fn clock_skew_ms(&self) -> Option<i64> {
        self.clock_skew_observed
            .load(Ordering::Relaxed)
            .then(|| self.clock_skew_ms.load(Ordering::Relaxed))
    }

    /// Whether the latest venue timestamp lay beyond the configured tolerance
    /// even after allowing for the request round trip. The flag clears when a
    /// later observation is back within tolerance; see
    /// [`clock_skew_alarm_count`](Self::clock_skew_alarm_count) for history.
    pub fn clock_skew_alarm(&self) -> bool {
        self.clock_skew_alarm.load(Ordering::Relaxed)
    }

    /// Latest measured venue lead over the local clock, clamped to
    /// `0..=max_clock_skew_ms`; zero until a venue timestamp is observed.
    pub(crate) fn venue_clock_lead_ms(&self) -> u64 {
        let lead = self
            .clock_skew_ms()
            .unwrap_or(0)
            .clamp(0, self.max_clock_skew_ms);
        u64::try_from(lead).unwrap_or(0)
    }

    /// Number of venue observations that exceeded the clock-skew tolerance
    /// since the adapter was created.
    pub fn clock_skew_alarm_count(&self) -> u64 {
        self.clock_skew_alarm_count.load(Ordering::Relaxed)
    }

    /// Record a venue timestamp observed by a request sent at `sent_ms` and
    /// answered at `received_ms` (local clock). The stored skew is estimated
    /// against the round-trip midpoint. The alarm is raised only when the
    /// venue time lies outside `[sent - max, received + max]`, so network
    /// latency alone never looks like clock skew. A lagging timestamp beyond
    /// that window means either the local clock is ahead or the venue
    /// snapshot itself is stale; both are reported.
    fn observe_venue_clock(&self, venue_time_ms: u64, sent_ms: u64, received_ms: u64) -> i64 {
        let (skew, outside) =
            clock_skew_estimate(venue_time_ms, sent_ms, received_ms, self.max_clock_skew_ms);
        self.clock_skew_ms.store(skew, Ordering::Relaxed);
        self.clock_skew_observed.store(true, Ordering::Relaxed);
        let was_alarmed = self.clock_skew_alarm.swap(outside, Ordering::Relaxed);
        if outside {
            self.clock_skew_alarm_count.fetch_add(1, Ordering::Relaxed);
            if !was_alarmed {
                eprintln!(
                    "venue clock skew alarm: venue minus local ~ {skew}ms (round trip {}ms) exceeds max_clock_skew_ms={}",
                    received_ms.saturating_sub(sent_ms),
                    self.max_clock_skew_ms
                );
            }
        } else if was_alarmed {
            eprintln!("venue clock skew back within tolerance: venue minus local ~ {skew}ms");
        }
        skew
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

    /// The real top-of-book quote. `bid_size`/`ask_size` cover only the
    /// slippage band; the levels carry the full displayed depth.
    pub async fn top_of_book(&self, slippage_bps: f64) -> Result<MarketQuote, ExchangeError> {
        self.top_of_book_quote(slippage_bps)
            .await
            .map(|(quote, _)| quote)
    }

    /// Coalesce live book notifications. Consumers sample a fresh, validated
    /// quote only when they have capacity to run another review.
    pub fn subscribe_book_updates(&self) -> Result<watch::Receiver<u64>, ExchangeError> {
        let (lease, mut incoming) = self
            .connection
            .subscribe(Subscription::L2Book {
                coin: self.market.clone(),
                n_sig_figs: None,
                mantissa: None,
                fast: false,
            })
            .map_err(TransportError::into_exchange_error)?;
        let (sender, receiver) = watch::channel(0);
        tokio::spawn(async move {
            let _lease = lease;
            loop {
                tokio::select! {
                    _ = sender.closed() => return,
                    update = incoming.recv() => match update {
                        Some(Incoming::L2Book(book)) => {
                            sender.send_if_modified(|previous| {
                                if book.time > *previous {
                                    *previous = book.time;
                                    true
                                } else {
                                    false
                                }
                            });
                        }
                        Some(_) => {},
                        None => return,
                    }
                }
            }
        });
        Ok(receiver)
    }

    /// Top-of-book quote plus the venue snapshot timestamp.
    ///
    /// Validates the book identity, freshness, ordering, positive prices and
    /// that the book is neither crossed nor locked.
    /// `bid_size`/`ask_size` cover only the slippage band, while
    /// `bid_levels`/`ask_levels` carry the full displayed depth.
    pub async fn top_of_book_quote(
        &self,
        slippage_bps: f64,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.book_quote(Some(slippage_bps)).await
    }

    /// Full displayed depth for marking the cost of closing an existing position.
    /// Order submission still derives its IOC limit from the configured slippage.
    pub async fn risk_book_quote(&self) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.book_quote(None).await
    }

    async fn book_quote(
        &self,
        slippage_bps: Option<f64>,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        let sent = now_ms();
        let book = self
            .connection
            .l2_book(&self.market)
            .await
            .map_err(TransportError::into_exchange_error)?;

        if book.coin != self.market {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "l2Book returned coin `{}` for requested {}",
                    book.coin, self.market
                ),
            });
        }
        let now = now_ms();
        if book.time == 0 {
            return Err(ExchangeError::Protocol {
                message: "Hyperliquid book timestamp is unverified".into(),
            });
        }
        self.observe_venue_clock(book.time, sent, now);
        let lead = clamp_i64(i128::from(book.time) - i128::from(now));
        if lead > self.max_clock_skew_ms {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "Hyperliquid book timestamp leads the local clock by {lead}ms (max {}ms)",
                    self.max_clock_skew_ms
                ),
            });
        }
        if self.quote_max_age > Duration::ZERO {
            let age = now.saturating_sub(book.time);
            let max_age = u64::try_from(self.quote_max_age.as_millis()).unwrap_or(u64::MAX);
            if age > max_age {
                return Err(ExchangeError::Transport {
                    message: format!(
                        "stale Hyperliquid book for {}: {age}ms old (max {max_age}ms)",
                        self.market
                    ),
                });
            }
        }

        let parse = |levels: &[VenueBookLevel]| -> Vec<(Decimal, Decimal)> {
            levels.iter().map(|level| (level.px, level.sz)).collect()
        };
        let bid = parse(book.bids());
        let ask = parse(book.asks());
        validate_book_side(&bid, true)?;
        validate_book_side(&ask, false)?;

        let best_bid =
            bid.first()
                .map(|(price, _)| *price)
                .ok_or_else(|| ExchangeError::MalformedInput {
                    message: "empty Hyperliquid bid book".to_string(),
                })?;
        let best_ask =
            ask.first()
                .map(|(price, _)| *price)
                .ok_or_else(|| ExchangeError::MalformedInput {
                    message: "empty Hyperliquid ask book".to_string(),
                })?;
        if best_bid >= best_ask {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "crossed or locked Hyperliquid book: bid {best_bid} >= ask {best_ask}"
                ),
            });
        }

        let (bid_size, ask_size) = if let Some(slippage_bps) = slippage_bps {
            let slippage = Decimal::from_f64_retain(slippage_bps / 10_000.0)
                .filter(|slippage| *slippage >= Decimal::ZERO)
                .ok_or_else(|| invalid("invalid slippage band"))?;
            let bid_limit = best_bid
                .checked_mul(
                    Decimal::ONE
                        .checked_sub(slippage)
                        .ok_or_else(|| overflow("bid slippage band"))?,
                )
                .ok_or_else(|| overflow("bid limit"))?;
            let ask_limit = best_ask
                .checked_mul(
                    Decimal::ONE
                        .checked_add(slippage)
                        .ok_or_else(|| overflow("ask slippage band"))?,
                )
                .ok_or_else(|| overflow("ask limit"))?;
            let bid_in_band: Vec<(Decimal, Decimal)> = bid
                .iter()
                .copied()
                .filter(|(price, _)| *price >= bid_limit)
                .collect();
            let ask_in_band: Vec<(Decimal, Decimal)> = ask
                .iter()
                .copied()
                .filter(|(price, _)| *price <= ask_limit)
                .collect();
            (sum_sizes(&bid_in_band)?, sum_sizes(&ask_in_band)?)
        } else {
            (sum_sizes(&bid)?, sum_sizes(&ask)?)
        };

        Ok((
            MarketQuote {
                bid: best_bid,
                ask: best_ask,
                bid_size,
                ask_size,
                bid_levels: Some(
                    bid.iter()
                        .map(|(price, size)| DomainBookLevel {
                            price: *price,
                            size: *size,
                        })
                        .collect(),
                ),
                ask_levels: Some(
                    ask.iter()
                        .map(|(price, size)| DomainBookLevel {
                            price: *price,
                            size: *size,
                        })
                        .collect(),
                ),
            },
            Timestamp(book.time),
        ))
    }

    /// Subscribe to closed candles with explicit readiness and gap recovery.
    ///
    /// The stream is contiguous: an initial `candleSnapshot` seeds the series,
    /// a live gap or a reconnect is filled from `candleSnapshot`, and a gap
    /// that cannot be resolved closes the stream and reports
    /// [`MarketDataState::Degraded`] instead of delivering a silent hole.
    pub async fn subscribe_candles_with_state(
        &self,
        symbol: &Symbol,
        timeframe: Timeframe,
    ) -> Result<(mpsc::Receiver<Candle>, watch::Receiver<MarketDataState>), ExchangeError> {
        self.validate_symbol(symbol)?;
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(ExchangeError::MalformedInput {
                message: "subscribe_candles must be called inside a Tokio runtime".to_string(),
            });
        }
        let (interval, duration_ms) = candle_interval(&timeframe)?;

        let subscription = Subscription::Candle {
            coin: self.market.clone(),
            interval: timeframe.0.clone(),
        };
        let (lease, incoming) = self
            .connection
            .subscribe(subscription)
            .map_err(TransportError::into_exchange_error)?;
        let connection_state = self.connection.state_receiver();
        let (sender, receiver) = mpsc::channel(64);
        let (state_tx, state_rx) = watch::channel(MarketDataState::Connecting);
        let connection = self.connection.clone();
        let market = self.market.clone();
        let symbol = symbol.clone();
        let timeframe = timeframe.clone();

        tokio::spawn(async move {
            run_candle_stream(
                connection,
                market,
                symbol,
                timeframe,
                interval,
                duration_ms,
                lease,
                incoming,
                connection_state,
                sender,
                state_tx,
            )
            .await;
        });

        Ok((receiver, state_rx))
    }

    /// Sign and submit an action, returning the venue response statuses.
    async fn submit(&self, action: Action) -> Result<OkResponse, ExchangeError> {
        self.ensure_identity().await?;
        let request = self
            .connection
            .sign(action)
            .map_err(TransportError::into_exchange_error)?;
        match self
            .connection
            .send_action(request)
            .await
            .map_err(TransportError::into_exchange_error)?
        {
            Response::Ok(ok) => Ok(ok),
            Response::Err(message) => Err(TransportError::Venue { message }.into_exchange_error()),
        }
    }

    /// Submit an order batch and return the per-order statuses.
    async fn submit_orders(
        &self,
        batch: BatchOrder,
    ) -> Result<Vec<OrderResponseStatus>, ExchangeError> {
        match self.submit(Action::Order(batch)).await? {
            OkResponse::Order { statuses } => Ok(statuses),
            other => Err(ExchangeError::MalformedInput {
                message: format!("unexpected Hyperliquid order response: {other:?}"),
            }),
        }
    }

    /// Load the perpetual state plus the normalized account figures.
    ///
    /// Reject HIP-3 exposure, which this adapter cannot snapshot faithfully.
    ///
    /// `webData3.perpDexStates` is aligned with `perpDexs`: index 0 is the main
    /// DEX, every other entry with state belongs to a builder DEX. Querying all
    /// of them (hundreds) per account read is not viable, so an active HIP-3
    /// entry is surfaced as an explicit unsupported error instead of a silently
    /// partial snapshot.
    async fn ensure_no_hip3_exposure(&self) -> Result<(), ExchangeError> {
        let states = self
            .connection
            .perp_dex_states(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        if states.iter().skip(1).any(hip3_state_is_active) {
            return Err(ExchangeError::MalformedInput {
                message: "HIP-3 DEX exposure is not supported by this adapter's account snapshot"
                    .to_string(),
            });
        }
        Ok(())
    }

    async fn load_account(&self) -> Result<(ClearinghouseState, AccountFigures), ExchangeError> {
        let account = self.connection.account();
        let state = self
            .connection
            .clearinghouse_state(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        self.ensure_no_hip3_exposure().await?;
        let mode = self
            .connection
            .abstraction_mode(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let used_margin = state.margin_summary.total_margin_used;
        let unrealized_pnl =
            state
                .asset_positions
                .iter()
                .try_fold(Decimal::ZERO, |acc, entry| {
                    acc.checked_add(entry.position.unrealized_pnl)
                        .ok_or_else(|| overflow("unrealized pnl"))
                })?;

        let figures = match mode {
            AbstractionMode::UnifiedAccount => {
                let usdc = *self
                    .unified_usdc
                    .get_or_try_init(|| self.connection.canonical_usdc_index())
                    .await
                    .map_err(TransportError::into_exchange_error)?;
                let collateral = self
                    .connection
                    .spot_account_state(account)
                    .await
                    .map_err(TransportError::into_exchange_error)?;
                let (spot_total, spot_hold) = collateral
                    .balances
                    .iter()
                    .find(|balance| balance.token == Some(usdc))
                    .map(|balance| (balance.total, balance.hold))
                    .unwrap_or((Decimal::ZERO, Decimal::ZERO));
                let mut limits = collateral
                    .token_to_available_after_maintenance
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .filter(|(index, _)| *index == usdc);
                let maintenance = limits.next().map(|(_, balance)| *balance);
                if limits.next().is_some() {
                    return Err(invalid("duplicate unified USDC maintenance availability"));
                }
                unified_figures(
                    spot_total,
                    spot_hold,
                    used_margin,
                    unrealized_pnl,
                    maintenance,
                )?
            }
            AbstractionMode::Standard => AccountFigures {
                equity: state.margin_summary.account_value,
                available_margin: state
                    .margin_summary
                    .account_value
                    .checked_sub(used_margin)
                    .ok_or_else(|| overflow("available margin"))?
                    .min(state.withdrawable)
                    .max(Decimal::ZERO),
                used_margin,
                withdrawable: state.withdrawable,
                unrealized_pnl,
            },
            AbstractionMode::PortfolioMargin => {
                return Err(ExchangeError::MalformedInput {
                    message: "portfolioMargin account mode is not supported by this adapter yet"
                        .to_string(),
                })
            }
        };
        Ok((state, figures))
    }

    /// All open orders on the account (main DEX), across markets.
    async fn all_open_orders(&self) -> Result<Vec<BasicOrder>, ExchangeError> {
        self.connection
            .open_orders(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)
    }

    /// Resolve the asset index of a coin from the venue metadata.
    async fn asset_index_for(&self, coin: &str) -> Result<usize, ExchangeError> {
        if coin.starts_with('@') || coin.contains('/') {
            return self
                .spots()
                .await?
                .into_iter()
                .find(|spot| spot.coin == coin)
                .map(|spot| spot.spec.asset)
                .ok_or_else(|| invalid("unknown spot asset"));
        }
        Ok(self.perp_spec(coin).await?.asset)
    }

    /// Fail if any of the target venue order ids is still open.
    async fn wait_orders_gone(&self, targets: &[u64]) -> Result<(), ExchangeError> {
        let mut remaining = Vec::new();
        for _ in 0..10 {
            let open = self.all_open_orders().await?;
            remaining = targets
                .iter()
                .copied()
                .filter(|oid| open.iter().any(|order| order.oid == *oid))
                .collect();
            if remaining.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        Err(ExchangeError::Transport {
            message: format!("orders still open after cancellation: {remaining:?}"),
        })
    }

    /// Fail if any of the client order ids is still open or live.
    async fn wait_cloids_finished(&self, cloids: &[Cloid]) -> Result<(), ExchangeError> {
        let mut remaining = Vec::new();
        for _ in 0..10 {
            remaining.clear();
            for cloid in cloids {
                if let Some(update) = self
                    .connection
                    .order_status_by_cloid(self.connection.account(), *cloid)
                    .await
                    .map_err(TransportError::into_exchange_error)?
                {
                    if !update.status.is_finished() {
                        remaining.push(format!("{cloid}"));
                    }
                }
            }
            if remaining.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        Err(ExchangeError::Transport {
            message: format!("orders still live after cancellation: {remaining:?}"),
        })
    }

    async fn fills_since(&self, start_time: u64) -> Result<Vec<VenueFill>, ExchangeError> {
        Ok(self.fill_pages(start_time, now_ms()).await?.0)
    }

    /// Collect public account data independently of the trading journal.
    pub async fn venue_history(
        &self,
        scope: String,
        previous: Option<VenueBoundary>,
    ) -> Result<VenueHistory, ExchangeError> {
        if self.spot.is_some() {
            return Err(invalid("perpetual history required"));
        }
        let account = self.connection.account();
        let state = self
            .connection
            .clearinghouse_state(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let end = VenueBoundary {
            at_ms: i64::try_from(state.time).map_err(|_| invalid("invalid venue timestamp"))?,
            size: position_size_from(&state, &self.market).unwrap_or(Decimal::ZERO),
        };
        // Restart with a fresh anchor after a prolonged outage. The gap
        // remains explicit instead of trusting potentially truncated history.
        let start = previous
            .filter(|p| end.at_ms.saturating_sub(p.at_ms) <= 86_400_000)
            .unwrap_or_else(|| end.clone());
        if start.at_ms < 0 || start.at_ms > end.at_ms {
            return Err(invalid("invalid history interval"));
        }
        let mut history = VenueHistory {
            scope,
            start,
            end,
            received_ms: 0,
            fill_pages: 0,
            fills: Vec::new(),
            funding_from_ms: 0,
            funding_pages: 0,
            funding: Vec::new(),
        };
        if history.start != history.end {
            let from = u64::try_from(history.start.at_ms)
                .map_err(|_| invalid("invalid history start"))?
                .saturating_add(1);
            let (fills, pages) = self.fill_pages(from, state.time).await?;
            for fill in fills {
                aggregate_fees(&[&fill], None)?;
                if fill.time < from
                    || fill.time > state.time
                    || fill.sz <= Decimal::ZERO
                    || fill.px <= Decimal::ZERO
                {
                    return Err(invalid("invalid history fill"));
                }
                history.fills.push(ReconciliationFill {
                    tid: fill.tid,
                    oid: fill.oid,
                    at_ms: i64::try_from(fill.time).map_err(|_| invalid("invalid fill time"))?,
                    signed_size: if fill.side == Side::Bid {
                        fill.sz
                    } else {
                        -fill.sz
                    },
                    price: fill.px,
                    fee: fill.fee,
                });
            }
            history.fill_pages = pages;
            let since = state.time.saturating_sub(86_400_000);
            history.funding_from_ms =
                i64::try_from(since).map_err(|_| invalid("invalid funding start"))?;
            let updates = self
                .connection
                .user_funding(account, since, state.time)
                .await
                .map_err(TransportError::into_exchange_error)?;
            // A saturated response cannot certify coverage.
            if updates.len() < 500 {
                history.funding_pages = 1;
                history.funding = updates
                    .into_iter()
                    .filter(|u| u.delta.coin == self.market)
                    .map(|u| FundingCharge {
                        charge_time: Timestamp(u.time),
                        amount: -u.delta.usdc,
                    })
                    .collect();
            }
        }
        history.received_ms =
            i64::try_from(now_ms()).map_err(|_| invalid("invalid receipt time"))?;
        Ok(history)
    }

    async fn fill_pages(
        &self,
        start_time: u64,
        end_time: u64,
    ) -> Result<(Vec<VenueFill>, u32), ExchangeError> {
        // `userFillsByTime` caps a single response at 2000 rows. Page by the
        // last timestamp and deduplicate by (tid, oid) so a full page does not
        // become "no fills" or duplicate rows at the boundary.
        const MAX_FILL_ROWS: usize = 2000;
        const MAX_PAGES: u32 = 50;
        let mut cursor = start_time;
        let mut seen = std::collections::HashSet::new();
        let mut fills = Vec::new();

        for page in 1..=MAX_PAGES {
            let batch = self
                .connection
                .user_fills_by_time(self.connection.account(), cursor, end_time)
                .await
                .map_err(TransportError::into_exchange_error)?;
            if batch.is_empty() {
                return Ok((fills, page));
            }
            let batch_len = batch.len();
            let last_time = batch.iter().map(|fill| fill.time).max().unwrap_or(cursor);
            for fill in batch {
                if fill.coin == self.market && seen.insert((fill.tid, fill.oid)) {
                    fills.push(fill);
                }
            }
            if batch_len < MAX_FILL_ROWS {
                return Ok((fills, page));
            }
            if last_time <= cursor {
                return Err(ExchangeError::Protocol {
                    message:
                        "Hyperliquid fill history is truncated at a single timestamp; narrow the window"
                            .to_string(),
                });
            }
            cursor = last_time;
        }

        Err(ExchangeError::Protocol {
            message: "Hyperliquid fill history exceeded the pagination budget".to_string(),
        })
    }
}

fn parse_address(value: &str, label: &str) -> Result<Address, ExchangeError> {
    value
        .parse()
        .map_err(|error| ExchangeError::MalformedInput {
            message: format!("invalid Hyperliquid {label} address `{value}`: {error}"),
        })
}

fn validate_sz_decimals(value: i64, market: &str) -> Result<u8, ExchangeError> {
    let decimals = u8::try_from(value).map_err(|_| ExchangeError::MalformedInput {
        message: format!("invalid szDecimals {value} for {market}"),
    })?;
    // `Decimal::new` panics above scale 28; reject before constructing one.
    if decimals > 28 {
        return Err(ExchangeError::MalformedInput {
            message: format!("szDecimals {decimals} for {market} exceeds the supported scale"),
        });
    }
    Ok(decimals)
}

fn validate_market_symbol(
    expected_market: &str,
    is_mainnet: bool,
    symbol: &Symbol,
) -> Result<(), ExchangeError> {
    let market = symbol
        .market
        .strip_suffix("-PERP")
        .unwrap_or(symbol.market.as_str());
    if market != expected_market {
        return Err(ExchangeError::MalformedInput {
            message: format!(
                "symbol {} does not identify this adapter's market {expected_market}",
                symbol.market
            ),
        });
    }
    if !symbol.product.is_empty() && symbol.product != "perp" {
        return Err(ExchangeError::MalformedInput {
            message: format!(
                "symbol {} is not a perpetual (product={})",
                symbol.market, symbol.product
            ),
        });
    }
    if !symbol.network.is_empty() {
        let expected = if is_mainnet { "mainnet" } else { "testnet" };
        if !symbol.network.eq_ignore_ascii_case(expected) {
            return Err(ExchangeError::MalformedInput {
                message: format!(
                    "symbol {} is on network {} but the adapter is on {expected}",
                    symbol.market, symbol.network
                ),
            });
        }
    }
    Ok(())
}

fn tick_size_for(sz_decimals: u8) -> Decimal {
    Decimal::new(1, u32::from(6_u8.saturating_sub(sz_decimals)))
}

fn step_size_for(sz_decimals: u8) -> Decimal {
    Decimal::new(1, u32::from(sz_decimals))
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

fn parse_ledger_decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) => text.parse().ok(),
        Value::Number(number) => number.to_string().parse().ok(),
        _ => None,
    }
}

/// Smallest page size documented for Hyperliquid time-range info replies
/// (observed caps are larger). Any page at least this long may be truncated,
/// so the next page is requested; only a shorter page ends the window.
const LEDGER_PAGE_LIMIT: usize = 500;

/// Which ledger the adapter's reported account equity is drawn from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EquityLedger {
    /// Standard accounts: perp `accountValue`; spot balances are excluded.
    PerpAccount,
    /// Unified accounts: spot USDC total is the equity base.
    UnifiedSpotUsdc,
}

fn ledger_time(update: &Value) -> Result<u64, ExchangeError> {
    update
        .get("time")
        .and_then(|value| {
            value
                .as_u64()
                .or_else(|| value.as_i64().and_then(|time| u64::try_from(time).ok()))
        })
        .ok_or_else(|| ExchangeError::Protocol {
            message: "non-funding ledger update has an invalid timestamp".into(),
        })
}

fn ledger_field(delta: &Value, field: &str) -> Result<Decimal, ExchangeError> {
    delta
        .get(field)
        .and_then(parse_ledger_decimal)
        .map(|value| value.abs())
        .ok_or_else(|| ExchangeError::Protocol {
            message: format!("non-funding ledger update has an invalid `{field}`"),
        })
}

fn ledger_address<'a>(delta: &'a Value, field: &str) -> Option<&'a str> {
    delta.get(field).and_then(Value::as_str)
}

fn negate(amount: Decimal) -> Result<Decimal, ExchangeError> {
    Decimal::ZERO
        .checked_sub(amount)
        .ok_or_else(|| overflow("non-funding ledger transfer"))
}

/// Signed movement between this account and another party: inflow when the
/// account is only the destination, outflow when it is only the sender, and
/// zero for a transfer to itself.
fn counterparty_flow(
    delta: &Value,
    account: &str,
    amount: Decimal,
) -> Result<Decimal, ExchangeError> {
    let is = |field| {
        ledger_address(delta, field).is_some_and(|value| value.eq_ignore_ascii_case(account))
    };
    match (is("user"), is("destination")) {
        (true, true) => Ok(Decimal::ZERO),
        (false, true) => Ok(amount),
        (true, false) => negate(amount),
        // Older replies omit `user` on outgoing transfers.
        (false, false) if ledger_address(delta, "destination").is_some() => negate(amount),
        (false, false) => Err(ExchangeError::Protocol {
            message: "non-funding ledger transfer has no counterparty".into(),
        }),
    }
}

/// Signed change in the reported account equity caused by one non-funding
/// ledger delta. Fees are ignored: counting inflows gross and outflows net
/// errs toward reporting a larger loss, never a smaller one. Trading results
/// (liquidations) are not transfers. USDC movements whose equity effect is
/// not established fail closed.
fn ledger_delta_amount(
    delta: &Value,
    account: &str,
    equity: EquityLedger,
) -> Result<Decimal, ExchangeError> {
    let ledger_type =
        delta
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| ExchangeError::Protocol {
                message: "non-funding ledger update is missing its type".into(),
            })?;
    let is_usdc = || {
        delta
            .get("token")
            .and_then(Value::as_str)
            .is_some_and(|token| token.eq_ignore_ascii_case("USDC"))
    };
    let perp_dex = |field| ledger_address(delta, field).is_some_and(str::is_empty);
    match ledger_type {
        "deposit" | "cDeposit" | "vaultDistribution" | "vaultLeaderCommission" => {
            ledger_field(delta, "usdc")
        }
        "withdraw" | "cWithdraw" | "vaultDeposit" | "vaultCreate" => {
            negate(ledger_field(delta, "usdc")?)
        }
        "vaultWithdraw" => ledger_field(delta, "netWithdrawnUsd"),
        "internalTransfer" | "subAccountTransfer" => {
            counterparty_flow(delta, account, ledger_field(delta, "usdc")?)
        }
        "accountClassTransfer" => match equity {
            EquityLedger::UnifiedSpotUsdc => Ok(Decimal::ZERO),
            EquityLedger::PerpAccount => {
                let amount = ledger_field(delta, "usdc")?;
                match delta.get("toPerp").and_then(Value::as_bool) {
                    Some(true) => Ok(amount),
                    Some(false) => negate(amount),
                    None => Err(ExchangeError::Protocol {
                        message: "account class transfer has no direction".into(),
                    }),
                }
            }
        },
        "spotTransfer" | "subAccountSpotTransfer" => {
            if !is_usdc() || equity == EquityLedger::PerpAccount {
                return Ok(Decimal::ZERO);
            }
            counterparty_flow(delta, account, ledger_field(delta, "amount")?)
        }
        "send" => {
            if !is_usdc() {
                return Ok(Decimal::ZERO);
            }
            let amount = ledger_field(delta, "amount")?;
            match equity {
                EquityLedger::UnifiedSpotUsdc => counterparty_flow(delta, account, amount),
                EquityLedger::PerpAccount => {
                    // Only the perp leg of a send changes the perp account value.
                    let flow = counterparty_flow(delta, account, amount)?;
                    let self_send = flow.is_zero();
                    match (perp_dex("sourceDex"), perp_dex("destinationDex")) {
                        (true, true) => Ok(flow),
                        (false, true) if self_send => Ok(amount),
                        (true, false) if self_send => negate(amount),
                        (false, true) if flow > Decimal::ZERO => Ok(flow),
                        (true, false) if flow < Decimal::ZERO => Ok(flow),
                        _ => Ok(Decimal::ZERO),
                    }
                }
            }
        }
        "rewardsClaim" => {
            if is_usdc() {
                ledger_field(delta, "amount")
            } else {
                Ok(Decimal::ZERO)
            }
        }
        "liquidation" => Ok(Decimal::ZERO),
        "cStakingTransfer"
        | "deployGasAuction"
        | "spotGenesis"
        | "borrowLend"
        | "activateDexAbstraction" => {
            if is_usdc() {
                Err(ExchangeError::Protocol {
                    message: format!("unsupported USDC non-funding ledger update `{ledger_type}`"),
                })
            } else {
                Ok(Decimal::ZERO)
            }
        }
        other => Err(ExchangeError::Protocol {
            message: format!("unsupported non-funding ledger update type `{other}`"),
        }),
    }
}

fn net_transfer_sum(
    updates: &[Value],
    start_time: u64,
    end_time: u64,
    account: &str,
    equity: EquityLedger,
) -> Result<Decimal, ExchangeError> {
    let mut total = Decimal::ZERO;
    for update in updates {
        let time = ledger_time(update)?;
        if time < start_time || time > end_time {
            continue;
        }
        let delta = update.get("delta").ok_or_else(|| ExchangeError::Protocol {
            message: "non-funding ledger update is missing its delta".into(),
        })?;
        let amount = ledger_delta_amount(delta, account, equity)?;
        total = total
            .checked_add(amount)
            .ok_or_else(|| overflow("non-funding ledger transfers"))?;
    }
    Ok(total)
}

fn aggregate_fees(
    fills: &[&VenueFill],
    spot: Option<&Spot>,
) -> Result<(Decimal, Decimal, Decimal), ExchangeError> {
    let mut quantity = Decimal::ZERO;
    let mut notional = Decimal::ZERO;
    let mut fee = Decimal::ZERO;
    for fill in fills {
        let token = fill.fee_token.trim();
        let quote = spot.map_or("USDC", |s| s.pair.quote.as_str());
        let fee_in_quote =
            if token.eq_ignore_ascii_case(quote) || (spot.is_none() && token.is_empty()) {
                fill.fee
            } else if spot.is_some_and(|s| s.pair.base == token) {
                fill.fee
                    .checked_mul(fill.px)
                    .ok_or_else(|| overflow("spot fee"))?
            } else {
                return Err(ExchangeError::Protocol {
                    message: format!("unexpected fee token `{token}` on a Hyperliquid fill"),
                });
            };
        quantity = quantity
            .checked_add(fill.sz)
            .ok_or_else(|| overflow("fill quantity"))?;
        let fill_notional = fill
            .px
            .checked_mul(fill.sz)
            .ok_or_else(|| overflow("fill notional"))?;
        notional = notional
            .checked_add(fill_notional)
            .ok_or_else(|| overflow("fill notional"))?;
        fee = fee
            .checked_add(fee_in_quote)
            .ok_or_else(|| overflow("fill fee"))?;
    }
    if quantity.is_zero() {
        return Err(invalid("Hyperliquid fill totals have zero size"));
    }
    Ok((quantity, notional, fee))
}

fn overflow(context: &str) -> ExchangeError {
    ExchangeError::Protocol {
        message: format!("numeric overflow while aggregating {context}"),
    }
}

fn validate_cancel_statuses(
    statuses: &[OrderResponseStatus],
    expected: usize,
    context: &str,
) -> Result<Option<String>, ExchangeError> {
    if statuses.len() != expected {
        return Err(ExchangeError::Protocol {
            message: format!(
                "{context}: expected {expected} cancel statuses, got {}",
                statuses.len()
            ),
        });
    }
    Ok(statuses.iter().find_map(|status| match status {
        OrderResponseStatus::Error(reason) => Some(reason.clone()),
        _ => None,
    }))
}

fn merge_cancel_error(error: ExchangeError, status_error: Option<String>) -> ExchangeError {
    match status_error {
        Some(reason) => ExchangeError::Transport {
            message: format!("{error}; venue: {reason}"),
        },
        None => error,
    }
}

fn validate_book_side(levels: &[(Decimal, Decimal)], bids: bool) -> Result<(), ExchangeError> {
    let mut previous: Option<Decimal> = None;
    for (price, size) in levels {
        if *price <= Decimal::ZERO || *size < Decimal::ZERO {
            return Err(ExchangeError::Protocol {
                message: format!("invalid Hyperliquid book level price={price} size={size}"),
            });
        }
        if let Some(previous) = previous {
            let ordered = if bids {
                *price < previous
            } else {
                *price > previous
            };
            if !ordered {
                return Err(ExchangeError::Protocol {
                    message: "Hyperliquid book levels are not ordered".to_string(),
                });
            }
        }
        previous = Some(*price);
    }
    Ok(())
}

/// Estimate `venue - local` against the round-trip midpoint and report whether
/// the venue time lies outside `[sent - max, received + max]`, i.e. beyond the
/// tolerance even after allowing for the full request round trip.
fn clock_skew_estimate(
    venue_time_ms: u64,
    sent_ms: u64,
    received_ms: u64,
    max_clock_skew_ms: i64,
) -> (i64, bool) {
    let sent = i128::from(sent_ms.min(received_ms));
    let received = i128::from(received_ms);
    let venue = i128::from(venue_time_ms);
    let midpoint = sent + (received - sent) / 2;
    let max = i128::from(max_clock_skew_ms.max(0));
    (
        clamp_i64(venue - midpoint),
        venue > received + max || venue < sent - max,
    )
}

fn clamp_i64(value: i128) -> i64 {
    i64::try_from(value).unwrap_or(if value < 0 { i64::MIN } else { i64::MAX })
}

fn sum_sizes(levels: &[(Decimal, Decimal)]) -> Result<Decimal, ExchangeError> {
    levels.iter().try_fold(Decimal::ZERO, |acc, (_, size)| {
        acc.checked_add(*size).ok_or_else(|| overflow("book depth"))
    })
}

#[async_trait]
impl ExecutionClient for HyperliquidAdapter {
    fn broker_name(&self) -> &'static str {
        "hyperliquid"
    }

    async fn prepare_market(
        &self,
        symbol: &Symbol,
        leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        if !leverage.fract().is_zero() {
            return Err(invalid("leverage must be an integer"));
        }
        let leverage = leverage.to_u32().unwrap_or(0);
        if leverage < 1 || u64::from(leverage) > spec.max_leverage {
            return Err(invalid(format!(
                "Leverage must be between 1 and {}x for {}",
                spec.max_leverage, self.market
            )));
        }
        if self.spot.is_some() {
            return Ok(spec.sz_decimals);
        }
        self.submit(Action::UpdateLeverage(UpdateLeverage {
            asset: spec.asset,
            is_cross: false,
            leverage,
        }))
        .await?;
        Ok(spec.sz_decimals)
    }

    async fn available_usd(&self) -> Result<Decimal, ExchangeError> {
        if let Some(spot) = &self.spot {
            if spot.pair.quote != "USDC" {
                return Err(invalid("spot quote balance is not USD-denominated"));
            }
            return self.spot_available(&spot.pair.quote).await;
        }
        Ok(self.load_account().await?.1.withdrawable)
    }

    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        self.validate_symbol(symbol)?;
        if let Some(spot) = &self.spot {
            return self.spot_available(&spot.pair.base).await;
        }
        let state = self
            .connection
            .clearinghouse_state(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(position_size_from(&state, &self.market).unwrap_or(Decimal::ZERO))
    }

    async fn get_account_state(&self) -> Result<AccountState, ExchangeError> {
        let (state, figures) = self.load_account().await?;
        Ok(AccountState {
            equity: figures.equity,
            available_margin: figures.available_margin,
            used_margin: figures.used_margin,
            withdrawable: figures.withdrawable,
            unrealized_pnl: figures.unrealized_pnl,
            open_positions: positions_from(&state)?,
        })
    }

    async fn get_positions(&self) -> Result<Vec<Position>, ExchangeError> {
        self.ensure_no_hip3_exposure().await?;
        let state = self
            .connection
            .clearinghouse_state(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        positions_from(&state)
    }

    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        // The tick depends on the price level (5 significant figures); use the
        // current mid when available and fall back to the decimal cap.
        let tick_size = self
            .connection
            .all_mids()
            .await
            .ok()
            .and_then(|mids| mids.get(&self.market).copied())
            .and_then(|mid| spec.table.tick_for(mid))
            .unwrap_or(spec.tick_size);
        Ok(InstrumentInfo {
            tick_size,
            step_size: spec.step_size,
            size_decimals: spec.sz_decimals,
            min_order_size: spec.step_size,
            max_leverage: Decimal::from(spec.max_leverage),
            min_order_value_usd: Decimal::from(10),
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
    ) -> Result<Fill, ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        let price = spec.ioc_limit_price(direction, quote, self.slippage_bps)?;
        let size =
            quantity.round_dp_with_strategy(u32::from(spec.sz_decimals), RoundingStrategy::ToZero);
        if size <= Decimal::ZERO {
            return Err(invalid("order quantity rounds to zero"));
        }
        if let Some(spot) = &self.spot {
            if reduce_only
                || direction == Direction::Short
                    && size > self.spot_available(&spot.pair.base).await?
            {
                return Err(invalid(
                    "spot requires a cash buy or a sell within available inventory; no reduce-only",
                ));
            }
        }
        let cloid = parse_cloid(&client_order_id.0).map_err(TransportError::into_exchange_error)?;

        let statuses = self
            .submit_orders(BatchOrder {
                orders: vec![OrderRequest {
                    asset: spec.asset,
                    is_buy: direction == Direction::Long,
                    limit_px: price,
                    sz: size,
                    reduce_only,
                    order_type: OrderTypePlacement::Limit {
                        tif: TimeInForce::Ioc,
                    },
                    cloid,
                }],
                grouping: OrderGrouping::Na,
                builder: None,
            })
            .await?;

        match statuses.first() {
            Some(OrderResponseStatus::Filled {
                total_sz,
                avg_px,
                oid,
            }) => Ok(Fill {
                order_id: *oid,
                client_order_id: Some(client_order_id),
                price: *avg_px,
                quantity: *total_sz,
                // The IOC acknowledgement carries no fee; the indexed fill is
                // reconciled later via `order_fills`/`find_order_fills`.
                fee: None,
                realized_pnl: None,
            }),
            Some(OrderResponseStatus::Resting { oid, .. }) => Err(invalid(format!(
                "Hyperliquid IOC order {oid} rested instead of filling"
            ))),
            Some(OrderResponseStatus::Error(reason)) => Err(TransportError::Venue {
                message: reason.clone(),
            }
            .into_exchange_error()),
            Some(other) => Err(invalid(format!(
                "Hyperliquid order was not filled: {other:?}"
            ))),
            None => Err(invalid("Hyperliquid returned no order status")),
        }
    }

    async fn order_fills(
        &self,
        order_id: u64,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<FillTotals, ExchangeError> {
        let cloid = parse_cloid(&client_order_id.0).map_err(TransportError::into_exchange_error)?;
        let fills = self.fills_since(start_time.0).await?;
        let matching: Vec<&VenueFill> = fills
            .iter()
            .filter(|fill| fill.oid == order_id || fill.cloid == Some(cloid))
            .collect();
        let status = self
            .connection
            .order_status_by_oid(self.connection.account(), order_id)
            .await
            .ok()
            .flatten();

        if matching.is_empty() {
            return Err(match status.as_ref().map(|update| update.status) {
                Some(OrderStatus::Filled) => ExchangeError::Transport {
                    message: format!(
                        "Hyperliquid reports order {order_id} filled but its fills are not indexed yet"
                    ),
                },
                Some(status) if status.is_finished() => {
                    invalid(format!("Hyperliquid order {order_id} has no fills"))
                }
                _ => ExchangeError::Transport {
                    message: format!("Hyperliquid order {order_id} fills are not indexed yet"),
                },
            });
        }

        let (quantity, notional, fee) = aggregate_fees(&matching, self.spot.as_ref())?;
        if let Some(update) = &status {
            let original = update.order.orig_sz;
            if quantity > original {
                return Err(ExchangeError::Protocol {
                    message: format!(
                        "indexed fills ({quantity}) exceed the order size ({original}) for {order_id}"
                    ),
                });
            }
            if matches!(update.status, OrderStatus::Filled) && quantity < original {
                return Err(ExchangeError::Transport {
                    message: format!(
                        "order {order_id} is filled but only {quantity}/{original} is indexed"
                    ),
                });
            }
        }
        let price = notional
            .checked_div(quantity)
            .ok_or_else(|| overflow("fill average price"))?;
        Ok(FillTotals {
            order_id,
            price,
            quantity,
            fee,
        })
    }

    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError> {
        const EVIDENCE_WINDOW_MS: u64 = 24 * 60 * 60 * 1000;
        let cloid = parse_cloid(&client_order_id.0).map_err(TransportError::into_exchange_error)?;
        let fills = self.fills_since(start_time.0).await?;
        let status = self
            .connection
            .order_status_by_cloid(self.connection.account(), cloid)
            .await
            .map_err(TransportError::into_exchange_error)?;

        let mut matching: Vec<&VenueFill> = fills
            .iter()
            .filter(|fill| fill.cloid == Some(cloid))
            .collect();
        if !matching.is_empty() {
            // Some fills for the same order may omit the cloid; include them
            // through the venue order id.
            let oids: std::collections::HashSet<u64> =
                matching.iter().map(|fill| fill.oid).collect();
            matching = fills
                .iter()
                .filter(|fill| fill.cloid == Some(cloid) || oids.contains(&fill.oid))
                .collect();
        }
        // Older fills may carry only the venue order id.
        if matching.is_empty() {
            if let Some(update) = &status {
                let oid = update.order.oid;
                matching = fills.iter().filter(|fill| fill.oid == oid).collect();
            }
        }

        if matching.is_empty() {
            match status.as_ref().map(|update| update.status) {
                Some(OrderStatus::Filled) => {
                    return Err(ExchangeError::Transport {
                        message: format!(
                            "Hyperliquid reports order {client_order_id} filled but its fills are not indexed yet"
                        ),
                    })
                }
                Some(OrderStatus::Open) | Some(OrderStatus::Triggered) => {
                    return Err(ExchangeError::Transport {
                        message: format!(
                            "Hyperliquid order {client_order_id} is still live; fill evidence is not conclusive"
                        ),
                    })
                }
                Some(status) if status.is_finished() => return Ok(None),
                Some(_) => {
                    return Err(ExchangeError::Transport {
                        message: format!(
                            "Hyperliquid order {client_order_id} status is not final; fill evidence is not conclusive"
                        ),
                    })
                }
                None => {
                    // Unknown cloid: consult order history before concluding
                    // that the order never existed.
                    let history = self
                        .connection
                        .historical_orders(self.connection.account())
                        .await
                        .map_err(TransportError::into_exchange_error)?;
                    if let Some(update) = history
                        .iter()
                        .find(|update| update.order.cloid == Some(cloid))
                    {
                        return match update.status {
                            OrderStatus::Filled | OrderStatus::Open | OrderStatus::Triggered => {
                                Err(ExchangeError::Transport {
                                    message: format!(
                                        "Hyperliquid order {client_order_id} is not final; fill evidence is not conclusive"
                                    ),
                                })
                            }
                            _ => Ok(None),
                        };
                    }
                    if now_ms().saturating_sub(start_time.0) <= EVIDENCE_WINDOW_MS {
                        return Ok(None);
                    }
                    return Err(ExchangeError::Transport {
                        message: format!(
                            "order {client_order_id} is outside the retained history window; fill evidence is unavailable"
                        ),
                    });
                }
            }
        }

        let (quantity, notional, fee) = aggregate_fees(&matching, self.spot.as_ref())?;
        if let Some(update) = &status {
            if quantity > update.order.orig_sz {
                return Err(ExchangeError::Protocol {
                    message: format!(
                        "indexed fills ({quantity}) exceed the order size ({}) for {client_order_id}",
                        update.order.orig_sz
                    ),
                });
            }
            let expected = if matches!(update.status, OrderStatus::Filled) {
                update.order.orig_sz
            } else {
                update
                    .order
                    .orig_sz
                    .checked_sub(update.order.sz)
                    .ok_or_else(|| overflow("executed order quantity"))?
            };
            if matches!(update.status, OrderStatus::Open | OrderStatus::Triggered)
                || quantity < expected
            {
                return Err(ExchangeError::Transport {
                    message: format!(
                        "order {client_order_id} is not final or only {quantity}/{expected} is indexed"
                    ),
                });
            }
        }
        let mut order_ids: Vec<u64> = Vec::new();
        for fill in &matching {
            if !order_ids.contains(&fill.oid) {
                order_ids.push(fill.oid);
            }
        }
        let realized_pnl = matching.iter().try_fold(Decimal::ZERO, |acc, fill| {
            acc.checked_add(fill.closed_pnl)
                .ok_or_else(|| overflow("realized pnl"))
        })?;
        Ok(Some(ClientOrderFill {
            fill_ids: matching.iter().map(|fill| fill.tid).collect(),
            client_order_id,
            order_ids,
            price: notional
                .checked_div(quantity)
                .ok_or_else(|| overflow("fill average price"))?,
            quantity,
            fee,
            realized_pnl: Some(realized_pnl),
            last_filled_at: matching.iter().map(|fill| Timestamp(fill.time)).max(),
        }))
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        self.validate_symbol(symbol)?;
        let orders = self
            .connection
            .open_orders(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(orders
            .into_iter()
            .filter(|order| order.coin == self.market)
            .map(|order| OpenOrderSnapshot {
                // Orders without a client id still belong in the inventory;
                // cancellation works by venue order id.
                client_order_id: order
                    .cloid
                    .map(|cloid| ClientOrderId::new(format!("{cloid}")))
                    .unwrap_or_else(|| ClientOrderId::new(String::new())),
                order_id: order.oid,
                coin: order.coin,
                side: order_side(order.side),
                size: order.sz,
                reduce_only: order.reduce_only,
                is_trigger: order.is_trigger.unwrap_or(false),
                trigger_price: order.trigger_px,
                // Carried verbatim from the venue. Hyperliquid currently
                // reports `isPositionTpsl: false` for API-created
                // `positionTpsl` orders (confirmed on testnet), so
                // protection is identified by cloid + trigger + reduce-only.
                is_position_tpsl: order.is_position_tpsl.unwrap_or(false),
            })
            .collect())
    }

    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, ExchangeError> {
        self.validate_symbol(symbol)?;
        if self.spot.is_some() {
            return Err(invalid("native reduce-only TP/SL requires a perpetual"));
        }
        let spec = *self.resolve_market().await?;
        if size_decimals != spec.sz_decimals {
            return Err(ExchangeError::MalformedInput {
                message: format!(
                    "protection size precision {size_decimals} does not match the venue's {} for {}",
                    spec.sz_decimals, self.market
                ),
            });
        }
        let closing_side = direction == Direction::Short;
        let size =
            quantity.round_dp_with_strategy(u32::from(spec.sz_decimals), RoundingStrategy::ToZero);
        if size <= Decimal::ZERO {
            return Err(invalid("protection quantity rounds to zero"));
        }
        let round_trigger = |price| spec.protection_trigger(direction, price);
        let stop_price = round_trigger(request.stop.price)?;
        let stop_id = request.stop.client_order_id.unwrap_or_else(|| {
            ClientOrderId::new(crate::client_order_id(&format!("{trade_id}:stop")))
        });
        let target = request
            .target
            .map(|target| {
                let price = round_trigger(target.price)?;
                if price == stop_price {
                    return Err(invalid(
                        "stop and target coincide after venue price rounding",
                    ));
                }
                if (closing_side && price > stop_price) || (!closing_side && price < stop_price) {
                    return Err(invalid(
                        "stop and target are on the wrong side of each other for this direction",
                    ));
                }
                let id = target.client_order_id.unwrap_or_else(|| {
                    ClientOrderId::new(crate::client_order_id(&format!("{trade_id}:target")))
                });
                if id == stop_id {
                    return Err(invalid(
                        "stop and target must have distinct client order ids",
                    ));
                }
                Ok((price, id))
            })
            .transpose()?;

        let trigger = |tpsl: TpSl, price: Decimal, id: &ClientOrderId| {
            let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
            Ok::<OrderRequest, ExchangeError>(OrderRequest {
                asset: spec.asset,
                is_buy: closing_side,
                limit_px: price,
                sz: size,
                reduce_only: true,
                order_type: OrderTypePlacement::Trigger {
                    is_market: true,
                    trigger_px: price,
                    tpsl,
                },
                cloid,
            })
        };

        let mut orders = vec![trigger(TpSl::Sl, stop_price, &stop_id)?];
        if let Some((price, id)) = &target {
            orders.push(trigger(TpSl::Tp, *price, id)?);
        }
        let legs = orders.len();
        let statuses = self
            .submit_orders(BatchOrder {
                orders,
                grouping: OrderGrouping::PositionTpsl,
                builder: None,
            })
            .await?;

        if statuses.len() != legs {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "protection batch returned {} statuses for {legs} orders (stop {stop_id})",
                    statuses.len()
                ),
            });
        }
        let mut executed = Vec::new();
        for (index, status) in statuses.iter().enumerate() {
            let leg = if index == 0 { "stop" } else { "target" };
            match status {
                OrderResponseStatus::Error(reason) => {
                    return Err(TransportError::Venue {
                        message: format!(
                            "protection {leg} leg rejected: {reason} (stop {stop_id})"
                        ),
                    }
                    .into_exchange_error())
                }
                OrderResponseStatus::Filled { .. } => executed.push(leg),
                OrderResponseStatus::Resting { .. }
                | OrderResponseStatus::WaitingForTrigger
                | OrderResponseStatus::WaitingForFill
                | OrderResponseStatus::Success => {}
            }
        }
        if !executed.is_empty() {
            let position = self.position_size(symbol).await?;
            return Err(ExchangeError::Ambiguous {
                message: format!(
                    "protection leg(s) {executed:?} executed immediately; position={position}; reconcile stop {stop_id}"
                ),
            });
        }

        // Verify that each requested trigger is resting.
        let mut visible = false;
        for _ in 0..10 {
            let open = self.open_orders(symbol).await?;
            let resting = |price, id: &ClientOrderId| {
                open.iter().any(|order| {
                    order.client_order_id == *id
                        && order.reduce_only
                        && order.is_trigger
                        && order.trigger_price == Some(price)
                        && order.side == order_side(protection_side(direction))
                })
            };
            visible = resting(stop_price, &stop_id)
                && target
                    .as_ref()
                    .is_none_or(|(price, id)| resting(*price, id));
            if visible {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        if !visible {
            return Err(ExchangeError::Ambiguous {
                message: format!("protection accepted but not visible yet (stop {stop_id})"),
            });
        }

        Ok(ProtectionOrderIds {
            stop: stop_id,
            target: target.map(|(_, id)| id),
        })
    }

    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, ExchangeError> {
        self.validate_symbol(symbol)?;
        let mut wanted = Vec::with_capacity(client_order_ids.len());
        let mut by_oid = std::collections::HashMap::new();
        for id in client_order_ids {
            let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
            wanted.push(cloid);
            if let Some(update) = self
                .connection
                .order_status_by_cloid(self.connection.account(), cloid)
                .await
                .map_err(TransportError::into_exchange_error)?
            {
                by_oid.insert(update.order.oid, cloid);
            }
        }
        let fills = self.fills_since(start_time.0).await?;
        Ok(fills
            .into_iter()
            .filter(|fill| fill.coin == self.market)
            .filter(|fill| {
                fill.cloid
                    .map(|cloid| wanted.contains(&cloid))
                    .unwrap_or(false)
                    || by_oid.contains_key(&fill.oid)
            })
            .filter_map(|fill| {
                let cloid = fill.cloid.or_else(|| by_oid.get(&fill.oid).copied())?;
                Some(ProtectiveFill {
                    tid: fill.tid,
                    client_order_id: ClientOrderId::new(format!("{cloid}")),
                    order_id: fill.oid,
                    price: fill.px,
                    size: fill.sz,
                    fee: fill.fee,
                    closed_pnl: fill.closed_pnl,
                    time: Timestamp(fill.time),
                    price_source: ExitPriceSource::VenueFill,
                    trigger_candle: None,
                })
            })
            .collect())
    }

    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<FundingCharge>, ExchangeError> {
        self.validate_symbol(symbol)?;
        if self.spot.is_some() {
            return Ok(Vec::new());
        }
        let updates = self
            .connection
            .user_funding(self.connection.account(), start_time.0, end_time.0)
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(updates
            .into_iter()
            .filter(|update| update.delta.coin == self.market)
            .map(|update| FundingCharge {
                charge_time: Timestamp(update.time),
                amount: -update.delta.usdc,
            })
            .collect())
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<(), ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        let open = self.open_orders(symbol).await?;
        if !open.iter().any(|order| order.order_id == order_id.0) {
            // Absent from the open inventory: it may already be filled or
            // cancelled. Only treat it as done when the venue agrees.
            match self
                .connection
                .order_status_by_oid(self.connection.account(), order_id.0)
                .await
                .map_err(TransportError::into_exchange_error)?
            {
                Some(update) if update.status.is_finished() => return Ok(()),
                None => return Ok(()),
                Some(_) => {}
            }
        }

        let statuses = self
            .submit(Action::Cancel(BatchCancel {
                cancels: vec![Cancel {
                    asset: spec.asset,
                    oid: order_id.0,
                }],
                fast: false,
            }))
            .await
            .map(|response| match response {
                OkResponse::Cancel { statuses } => statuses,
                _ => Vec::new(),
            })?;
        let status_error = validate_cancel_statuses(&statuses, 1, "cancel_order")?;
        match self.wait_orders_gone(&[order_id.0]).await {
            Ok(()) => Ok(()),
            Err(error) => Err(merge_cancel_error(error, status_error)),
        }
    }

    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        self.validate_symbol(symbol)?;
        if client_order_ids.is_empty() {
            return Ok(());
        }
        let spec = *self.resolve_market().await?;
        let mut cancels = Vec::with_capacity(client_order_ids.len());
        let mut cloids = Vec::with_capacity(client_order_ids.len());
        for id in client_order_ids {
            let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
            cloids.push(cloid);
            cancels.push(CancelByCloid {
                asset: u32::try_from(spec.asset).map_err(|_| ExchangeError::MalformedInput {
                    message: "asset index out of range".to_string(),
                })?,
                cloid,
            });
        }
        let statuses = self
            .submit(Action::CancelByCloid(BatchCancelCloid {
                cancels,
                fast: false,
            }))
            .await
            .map(|response| match response {
                OkResponse::Cancel { statuses } => statuses,
                _ => Vec::new(),
            })?;
        let status_error =
            validate_cancel_statuses(&statuses, cloids.len(), "cancel_by_client_order_ids")?;
        match self.wait_cloids_finished(&cloids).await {
            Ok(()) => Ok(()),
            Err(error) => Err(merge_cancel_error(error, status_error)),
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&Symbol>) -> Result<(), ExchangeError> {
        if let Some(symbol) = symbol {
            self.validate_symbol(symbol)?;
        } else {
            // `frontendOpenOrders` only covers the main DEX; refusing an active
            // HIP-3 state avoids claiming an account-wide cancel we cannot see.
            self.ensure_no_hip3_exposure().await?;
        }
        let spec = *self.resolve_market().await?;
        let open = match symbol {
            Some(symbol) => self.open_orders(symbol).await?,
            None => self
                .all_open_orders()
                .await?
                .into_iter()
                .map(|order| OpenOrderSnapshot {
                    client_order_id: order
                        .cloid
                        .map(|cloid| ClientOrderId::new(format!("{cloid}")))
                        .unwrap_or_else(|| ClientOrderId::new(String::new())),
                    order_id: order.oid,
                    coin: order.coin,
                    side: order_side(order.side),
                    size: order.sz,
                    reduce_only: order.reduce_only,
                    is_trigger: order.is_trigger.unwrap_or(false),
                    trigger_price: order.trigger_px,
                    is_position_tpsl: order.is_position_tpsl.unwrap_or(false),
                })
                .collect(),
        };
        if open.is_empty() {
            return Ok(());
        }

        let mut assets = std::collections::HashMap::new();
        let mut cancels = Vec::with_capacity(open.len());
        for order in &open {
            let asset = if order.coin == self.market {
                spec.asset
            } else if let Some(asset) = assets.get(&order.coin) {
                *asset
            } else {
                let asset = self.asset_index_for(&order.coin).await?;
                assets.insert(order.coin.clone(), asset);
                asset
            };
            cancels.push(Cancel {
                asset,
                oid: order.order_id,
            });
        }
        let targets: Vec<u64> = open.iter().map(|order| order.order_id).collect();
        let statuses = self
            .submit(Action::Cancel(BatchCancel {
                cancels,
                fast: false,
            }))
            .await
            .map(|response| match response {
                OkResponse::Cancel { statuses } => statuses,
                _ => Vec::new(),
            })?;
        let status_error = validate_cancel_statuses(&statuses, targets.len(), "cancel_all_orders")?;
        match self.wait_orders_gone(&targets).await {
            Ok(()) => Ok(()),
            Err(error) => Err(merge_cancel_error(error, status_error)),
        }
    }

    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        let (state, figures) = self.load_account().await?;
        let positions = positions_from(&state)?;
        Ok(AccountSnapshot {
            account_value: figures.equity,
            margin_used: figures.used_margin,
            notional: state.margin_summary.total_ntl_pos,
            unrealized_pnl: figures.unrealized_pnl,
            open_positions: u32::try_from(positions.len()).unwrap_or(u32::MAX),
            as_of: Timestamp(state.time),
            source: AccountSource::Venue,
        })
    }
}

/// Normalized account figures used by the three account reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AccountFigures {
    equity: Decimal,
    available_margin: Decimal,
    used_margin: Decimal,
    withdrawable: Decimal,
    unrealized_pnl: Decimal,
}

/// Unified accounts keep the collateral on the spot ledger: the spot USDC
/// total is the equity base (perp `accountValue` is only the margin currently
/// allocated from it), and the unrealized perp P&L is not yet reflected in the
/// spot balance.
fn unified_figures(
    spot_total: Decimal,
    spot_hold: Decimal,
    used_margin: Decimal,
    unrealized_pnl: Decimal,
    maintenance: Option<Decimal>,
) -> Result<AccountFigures, ExchangeError> {
    if spot_total < Decimal::ZERO
        || spot_hold < Decimal::ZERO
        || spot_hold > spot_total
        || used_margin < Decimal::ZERO
        || maintenance.is_some_and(|available| available < Decimal::ZERO)
    {
        return Err(invalid("invalid unified account collateral"));
    }
    let equity = spot_total
        .checked_add(unrealized_pnl)
        .ok_or_else(|| overflow("unified equity"))?;
    let free = spot_total
        .checked_sub(spot_hold)
        .ok_or_else(|| overflow("unified free collateral"))?;
    let withdrawable = match maintenance {
        Some(amount) => amount.min(free),
        None if free.is_zero() => Decimal::ZERO,
        None => return Err(invalid("unified USDC maintenance availability is missing")),
    };
    // Report the tighter of the independent venue constraints. The unified
    // hold already accounts for reserved margin, so subtracting both would
    // charge the same collateral twice.
    let available_margin = equity
        .checked_sub(used_margin)
        .ok_or_else(|| overflow("unified available margin"))?
        .min(withdrawable)
        .max(Decimal::ZERO);
    Ok(AccountFigures {
        equity,
        available_margin,
        used_margin,
        withdrawable,
        unrealized_pnl,
    })
}

fn position_size_from(state: &ClearinghouseState, market: &str) -> Option<Decimal> {
    state
        .asset_positions
        .iter()
        .find(|entry| entry.position.coin == market)
        .map(|entry| entry.position.szi)
}

/// A non-main `perpDexStates` entry carries account state when it is not the
/// empty `{totalVaultEquity: "0.0"}` placeholder.
fn hip3_state_is_active(entry: &serde_json::Value) -> bool {
    entry
        .as_object()
        .map(|object| object.keys().any(|key| key != "totalVaultEquity"))
        .unwrap_or(false)
}

fn positions_from(state: &ClearinghouseState) -> Result<Vec<Position>, ExchangeError> {
    state
        .asset_positions
        .iter()
        .filter(|entry| !entry.position.szi.is_zero())
        .map(|entry| {
            let position = &entry.position;
            let size = position.szi.abs();
            let mark_price = if size.is_zero() {
                position.entry_px.unwrap_or_default()
            } else {
                position
                    .position_value
                    .abs()
                    .checked_div(size)
                    .ok_or_else(|| overflow("position mark price"))?
            };
            Ok(Position {
                symbol: Symbol::from(position.coin.clone()),
                direction: if position.szi > Decimal::ZERO {
                    Direction::Long
                } else {
                    Direction::Short
                },
                quantity: size,
                average_entry: position.entry_px.unwrap_or_default(),
                mark_price,
                liquidation_price: position.liquidation_px,
            })
        })
        .collect()
}

fn candle_interval(timeframe: &Timeframe) -> Result<(CandleInterval, u64), ExchangeError> {
    let interval: CandleInterval = timeframe
        .0
        .parse()
        .map_err(|_| invalid("invalid candle interval"))?;
    if matches!(interval, CandleInterval::OneMonth) {
        return Err(invalid("calendar months are not fixed-duration bars"));
    }
    let step = u64::try_from(interval.to_duration().as_millis())
        .map_err(|_| invalid("candle interval overflow"))?;
    Ok((interval, step))
}

fn validate_bar(
    bar: &hypersdk::hypercore::types::Candle,
    market: &str,
    timeframe: &Timeframe,
    step: u64,
) -> Result<(), ExchangeError> {
    let duration = bar.close_time.checked_sub(bar.open_time);
    if bar.coin != market
        || bar.interval != timeframe.0
        || !(duration == Some(step - 1) || duration == Some(step))
        || bar.low <= Decimal::ZERO
        || bar.high < bar.open.max(bar.close)
        || bar.low > bar.open.min(bar.close)
        || bar.volume < Decimal::ZERO
    {
        return Err(ExchangeError::Protocol {
            message: "invalid candle provenance, duration or OHLCV".into(),
        });
    }
    Ok(())
}

#[async_trait]
impl MarketDataStream for HyperliquidAdapter {
    async fn subscribe_candles(
        &self,
        symbol: &Symbol,
        timeframe: Timeframe,
    ) -> Result<mpsc::Receiver<Candle>, ExchangeError> {
        self.subscribe_candles_with_state(symbol, timeframe)
            .await
            .map(|(receiver, _)| receiver)
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_candle_stream(
    connection: HyperliquidConnection,
    market: String,
    symbol: Symbol,
    timeframe: Timeframe,
    interval: CandleInterval,
    duration_ms: u64,
    lease: SubscriptionLease,
    mut incoming: mpsc::Receiver<Incoming>,
    mut connection_state: watch::Receiver<ConnectionState>,
    sender: mpsc::Sender<Candle>,
    state: watch::Sender<MarketDataState>,
) {
    // The lease keeps the venue subscription alive; dropping it unsubscribes.
    let _lease = lease;
    let mut last_open: Option<u64> = None;
    let mut needs_resync = true;
    let mut connects = connection.health().connects;

    loop {
        if needs_resync {
            let _ = state.send(MarketDataState::GapFilling);
            let to = now_ms();
            let expected_last = last_open.map(|last| {
                let elapsed = to.saturating_sub(last) / duration_ms;
                last.saturating_add(elapsed.saturating_sub(1).saturating_mul(duration_ms))
            });
            if let Err(error) = resync_candles(
                &connection,
                &market,
                interval,
                duration_ms,
                last_open,
                to,
                expected_last,
                &mut last_open,
                &symbol,
                &timeframe,
                &sender,
            )
            .await
            {
                let _ = state.send(MarketDataState::Degraded(error));
                return;
            }
            needs_resync = false;
            connects = connection.health().connects;
            let _ = state.send(MarketDataState::Live);
        }

        tokio::select! {
            _ = sender.closed() => return,
            changed = connection_state.changed() => {
                if changed.is_err() {
                    return;
                }
                if *connection_state.borrow_and_update() == ConnectionState::Disconnected {
                    let _ = state.send(MarketDataState::Connecting);
                } else if connection.health().connects != connects {
                    needs_resync = true;
                }
            }
            message = incoming.recv() => {
                let Some(message) = message else {
                    return;
                };
                let Incoming::Candle(candle) = message else {
                    continue;
                };
                if let Err(error) = validate_bar(&candle, &market, &timeframe, duration_ms) {
                    let _ = state.send(MarketDataState::Degraded(error.to_string()));
                    return;
                }
                if candle.close_time > now_ms() {
                    if last_open.is_some_and(|last| candle.open_time > last.saturating_add(duration_ms)) {
                        needs_resync = true;
                    }
                    continue;
                }
                if let Some(last) = last_open {
                    let expected = last.saturating_add(duration_ms);
                    if candle.open_time < expected {
                        continue;
                    }
                    if candle.open_time > expected {
                        let _ = state.send(MarketDataState::GapFilling);
                        let expected_last = candle.open_time.saturating_sub(duration_ms);
                        if let Err(error) = resync_candles(
                            &connection,
                            &market,
                            interval,
                            duration_ms,
                            last_open,
                            candle.open_time.saturating_sub(1),
                            Some(expected_last),
                            &mut last_open,
                            &symbol,
                            &timeframe,
                            &sender,
                        )
                        .await
                        {
                            let _ = state.send(MarketDataState::Degraded(error));
                            return;
                        }
                        let _ = state.send(MarketDataState::Live);
                    }
                }
                let open_time = candle.open_time;
                if sender
                    .send(domain_candle(&symbol, &timeframe, candle))
                    .await
                    .is_err()
                {
                    return;
                }
                last_open = Some(open_time);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn resync_candles(
    connection: &HyperliquidConnection,
    market: &str,
    interval: CandleInterval,
    duration_ms: u64,
    last_open: Option<u64>,
    to: u64,
    expected_last: Option<u64>,
    last: &mut Option<u64>,
    symbol: &Symbol,
    timeframe: &Timeframe,
    sender: &mpsc::Sender<Candle>,
) -> Result<(), String> {
    let from = match last_open {
        Some(open) => open.saturating_add(duration_ms),
        None => to.saturating_sub(duration_ms.saturating_mul(5)),
    };
    if last_open.is_some() && last_open == expected_last {
        return Ok(());
    }
    if from > to {
        return match expected_last {
            Some(expected) => Err(format!("candle snapshot cannot cover {expected}")),
            None => Ok(()),
        };
    }
    let candles = connection
        .candle_snapshot(market, interval, from, to)
        .await
        .map_err(|error| error.to_string())?;
    let now = now_ms();
    let mut bars: Vec<_> = candles
        .into_iter()
        .filter(|candle| {
            candle.open_time >= from && candle.open_time <= to && candle.close_time <= now
        })
        .collect();
    bars.sort_by_key(|candle| candle.open_time);

    for candle in bars {
        validate_bar(&candle, market, timeframe, duration_ms).map_err(|error| error.to_string())?;
        if let Some(previous) = *last {
            let expected = previous.saturating_add(duration_ms);
            if candle.open_time > expected {
                return Err(format!("unresolved candle gap before {}", candle.open_time));
            }
            if candle.open_time < expected {
                continue;
            }
        }
        let open_time = candle.open_time;
        if sender
            .send(domain_candle(symbol, timeframe, candle))
            .await
            .is_err()
        {
            return Err("candle consumer dropped".to_string());
        }
        *last = Some(open_time);
    }

    if let Some(expected) = expected_last {
        match *last {
            Some(value) if value >= expected => {}
            _ => return Err(format!("candle snapshot did not cover through {expected}")),
        }
    }
    Ok(())
}

fn domain_candle(
    symbol: &Symbol,
    timeframe: &Timeframe,
    candle: hypersdk::hypercore::types::Candle,
) -> Candle {
    Candle {
        symbol: symbol.clone(),
        timeframe: timeframe.clone(),
        open_time: Timestamp(candle.open_time),
        close_time: Timestamp(candle.close_time),
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: candle.volume,
        source: PriceSource("hyperliquid".to_string()),
        observed_at: Timestamp(now_ms()),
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
    use hypersdk::hypercore::types::{Candle as VenueCandle, FillDirection};
    use serde_json::json;

    fn venue_fill(oid: u64, px: &str, sz: &str, fee: &str) -> VenueFill {
        VenueFill {
            coin: "BTC".to_string(),
            px: px.parse().unwrap(),
            sz: sz.parse().unwrap(),
            side: Side::Bid,
            time: 1_700_000_000_000,
            start_position: Decimal::ZERO,
            dir: FillDirection::OpenLong,
            closed_pnl: Decimal::ZERO,
            hash: "0x0".to_string(),
            oid,
            crossed: true,
            fee: fee.parse().unwrap(),
            tid: oid,
            cloid: None,
            fee_token: "USDC".to_string(),
            builder_fee: None,
            liquidation: None,
        }
    }

    #[test]
    fn clock_skew_alarm_ignores_round_trip_latency_and_flags_real_offsets() {
        // A 3 s round trip with an in-sync venue is latency, not skew.
        let (skew, outside) = clock_skew_estimate(10_000, 10_000, 13_000, 1_000);
        assert!(!outside);
        assert!(skew.abs() <= 1_500);
        // The venue answered within the round trip but its time lies beyond
        // the tolerance on either side of it.
        assert!(clock_skew_estimate(14_001, 10_000, 13_000, 1_000).1);
        assert!(clock_skew_estimate(8_999, 10_000, 13_000, 1_000).1);
        assert!(!clock_skew_estimate(14_000, 10_000, 13_000, 1_000).1);
        assert!(!clock_skew_estimate(9_000, 10_000, 13_000, 1_000).1);
        // Signed estimate: venue ahead is positive, behind is negative.
        assert!(clock_skew_estimate(12_000, 10_000, 10_000, 1_000).0 > 0);
        assert!(clock_skew_estimate(8_000, 10_000, 10_000, 1_000).0 < 0);
    }

    #[test]
    fn unified_account_equity_includes_spot_collateral_once() {
        let figures = unified_figures(
            Decimal::from_str_exact("988.672247").unwrap(),
            Decimal::from_str_exact("12.130923").unwrap(),
            Decimal::from_str_exact("12.130923").unwrap(),
            Decimal::from_str_exact("-0.001196").unwrap(),
            Some(Decimal::from(1_000)),
        )
        .unwrap();
        assert_eq!(
            figures.equity,
            Decimal::from_str_exact("988.671051").unwrap()
        );
        assert_eq!(
            figures.available_margin,
            Decimal::from_str_exact("976.540128").unwrap()
        );
        assert_eq!(
            figures.withdrawable,
            Decimal::from_str_exact("976.541324").unwrap()
        );
        assert_eq!(
            figures.used_margin,
            Decimal::from_str_exact("12.130923").unwrap()
        );
        assert_eq!(
            figures.unrealized_pnl,
            Decimal::from_str_exact("-0.001196").unwrap()
        );
    }

    #[test]
    fn precision_and_book_inputs_are_validated_without_panicking() {
        assert!(validate_sz_decimals(5, "BTC").is_ok());
        assert!(validate_sz_decimals(28, "BTC").is_ok());
        assert!(validate_sz_decimals(29, "BTC").is_err());
        assert!(validate_sz_decimals(200, "BTC").is_err());
        assert!(validate_sz_decimals(-1, "BTC").is_err());

        let ordered = vec![
            (Decimal::from(100), Decimal::ONE),
            (Decimal::from(99), Decimal::ONE),
        ];
        assert!(validate_book_side(&ordered, true).is_ok());
        let unordered = vec![
            (Decimal::from(99), Decimal::ONE),
            (Decimal::from(100), Decimal::ONE),
        ];
        assert!(validate_book_side(&unordered, true).is_err());
        assert!(validate_book_side(&[(Decimal::ZERO, Decimal::ONE)], true).is_err());
        assert!(validate_book_side(&[(Decimal::ONE, Decimal::NEGATIVE_ONE)], false).is_err());
    }

    #[test]
    fn fill_aggregation_rejects_unexpected_fee_tokens_and_overflow() {
        let mut fill = venue_fill(1, "100", "1", "0.01");
        fill.fee_token = "HYPE".to_string();
        assert!(matches!(
            aggregate_fees(&[&fill], None),
            Err(ExchangeError::Protocol { .. })
        ));

        let huge = venue_fill(2, "79228162514264337593543950335", "2", "0");
        assert!(aggregate_fees(&[&huge], None).is_err());
    }

    #[test]
    fn hip3_state_and_cancel_statuses_are_classified() {
        assert!(!hip3_state_is_active(&json!({})));
        assert!(!hip3_state_is_active(&json!({
            "totalVaultEquity": "0.0"
        })));
        assert!(hip3_state_is_active(&json!({
            "clearinghouseState": {}
        })));

        assert!(validate_cancel_statuses(&[], 0, "test").unwrap().is_none());
        assert!(validate_cancel_statuses(&[], 1, "test").is_err());
        let error =
            validate_cancel_statuses(&[OrderResponseStatus::Error("nope".to_string())], 1, "test")
                .unwrap();
        assert_eq!(error.as_deref(), Some("nope"));
    }

    #[test]
    fn symbols_are_validated_against_the_adapter_market() {
        let canonical = Symbol::new("BTC-PERP", "testnet", "perp");
        assert!(validate_market_symbol("BTC", false, &canonical).is_ok());
        let plain = Symbol::from("BTC");
        assert!(validate_market_symbol("BTC", false, &plain).is_ok());

        let other_market = Symbol::from("ETH");
        assert!(validate_market_symbol("BTC", false, &other_market).is_err());
        let other_network = Symbol::new("BTC-PERP", "mainnet", "perp");
        assert!(validate_market_symbol("BTC", false, &other_network).is_err());
        let spot = Symbol::new("BTC-PERP", "testnet", "spot");
        assert!(validate_market_symbol("BTC", false, &spot).is_err());
    }

    #[test]
    fn venue_precision_matches_the_reference_rounding() {
        assert_eq!(tick_size_for(5), Decimal::new(1, 1));
        assert_eq!(tick_size_for(4), Decimal::new(1, 2));
        assert_eq!(step_size_for(5), Decimal::new(1, 5));
        assert!(tick_size_for(0) > Decimal::ZERO);
        assert!(tick_size_for(8) > Decimal::ZERO);
    }

    #[test]
    fn closed_candles_map_all_fields_and_keep_provenance() {
        let symbol = Symbol::new("BTC-PERP", "testnet", "perp");
        let timeframe = Timeframe("5m".to_string());
        let candle = domain_candle(
            &symbol,
            &timeframe,
            VenueCandle {
                open_time: 1_600_000_000_000,
                close_time: 1_600_000_300_000,
                coin: "BTC".to_string(),
                interval: "5m".to_string(),
                open: Decimal::from(100),
                high: Decimal::from(101),
                low: Decimal::from(99),
                close: Decimal::from(100),
                volume: Decimal::from(12),
                num_trades: 5,
            },
        );
        assert_eq!(candle.symbol, symbol);
        assert_eq!(candle.timeframe, timeframe);
        assert_eq!(candle.open_time, Timestamp(1_600_000_000_000));
        assert_eq!(candle.close_time, Timestamp(1_600_000_300_000));
        assert_eq!(candle.open, Decimal::from(100));
        assert_eq!(candle.volume, Decimal::from(12));
        assert_eq!(candle.source, PriceSource("hyperliquid".to_string()));
        assert!(candle.observed_at.0 > 0);
    }

    #[test]
    fn fill_aggregation_is_volume_weighted_and_sums_fees() {
        let first = venue_fill(42, "100", "1", "0.05");
        let second = venue_fill(42, "102", "1", "0.05");
        let fills = vec![&first, &second];
        let (quantity, notional, fee) = aggregate_fees(&fills, None).unwrap();
        assert_eq!(quantity, Decimal::from(2));
        assert_eq!(notional, Decimal::from(202));
        assert_eq!(fee, Decimal::from_str_exact("0.1").unwrap());
        assert_eq!(notional / quantity, Decimal::from(101));
    }

    #[test]
    fn position_size_prefers_the_signed_size_of_the_market() {
        // Exercised indirectly through the adapter; this guards the sign
        // contract (long positive, short negative).
        let state = test_clearinghouse_state();
        assert_eq!(position_size_from(&state, "BTC"), Some(Decimal::from(2)));
        assert_eq!(position_size_from(&state, "ETH"), None);
    }

    fn test_clearinghouse_state() -> ClearinghouseState {
        ClearinghouseState {
            margin_summary: hypersdk::hypercore::types::MarginSummary {
                account_value: Decimal::from(1000),
                total_ntl_pos: Decimal::ZERO,
                total_raw_usd: Decimal::from(1000),
                total_margin_used: Decimal::ZERO,
            },
            cross_margin_summary: hypersdk::hypercore::types::MarginSummary {
                account_value: Decimal::from(1000),
                total_ntl_pos: Decimal::ZERO,
                total_raw_usd: Decimal::from(1000),
                total_margin_used: Decimal::ZERO,
            },
            cross_maintenance_margin_used: Decimal::ZERO,
            withdrawable: Decimal::from(900),
            asset_positions: vec![hypersdk::hypercore::types::AssetPosition {
                position_type: hypersdk::hypercore::types::PositionType::OneWay,
                position: hypersdk::hypercore::types::PositionData {
                    coin: "BTC".to_string(),
                    szi: Decimal::from(2),
                    leverage: hypersdk::hypercore::types::Leverage {
                        leverage_type: hypersdk::hypercore::types::LeverageType::Isolated,
                        value: 2,
                        raw_usd: None,
                    },
                    entry_px: Some(Decimal::from(100)),
                    position_value: Decimal::from(200),
                    unrealized_pnl: Decimal::from(4),
                    return_on_equity: Decimal::ZERO,
                    liquidation_px: None,
                    margin_used: Decimal::from(100),
                    max_leverage: 10,
                    cum_funding: hypersdk::hypercore::types::CumulativeFunding {
                        all_time: Decimal::ZERO,
                        since_open: Decimal::ZERO,
                        since_change: Decimal::ZERO,
                    },
                },
            }],
            time: 1_700_000_000_000,
        }
    }
}
