//! The `trace/v1` parity schema.
//!
//! This is the canonical event record exchanged by the reproducible gap
//! harness (`ARCHITECTURE.md` §15): the reference oracle (`sampleBot`) and the
//! Rust engine both emit newline-delimited JSON in this format, and
//! `cargo xtask gap` diffs the two streams.
//!
//! Wire-format decisions that must not change without a schema-version bump:
//!
//! * `Decimal` fields serialize as JSON **strings** (`"1.5"`), never numbers.
//! * Timestamps are integer **milliseconds since the Unix epoch**.
//! * `event_id` is a monotonic, deterministic integer (the total order key).
//! * `kind` is the discriminator (internally tagged), `category` is a
//!   derived routing hint stored redundantly and checked by [`TraceEvent::validate`].
//! * Field order is declaration order, so serialization is deterministic and
//!   byte-comparable.

use core::fmt;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// The wire identifier for this schema version.
pub const TRACE_SCHEMA: &str = "trace/v1";

/// Producer of a trace. The comparator ignores this field when diffing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Engine {
    /// The reference oracle: the existing NestJS `sampleBot` in paper replay.
    Samplebot,
    /// The Rust engine under test.
    Roboperp,
}

/// Routing hint grouping events for the per-category gap report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    /// Raw fills (entry/exit/protective).
    Fill,
    /// Hourly funding charges.
    Funding,
    /// Journal events (`OPEN`/`CLOSE`/`REDUCE`) and capital epochs.
    Journal,
    /// Account-wide portfolio guard decisions.
    Risk,
    /// Reconciliation state transitions.
    Safety,
    /// Strategy evaluation (signals and error classifications).
    Eval,
}

impl Category {
    /// Wire name (snake_case), used by the gap report.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Fill => "fill",
            Self::Funding => "funding",
            Self::Journal => "journal",
            Self::Risk => "risk",
            Self::Safety => "safety",
            Self::Eval => "eval",
        }
    }
}

/// Execution mode. Paper and exchange ledgers never mix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Paper,
    Exchange,
}

/// Trade direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Long,
    Short,
}

/// Provenance of an exit reference price.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitPriceSource {
    TradeOhlc,
    VenueFill,
    Unknown,
}

/// Provenance of a quote used for entry sizing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteSource {
    Book,
    FillDerived,
}

/// Provenance of account/exposure figures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountSource {
    Venue,
    Journal,
}

/// Canonical candle identifier: `{market}|{timeframe}|{open_time_ms}`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CursorId(pub String);

/// Canonical instrument/network/product identifier (e.g. `BTC-PERP`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MarketId(pub String);

/// Strategy identifier from the installed catalog.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StrategyId(pub String);

/// Candle timeframe label (e.g. `"5m"`, `"15m"`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Timeframe(pub String);

/// Source label for market data (e.g. `"hyperliquid"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PriceSource(pub String);

/// Milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimestampMs(pub u64);

/// A closed candle snapshot. Source observation timestamps are preserved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandleSnapshot {
    pub market: MarketId,
    pub timeframe: Timeframe,
    pub open_time: TimestampMs,
    pub close_time: TimestampMs,
    #[serde(with = "rust_decimal::serde::str")]
    pub open: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub high: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub low: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub close: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub volume: Decimal,
    pub source: PriceSource,
    pub observed_at: TimestampMs,
}

/// Journal `OPEN`: a new position was opened.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenPayload {
    pub mode: Mode,
    pub market: MarketId,
    pub direction: Direction,
    #[serde(with = "rust_decimal::serde::str")]
    pub quantity: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub entry_price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub fee: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub notional: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub leverage: Decimal,
    /// Deterministic signal/intent id.
    pub signal_id: String,
    pub quote_source: QuoteSource,
    /// Last 15-minute candle that produced the signal.
    pub entry_15m: CandleSnapshot,
    /// Last 5-minute candle that produced the signal.
    pub entry_5m: CandleSnapshot,
    pub opened_at: TimestampMs,
}

/// Journal `CLOSE`: a position was fully closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosePayload {
    pub mode: Mode,
    pub market: MarketId,
    pub direction: Direction,
    #[serde(with = "rust_decimal::serde::str")]
    pub quantity: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub exit_price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub fee: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub realized_pnl: Decimal,
    /// Net funding over the position's life (signed: positive = paid).
    #[serde(with = "rust_decimal::serde::str")]
    pub funding_total: Decimal,
    pub exit_price_source: ExitPriceSource,
    /// The candle that triggered the close.
    pub trigger_candle: CandleSnapshot,
    pub closed_at: TimestampMs,
}

/// Journal `REDUCE`: a residual position after a partial exit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReducePayload {
    pub mode: Mode,
    pub market: MarketId,
    pub direction: Direction,
    #[serde(with = "rust_decimal::serde::str")]
    pub residual_quantity: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub exit_price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub fee: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub realized_pnl: Decimal,
    pub exit_price_source: ExitPriceSource,
    pub closed_at: TimestampMs,
}

/// A raw fill (entry, exit or protective).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillPayload {
    pub mode: Mode,
    pub market: MarketId,
    pub order_id: u64,
    pub client_order_id: Option<String>,
    #[serde(with = "rust_decimal::serde::str")]
    pub price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub quantity: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub fee: Decimal,
    /// `None` for entry fills; present for exit/protective fills.
    pub realized_pnl: Option<Decimal>,
    pub price_source: ExitPriceSource,
    pub filled_at: TimestampMs,
}

/// An hourly funding charge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingPayload {
    pub mode: Mode,
    pub market: MarketId,
    /// Exchange charge time (hourly boundary).
    pub charge_time: TimestampMs,
    /// Signed: positive means the position paid, negative means it received.
    #[serde(with = "rust_decimal::serde::str")]
    pub amount: Decimal,
}

/// Kind of a capital-allocation epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapitalEpochKind {
    Seed,
    Deposit,
    Withdrawal,
}

/// An append-only capital allocation epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapitalEpochPayload {
    pub epoch: u64,
    /// `kind` is reserved for the event discriminator; the epoch type is `epoch_kind`.
    pub epoch_kind: CapitalEpochKind,
    #[serde(with = "rust_decimal::serde::str")]
    pub amount: Decimal,
    /// Last audited balance this epoch anchors to.
    #[serde(with = "rust_decimal::serde::str")]
    pub anchored_balance: Decimal,
    pub created_at: TimestampMs,
}

/// Why the portfolio guard allowed or blocked an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PortfolioDecisionReason {
    Ok,
    MaxAccountNotional,
    MaxMarginUtilization,
    MaxOpenPositions,
    MaxDailyLoss,
    VenueReadFailed,
}

/// An account-wide portfolio guard decision (exchange-only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortfolioDecisionPayload {
    pub allowed: bool,
    pub reason: PortfolioDecisionReason,
    #[serde(with = "rust_decimal::serde::str")]
    pub account_value: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub margin_used: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub notional: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub unrealized_pnl: Decimal,
    pub open_positions: u32,
    #[serde(with = "rust_decimal::serde::str")]
    pub in_flight_reservations: Decimal,
    pub source: AccountSource,
    pub decided_at: TimestampMs,
}

/// Reconciliation outcome. An unverified position is never reported as flat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconState {
    VerifiedFlat,
    VerifiedPosition,
    Unverified,
    AccountingPending,
}

/// An exchange-first reconciliation state transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconStatePayload {
    pub state: ReconState,
    /// Exchange-derived position size (never journal-derived).
    #[serde(with = "rust_decimal::serde::str")]
    pub position_size: Decimal,
    pub open_protective_orders: u32,
    pub source: AccountSource,
    pub observed_at: TimestampMs,
}

/// Shape of a candle-evaluation failure (used for retry classification).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorShape {
    Transport,
    /// The request may have reached the venue but no definitive outcome is known.
    Ambiguous,
    /// The venue reply did not match the expected protocol.
    Protocol,
    #[serde(rename = "http_5xx")]
    Http5xx,
    RateLimit,
    #[serde(rename = "http_4xx")]
    Http4xx,
    MalformedInput,
}

/// Retryability of a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClass {
    Retryable,
    Fatal,
}

/// A classified evaluation error (persisted with its cause chain).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorClassificationPayload {
    /// Venue-label rewritten message, e.g. `"Hyperliquid request failed (subscribe_candles)"`.
    pub label: String,
    pub shape: ErrorShape,
    pub classification: ErrorClass,
    /// Cause chain, so an order-book outage and a bad request are distinguishable.
    pub cause_chain: Vec<String>,
    /// Whether the failing candle was consumed (fatal) or can be retried.
    pub candle_consumed: bool,
    pub observed_at: TimestampMs,
}

/// A strategy signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalPayload {
    pub strategy_id: StrategyId,
    /// Hash of the canonical desired-parameter descriptor.
    pub descriptor_hash: String,
    pub market: MarketId,
    pub direction: Direction,
    #[serde(with = "rust_decimal::serde::str")]
    pub entry_price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub stop: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub target: Decimal,
    pub candle: CandleSnapshot,
    pub emitted_at: TimestampMs,
}

/// The event body, discriminated by `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventBody {
    Fill(FillPayload),
    Open(OpenPayload),
    Close(ClosePayload),
    Reduce(ReducePayload),
    Funding(FundingPayload),
    CapitalEpoch(CapitalEpochPayload),
    PortfolioDecision(PortfolioDecisionPayload),
    ReconState(ReconStatePayload),
    ErrorClassification(ErrorClassificationPayload),
    Signal(SignalPayload),
}

impl EventBody {
    /// The routing category this event belongs to.
    pub fn category(&self) -> Category {
        match self {
            Self::Fill(_) => Category::Fill,
            Self::Funding(_) => Category::Funding,
            Self::Open(_) | Self::Close(_) | Self::Reduce(_) | Self::CapitalEpoch(_) => {
                Category::Journal
            }
            Self::PortfolioDecision(_) => Category::Risk,
            Self::ReconState(_) => Category::Safety,
            Self::ErrorClassification(_) | Self::Signal(_) => Category::Eval,
        }
    }
}

/// A single canonical trace record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvent {
    pub schema: String,
    pub engine: Engine,
    pub event_id: u64,
    pub category: Category,
    pub cursor: CursorId,
    #[serde(flatten)]
    pub body: EventBody,
}

/// Validation failures for a [`TraceEvent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TraceValidationError {
    WrongSchema {
        expected: String,
        actual: String,
    },
    CategoryMismatch {
        expected: Category,
        actual: Category,
    },
}

impl fmt::Display for TraceValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongSchema { expected, actual } => {
                write!(f, "wrong schema: expected {expected:?}, got {actual:?}")
            }
            Self::CategoryMismatch { expected, actual } => {
                write!(
                    f,
                    "category {actual:?} does not match kind-derived {expected:?}"
                )
            }
        }
    }
}

impl std::error::Error for TraceValidationError {}

impl TraceEvent {
    /// Build an event, deriving `schema` and `category` from the body.
    pub fn new(engine: Engine, event_id: u64, cursor: CursorId, body: EventBody) -> Self {
        let category = body.category();
        Self {
            schema: TRACE_SCHEMA.to_string(),
            engine,
            event_id,
            category,
            cursor,
            body,
        }
    }

    /// Check internal consistency (schema string and category routing).
    pub fn validate(&self) -> Result<(), TraceValidationError> {
        if self.schema != TRACE_SCHEMA {
            return Err(TraceValidationError::WrongSchema {
                expected: TRACE_SCHEMA.to_string(),
                actual: self.schema.clone(),
            });
        }
        let expected = self.body.category();
        if self.category != expected {
            return Err(TraceValidationError::CategoryMismatch {
                expected,
                actual: self.category,
            });
        }
        Ok(())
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
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn candle(market: &str, tf: &str, open_ms: u64) -> CandleSnapshot {
        CandleSnapshot {
            market: MarketId(market.to_string()),
            timeframe: Timeframe(tf.to_string()),
            open_time: TimestampMs(open_ms),
            close_time: TimestampMs(open_ms + 299_999),
            open: d("100"),
            high: d("101"),
            low: d("99"),
            close: d("100.5"),
            volume: d("12.5"),
            source: PriceSource("hyperliquid".to_string()),
            observed_at: TimestampMs(open_ms + 300_000),
        }
    }

    fn sample_events() -> Vec<TraceEvent> {
        let market = MarketId("BTC-PERP".to_string());
        let cursor = |n: u64| CursorId(format!("BTC-PERP|5m|{n}"));
        vec![
            TraceEvent::new(
                Engine::Roboperp,
                1,
                cursor(1),
                EventBody::Open(OpenPayload {
                    mode: Mode::Paper,
                    market: market.clone(),
                    direction: Direction::Long,
                    quantity: d("0.1"),
                    entry_price: d("100.5"),
                    fee: d("0.05"),
                    notional: d("10.05"),
                    leverage: d("1"),
                    signal_id: "s-0001".to_string(),
                    quote_source: QuoteSource::Book,
                    entry_15m: candle("BTC-PERP", "15m", 1_700_000_000_000),
                    entry_5m: candle("BTC-PERP", "5m", 1_700_000_000_000),
                    opened_at: TimestampMs(1_700_000_300_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                2,
                cursor(2),
                EventBody::Funding(FundingPayload {
                    mode: Mode::Paper,
                    market: market.clone(),
                    charge_time: TimestampMs(1_700_003_600_000),
                    amount: d("-0.002"),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                3,
                cursor(3),
                EventBody::Close(ClosePayload {
                    mode: Mode::Paper,
                    market: market.clone(),
                    direction: Direction::Long,
                    quantity: d("0.1"),
                    exit_price: d("101.2"),
                    fee: d("0.05"),
                    realized_pnl: d("0.07"),
                    funding_total: d("-0.002"),
                    exit_price_source: ExitPriceSource::TradeOhlc,
                    trigger_candle: candle("BTC-PERP", "5m", 1_700_006_400_000),
                    closed_at: TimestampMs(1_700_006_700_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                4,
                cursor(4),
                EventBody::PortfolioDecision(PortfolioDecisionPayload {
                    allowed: true,
                    reason: PortfolioDecisionReason::Ok,
                    account_value: d("1000"),
                    margin_used: d("10.05"),
                    notional: d("10.05"),
                    unrealized_pnl: d("0.07"),
                    open_positions: 1,
                    in_flight_reservations: d("0"),
                    source: AccountSource::Venue,
                    decided_at: TimestampMs(1_700_006_800_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                5,
                cursor(5),
                EventBody::ReconState(ReconStatePayload {
                    state: ReconState::VerifiedFlat,
                    position_size: d("0"),
                    open_protective_orders: 0,
                    source: AccountSource::Venue,
                    observed_at: TimestampMs(1_700_006_900_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                6,
                cursor(6),
                EventBody::Signal(SignalPayload {
                    strategy_id: StrategyId("ema-atr-pullback".to_string()),
                    descriptor_hash: "h-abc".to_string(),
                    market: market.clone(),
                    direction: Direction::Short,
                    entry_price: d("101.2"),
                    stop: d("102"),
                    target: d("99"),
                    candle: candle("BTC-PERP", "5m", 1_700_006_400_000),
                    emitted_at: TimestampMs(1_700_006_700_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                7,
                cursor(7),
                EventBody::ErrorClassification(ErrorClassificationPayload {
                    label: "Hyperliquid request failed (subscribe_candles)".to_string(),
                    shape: ErrorShape::Http5xx,
                    classification: ErrorClass::Retryable,
                    cause_chain: vec!["transport: connection reset".to_string()],
                    candle_consumed: false,
                    observed_at: TimestampMs(1_700_006_900_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                8,
                cursor(8),
                EventBody::Fill(FillPayload {
                    mode: Mode::Paper,
                    market,
                    order_id: 42,
                    client_order_id: Some("0xabc".to_string()),
                    price: d("100.5"),
                    quantity: d("0.1"),
                    fee: d("0.05"),
                    realized_pnl: None,
                    price_source: ExitPriceSource::VenueFill,
                    filled_at: TimestampMs(1_700_000_300_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                9,
                cursor(9),
                EventBody::CapitalEpoch(CapitalEpochPayload {
                    epoch: 1,
                    epoch_kind: CapitalEpochKind::Seed,
                    amount: d("1000"),
                    anchored_balance: d("0"),
                    created_at: TimestampMs(1_699_000_000_000),
                }),
            ),
            TraceEvent::new(
                Engine::Roboperp,
                10,
                cursor(10),
                EventBody::Reduce(ReducePayload {
                    mode: Mode::Paper,
                    market: MarketId("BTC-PERP".to_string()),
                    direction: Direction::Long,
                    residual_quantity: d("0.04"),
                    exit_price: d("101.2"),
                    fee: d("0.02"),
                    realized_pnl: d("0.03"),
                    exit_price_source: ExitPriceSource::TradeOhlc,
                    closed_at: TimestampMs(1_700_006_700_000),
                }),
            ),
        ]
    }

    #[test]
    fn category_mapping_is_exhaustive_and_correct() {
        let events = sample_events();
        // Each event's stored category must equal the kind-derived category.
        for ev in &events {
            assert_eq!(ev.category, ev.body.category(), "event_id {}", ev.event_id);
        }
        // Spot-check the routing of each kind.
        let cats: Vec<Category> = events.iter().map(|e| e.category).collect();
        assert!(cats.contains(&Category::Fill));
        assert!(cats.contains(&Category::Funding));
        assert!(cats.contains(&Category::Journal));
        assert!(cats.contains(&Category::Risk));
        assert!(cats.contains(&Category::Safety));
        assert!(cats.contains(&Category::Eval));
    }

    #[test]
    fn new_sets_schema_and_category() {
        let ev = sample_events().remove(0);
        assert_eq!(ev.schema, TRACE_SCHEMA);
        assert_eq!(ev.category, Category::Journal);
    }

    #[test]
    fn validate_accepts_well_formed_events() {
        for ev in sample_events() {
            ev.validate().unwrap();
        }
    }

    #[test]
    fn validate_rejects_wrong_schema() {
        let mut ev = sample_events().remove(0);
        ev.schema = "trace/v0".to_string();
        assert!(matches!(
            ev.validate(),
            Err(TraceValidationError::WrongSchema { .. })
        ));
    }

    #[test]
    fn validate_rejects_category_mismatch() {
        let mut ev = sample_events().remove(0);
        ev.category = Category::Risk; // kind is OPEN -> journal
        assert!(matches!(
            ev.validate(),
            Err(TraceValidationError::CategoryMismatch { .. })
        ));
    }

    #[test]
    fn canonical_serialization_is_deterministic() {
        for ev in sample_events() {
            let a = serde_json::to_string(&ev).unwrap();
            let b = serde_json::to_string(&ev).unwrap();
            assert_eq!(a, b);
        }
    }

    #[test]
    fn decimal_serializes_as_string_not_number() {
        let ev = sample_events().remove(0);
        let json = serde_json::to_string(&ev).unwrap();
        // entry_price "100.5" must appear quoted, not as a bare number.
        assert!(json.contains("\"entry_price\":\"100.5\""), "json: {json}");
        assert!(!json.contains("\"entry_price\":100.5"), "json: {json}");
    }

    #[test]
    fn round_trip_preserves_all_fields() {
        for ev in sample_events() {
            let json = serde_json::to_string(&ev).unwrap();
            let back: TraceEvent = match serde_json::from_str(&json) {
                Ok(back) => back,
                Err(e) => panic!("event_id {}: {e}\njson: {json}", ev.event_id),
            };
            assert_eq!(back, ev, "round-trip for event_id {}", ev.event_id);
        }
    }

    #[test]
    fn schema_kind_enum_matches_rust_variants() {
        // The committed JSON Schema's `kind` enum must equal the set of tags
        // the Rust types actually emit, so the contract cannot drift.
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../schema/trace-v1.schema.json")).unwrap();
        let schema_kinds = schema["properties"]["kind"]["enum"].as_array().unwrap();
        let mut schema_set: Vec<&str> = schema_kinds.iter().map(|v| v.as_str().unwrap()).collect();
        schema_set.sort_unstable();

        let mut rust_kinds: Vec<String> = sample_events()
            .iter()
            .map(|e| {
                let v = serde_json::to_value(e).unwrap();
                v["kind"].as_str().unwrap().to_string()
            })
            .collect();
        rust_kinds.sort();
        rust_kinds.dedup();

        let rust_refs: Vec<&str> = rust_kinds.iter().map(String::as_str).collect();
        assert_eq!(schema_set, rust_refs);
    }

    #[test]
    fn sample_events_validate_against_committed_schema() {
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../schema/trace-v1.schema.json")).unwrap();
        for ev in sample_events() {
            let value = serde_json::to_value(&ev).unwrap();
            if let Err(e) = jsonschema::validate(&schema, &value) {
                panic!("event_id {} failed schema: {e}", ev.event_id);
            }
        }
    }
}
