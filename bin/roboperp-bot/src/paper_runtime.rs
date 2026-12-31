//! Event-driven paper risk runtime.
//!
//! Combines the durable [`RiskRuntime`], the paper venue, a journal-backed
//! `PaperLedger`, closed-candle/funding feeds and durable applied-event
//! deduplication. Entry signals are evaluated only on closed entry-timeframe
//! candles; book, fill, protection and funding events drive open-position risk
//! independently of Play/Pause.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use domain::model::{
    BookLevel, ClientOrderId, Direction, MarketQuote, StrategyExit, Symbol, Timestamp,
    FUNDING_SETTLEMENT_OFFSET_MS,
};
use domain::quantity::quantity_tolerance;
use domain::trace::{CandleSnapshot, MarketId, Mode, PriceSource, Timeframe};
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient, WriteError};
use journal::{EventType, ExitReason, JournalEvent, OpenPosition, SettledFunding};
use paper_venue::{
    Candle, FillError, FundingEntry, LedgerPosition, PaperAccountBasis, PaperConfig,
    PaperExitOutcome, PaperLedger, PaperRiskExitOutcome, PaperVenue,
};
use risk_engine::{
    executable_close_price, Direction as RiskDirection, PerpetualRisk, PositionRiskDecision,
    RiskConfig, RiskDecision, RiskQuote, RiskSchedule, RiskSignal, RiskTrigger, RiskWakeup,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use strategies::{ExitPosition, StrategyExitRule};

use crate::recorder::Order;
use crate::risk_runtime::{FundingForecast, OpenRiskObservations, PersistedRiskState, RiskRuntime};
pub use crate::strategy_runtime::StrategyExecutionSettings;
use crate::strategy_runtime::{
    evaluate_ema_atr, EmaAtrCache, ExitReplayInput, LocalCheckpoints, LocalStrategyState,
    EXIT_REPLAY_VERSION,
};

mod decimal_str {
    use domain::Decimal;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &Decimal, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Decimal, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = String::deserialize(deserializer)?;
        text.parse::<Decimal>().map_err(serde::de::Error::custom)
    }
}

const PROTECTION_INTERVAL_MS: i64 = 300_000;
// Even the shortest JSON representation of a candle occupies more than 64 bytes.
const MAX_EXIT_AUDIT_BARS: usize = ::audit::MAX_RECORD_BYTES / 64;

fn strategy_exit_evaluation_record(
    input: ExitReplayInput,
    decision: &Option<StrategyExit>,
) -> Result<Option<::audit::StrategyExitEvaluatedRecord>, String> {
    if input.candles.len() > MAX_EXIT_AUDIT_BARS {
        return Ok(None);
    }
    let record = ::audit::StrategyExitEvaluatedRecord {
        engine_version: EXIT_REPLAY_VERSION.into(),
        input: serde_json::to_value(input).map_err(|error| error.to_string())?,
        decision: serde_json::to_value(decision).map_err(|error| error.to_string())?,
    };
    let fits = serde_json::to_vec(&record)
        .is_ok_and(|bytes| bytes.len() <= ::audit::MAX_RECORD_BYTES.saturating_sub(8192));
    Ok(fits.then_some(record))
}

/// Runtime configuration for the event-driven paper loop.
#[derive(Debug, Clone)]
pub struct PaperRuntimeConfig {
    pub bot_name: String,
    pub account: String,
    pub network: String,
    pub market: String,
    pub risk: RiskConfig,
    pub paper: PaperConfig,
    pub max_data_age_ms: i64,
    pub seed_capital: Decimal,
    pub schedule: RiskSchedule,
    pub entry_interval_ms: i64,
    pub strategy_exit: Option<PaperStrategyExitConfig>,
}

impl PaperRuntimeConfig {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(exit) = &self.strategy_exit {
            if exit.interval_ms % PROTECTION_INTERVAL_MS != 0 || exit.slow_period >= 500 {
                return Err("invalid paper strategy exit interval or history depth".into());
            }
            strategies::EmaCrossoverExit::new(exit.fast_period, exit.slow_period, exit.interval_ms)
                .map_err(|error| error.to_string())?;
        }
        if self.bot_name.is_empty()
            || self.account.is_empty()
            || self.network.is_empty()
            || self.market.is_empty()
            || self.risk.market != self.market
            || self.paper.market != self.market
            || self.max_data_age_ms <= 0
            || self.max_data_age_ms > risk_engine::MAX_DATA_AGE_MS
            || self.seed_capital <= Decimal::ZERO
            || self.entry_interval_ms <= 0
            || self.schedule.watchdog_interval_ms <= 0
            || self.schedule.funding_lead_ms < 0
            || self.paper.size_decimals > 8
            || !self.paper.leverage.is_finite()
            || self.paper.leverage < 1.0
            || !self.paper.fee_bps.is_finite()
            || !(0.0..10_000.0).contains(&self.paper.fee_bps)
            || !self.paper.slippage_bps.is_finite()
            || !(0.0..10_000.0).contains(&self.paper.slippage_bps)
            || !self.paper.exit_slippage_bps.is_finite()
            || !(0.0..10_000.0).contains(&self.paper.exit_slippage_bps)
            || !self.paper.tick_size.is_finite()
            || self.paper.tick_size <= 0.0
            || !self.paper.min_order_value_usd.is_finite()
            || self.paper.min_order_value_usd <= 0.0
        {
            return Err("invalid paper runtime configuration".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaperStrategyExitConfig {
    pub fast_period: usize,
    pub slow_period: usize,
    pub interval_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PaperCandle {
    pub open_time: i64,
    pub close_time: i64,
    #[serde(with = "decimal_str")]
    pub open: Decimal,
    #[serde(with = "decimal_str")]
    pub high: Decimal,
    #[serde(with = "decimal_str")]
    pub low: Decimal,
    #[serde(with = "decimal_str")]
    pub close: Decimal,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub volume: Option<Decimal>,
}

impl PaperCandle {
    fn to_venue(&self) -> Candle {
        Candle {
            open_time: self.open_time,
            close_time: self.close_time,
            open: self.open.as_f64(),
            high: self.high.as_f64(),
            low: self.low.as_f64(),
            close: self.close.as_f64(),
        }
    }

    fn to_strategy(&self) -> strategies::Candle {
        let candle = self.to_venue();
        strategies::Candle {
            open_time: candle.open_time,
            close_time: candle.close_time,
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
            volume: self.volume.map(|volume| volume.as_f64()),
        }
    }

    fn from_venue(candle: Candle, volume: Option<Decimal>) -> Result<Self, String> {
        let convert = |value: f64, label: &str| {
            Decimal::try_from(value)
                .ok()
                .filter(|_| value.is_finite())
                .ok_or_else(|| format!("invalid candle {label}"))
        };
        Ok(Self {
            open_time: candle.open_time,
            close_time: candle.close_time,
            open: convert(candle.open, "open")?,
            high: convert(candle.high, "high")?,
            low: convert(candle.low, "low")?,
            close: convert(candle.close, "close")?,
            volume,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FundingRateEntry {
    pub time: i64,
    #[serde(with = "decimal_str")]
    pub rate: Decimal,
}

impl FundingRateEntry {
    fn to_venue(&self) -> FundingEntry {
        FundingEntry {
            time: self.time,
            funding_rate: self.rate.as_f64(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredQuote {
    pub bid: Decimal,
    pub ask: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub observed_at_ms: i64,
    #[serde(default)]
    bid_levels: Option<Vec<BookLevel>>,
    #[serde(default)]
    ask_levels: Option<Vec<BookLevel>>,
}

impl StoredQuote {
    fn from_market_quote(quote: &MarketQuote, observed_at_ms: i64) -> Self {
        Self {
            bid: quote.bid,
            ask: quote.ask,
            bid_size: quote.bid_size,
            ask_size: quote.ask_size,
            observed_at_ms,
            bid_levels: quote.bid_levels.clone(),
            ask_levels: quote.ask_levels.clone(),
        }
    }

    fn to_market_quote(&self) -> MarketQuote {
        MarketQuote {
            bid: self.bid,
            ask: self.ask,
            bid_size: self.bid_size,
            ask_size: self.ask_size,
            bid_levels: self.bid_levels.clone(),
            ask_levels: self.ask_levels.clone(),
        }
    }

    fn mark(&self) -> Result<Decimal, String> {
        self.bid
            .checked_add(self.ask)
            .and_then(|sum| sum.checked_div(Decimal::from(2)))
            .filter(|mark| *mark > Decimal::ZERO)
            .ok_or_else(|| "invalid paper mark".to_string())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PaperFillRecord {
    pub order_id: u64,
    pub client_order_id: Option<String>,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
    pub realized_pnl: Option<Decimal>,
    pub filled_at_ms: i64,
    pub reason: String,
    pub price_source: String,
    pub trigger_candle: Option<CandleSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingStrategyExit {
    signal: StrategyExit,
    last_fill: PaperFillRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    evaluation: Option<::audit::StrategyExitEvaluatedRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PaperActionOutcome {
    NoPosition,
    Hold,
    EntryFilled {
        trade_id: String,
        #[serde(default)]
        unfilled_quantity: Decimal,
        fill: PaperFillRecord,
    },
    Blocked {
        reason: String,
    },
    Reconcile {
        reason: String,
    },
    RiskReduce {
        request_id: String,
        residual_quantity: Decimal,
        fill: PaperFillRecord,
        journal_event_id: String,
    },
    RiskClose {
        request_id: String,
        fill: PaperFillRecord,
        journal_event_id: String,
    },
    StrategyReduce {
        residual_quantity: Decimal,
        fill: PaperFillRecord,
        journal_event_id: String,
    },
    StrategyClose {
        fill: PaperFillRecord,
        journal_event_id: String,
    },
    ProtectionFill {
        fill: PaperFillRecord,
        journal_event_id: String,
        residual_quantity: Decimal,
    },
    ProtectiveSettled {
        fill: PaperFillRecord,
        journal_event_id: String,
        residual_quantity: Decimal,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PaperActionResult {
    pub event_id: String,
    pub outcome: PaperActionOutcome,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppliedRiskResult {
    pub decision: Option<String>,
    pub fill: Option<PaperFillRecord>,
    pub journal_event_id: Option<String>,
    pub residual_quantity: Decimal,
    pub protective_event_id: Option<String>,
}

/// The activation and pending decision travel with the same snapshot as
/// the candle cache, orders and funding. A book may be the first event back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DecisionActivation {
    pub configuration_hash: String,
    pub open_ms: i64,
    pub anchor: Option<domain::strategy::StrategyAnchor>,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Decisions {
    pub activation: Option<DecisionActivation>,
    pub last_close: Option<i64>,
    pub pending: Option<(String, RiskSignal)>,
}

#[derive(Debug, Clone)]
struct PaperLedgerState {
    entry_intents: BTreeMap<String, safety::EntryIntent>,
    decisions: Option<Decisions>,
    strategy_exit: Option<PendingStrategyExit>,
    restore_strategy_exit: bool,
    strategy_exit_audit_key: Option<String>,
    candles_by_timeframe: BTreeMap<String, Vec<PaperCandle>>,
    funding_rates: Vec<FundingRateEntry>,
    oracle_prices: Option<BTreeMap<i64, Decimal>>,
    funding_recovery: BTreeSet<i64>,
    cursors: BTreeMap<String, i64>,
    protection_ids: BTreeMap<String, (String, Option<String>)>,
    last_quote: Option<StoredQuote>,
    now_ms: i64,
    applied_actions: BTreeMap<String, PaperActionResult>,
    applied_risks: BTreeMap<String, AppliedRiskResult>,
    paused: bool,
    pause_reason: Option<String>,
    pending_action: bool,
    last_review_ms: i64,
    reviewed_settlement_ms: Option<i64>,
    next_settlement_ms: Option<i64>,
    last_funding_check_ms: Option<i64>,
    funding_forecast: Option<FundingForecast>,
    last_protection_verified_at_ms: i64,
}

struct SharedState {
    inner: PaperLedgerState,
    runtime: RiskRuntime,
}

struct SharedLedger {
    shared: Arc<Mutex<SharedState>>,
}

impl SharedState {
    fn append_exit(&mut self, event: JournalEvent) -> Result<(), String> {
        let trade = event.trade_id.clone();
        let closed = event.event_type == EventType::Close;
        let external_reduction = !closed && event.reason != ExitReason::Strategy;
        let at = i64::try_from(event.timestamp.0).map_err(|_| "invalid paper exit timestamp")?;
        self.runtime.append_event(event).map_err(|error| error.0)?;
        if closed {
            self.inner.strategy_exit = None;
            self.inner.restore_strategy_exit = false;
            if let Some(intent) = self.inner.entry_intents.get_mut(&trade) {
                intent.state = safety::IntentState::Closed;
                intent.updated_at_ms = at;
            }
        } else if external_reduction && self.inner.strategy_exit.is_some() {
            // A risk or protective reduction may replace the venue's pending
            // synthetic fill; reconstruct the strategy continuation against
            // the new journaled residual before the next attempt.
            self.inner.restore_strategy_exit = true;
        }
        Ok(())
    }
}

impl SharedLedger {
    fn lock(&self) -> MutexGuard<'_, SharedState> {
        self.shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn accounting_ready(state: &SharedState, now_ms: i64) -> bool {
        let mark = state
            .inner
            .last_quote
            .as_ref()
            .and_then(|quote| quote.mark().ok());
        state.runtime.accounting(now_ms, mark).is_ok()
    }

    fn position_snapshot(state: &SharedState) -> Option<OpenPosition> {
        state
            .runtime
            .persisted_state()
            .events
            .last()
            .and_then(|event| event.position.clone())
    }

    fn ledger_position(state: &SharedState) -> Option<LedgerPosition> {
        let position = Self::position_snapshot(state)?;
        let (stop_id, target_id) = state
            .inner
            .protection_ids
            .get(&position.trade_id)
            .cloned()
            .unwrap_or_else(|| {
                (
                    format!("{}:stop", position.trade_id),
                    position
                        .target
                        .map(|_| format!("{}:target", position.trade_id)),
                )
            });
        Some(LedgerPosition {
            trade_id: position.trade_id,
            market: position.market,
            direction: position.direction,
            quantity: position.quantity.as_f64(),
            entry_price: position.entry_price.as_f64(),
            opened_at: position.opened_at.0 as i64,
            size_decimals: position.size_decimals,
            stop: position.stop.as_f64(),
            target: position.target.map(|target| target.as_f64()),
            protection_generation: position.protection_generation,
            protection_evaluated_through: position
                .protection_evaluated_through
                .map(|through| through.0 as i64),
            stop_client_order_id: stop_id,
            target_client_order_id: target_id,
        })
    }
}

#[async_trait]
impl PaperLedger for SharedLedger {
    async fn position(&self) -> Option<LedgerPosition> {
        Self::ledger_position(&self.lock())
    }

    async fn closed_candles(&self, count: usize, up_to: i64) -> Result<Vec<Candle>, FillError> {
        let state = self.lock();
        let now = state.inner.now_ms;
        let from = up_to - count as i64 * PROTECTION_INTERVAL_MS;
        let mut candles: Vec<Candle> = state
            .inner
            .candles_by_timeframe
            .get("5m")
            .map(|candles| {
                candles
                    .iter()
                    .filter(|candle| {
                        candle.open_time >= from
                            && candle.close_time <= up_to
                            && candle.close_time <= now
                    })
                    .map(PaperCandle::to_venue)
                    .collect()
            })
            .unwrap_or_default();
        candles.sort_by_key(|candle| candle.open_time);
        Ok(candles)
    }

    async fn funding_history(
        &self,
        _market: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<FundingEntry>, FillError> {
        let state = self.lock();
        Ok(state
            .inner
            .funding_rates
            .iter()
            .filter(|entry| entry.time >= start && entry.time <= end)
            .map(FundingRateEntry::to_venue)
            .collect())
    }

    async fn last_scanned(&self, trade_id: &str) -> Option<i64> {
        self.lock().inner.cursors.get(trade_id).copied()
    }

    async fn advance_cursor(&self, trade_id: &str, candle_open: i64) {
        let mut state = self.lock();
        let entry = state
            .inner
            .cursors
            .entry(trade_id.to_string())
            .or_insert(candle_open);
        if candle_open > *entry {
            *entry = candle_open;
        }
    }

    fn now(&self) -> i64 {
        self.lock().inner.now_ms
    }

    async fn account_basis(&self) -> Result<PaperAccountBasis, FillError> {
        let state = self.lock();
        let inner = &state.inner;
        let mark = inner
            .last_quote
            .as_ref()
            .and_then(|quote| quote.mark().ok());
        let accounting = state
            .runtime
            .accounting(inner.now_ms, mark)
            .map_err(|error| FillError(error.0))?;
        let allocation = state.runtime.active_allocation(inner.now_ms);
        PaperAccountBasis::from_risk_accounting(
            &accounting,
            allocation,
            Timestamp(inner.now_ms.max(0) as u64),
        )
    }
}

/// Durable state of the paper runtime (everything needed to resume after a
/// restart). The risk runtime JSON is embedded verbatim.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedPaperRuntime {
    /// Keyed by trade ID. Legacy snapshots retain their historical gaps.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    entry_intents: BTreeMap<String, safety::EntryIntent>,
    #[serde(default)]
    last_order_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decisions: Option<Decisions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_strategy_exit: Option<PendingStrategyExit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    strategy_exit_config: Option<PaperStrategyExitConfig>,
    risk: PersistedRiskState,
    #[serde(default)]
    strategy: LocalStrategyState,
    candles_by_timeframe: BTreeMap<String, Vec<PaperCandle>>,
    funding_rates: Vec<FundingRateEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    oracle_prices: Option<BTreeMap<i64, Decimal>>,
    cursors: BTreeMap<String, i64>,
    protection_ids: BTreeMap<String, (String, Option<String>)>,
    last_quote: Option<StoredQuote>,
    now_ms: i64,
    applied_actions: BTreeMap<String, PaperActionResult>,
    applied_risks: BTreeMap<String, AppliedRiskResult>,
    paused: bool,
    pause_reason: Option<String>,
    #[serde(default)]
    pending_action: bool,
    last_review_ms: i64,
    reviewed_settlement_ms: Option<i64>,
    next_settlement_ms: Option<i64>,
    #[serde(default)]
    last_funding_check_ms: Option<i64>,
    #[serde(default)]
    funding_forecast: Option<FundingForecast>,
    last_protection_verified_at_ms: i64,
}

pub struct PaperRuntime {
    audit: Option<crate::recorder::Recorder>,
    config: PaperRuntimeConfig,
    shared: Arc<Mutex<SharedState>>,
    venue: Arc<PaperVenue>,
    symbol: Symbol,
    strategy_store: LocalCheckpoints,
    strategy_cache: tokio::sync::Mutex<EmaAtrCache>,
    /// Unix milliseconds of the last automatic loop iteration, 0 before it.
    last_loop_ms: AtomicI64,
    /// Set by a session that reads live prices while it has no fresh one.
    without_prices: AtomicBool,
}

#[allow(clippy::await_holding_lock)]
impl PaperRuntime {
    pub fn new(config: PaperRuntimeConfig) -> Result<Self, String> {
        config.validate()?;
        let runtime = RiskRuntime::new_with_account(
            &config.bot_name,
            &config.account,
            &config.network,
            &config.market,
            Mode::Paper,
            config.risk.clone(),
            config.max_data_age_ms,
            config.seed_capital,
            PerpetualRisk::CONTRACT.id,
        )
        .map_err(|error| error.0)?;
        Self::assemble(config, runtime, PaperLedgerState::empty(), 0)
    }

    /// Offline simulation requiring an explicit oracle for every settled rate.
    pub fn new_hyperliquid(config: PaperRuntimeConfig) -> Result<Self, String> {
        let paper = Self::new(config)?;
        paper.lock().inner.oracle_prices = Some(BTreeMap::new());
        Ok(paper)
    }

    // The paper book walks in f64. Apply the pinned fee once in Decimal
    // to the final executable notional before recording the ledger entry.
    fn taker_fee(&self, price: Decimal, size: Decimal) -> Result<Decimal, String> {
        let bps = Decimal::try_from(self.config.paper.fee_bps).map_err(|_| "invalid taker fee")?;
        price
            .checked_mul(size)
            .and_then(|v| v.checked_mul(bps))
            .and_then(|v| v.checked_div(Decimal::from(10_000)))
            .ok_or_else(|| "taker fee overflow".into())
    }

    pub(crate) fn requires_oracle(&self) -> bool {
        self.lock().inner.oracle_prices.is_some()
    }

    fn assemble(
        config: PaperRuntimeConfig,
        runtime: RiskRuntime,
        inner: PaperLedgerState,
        last_order_id: u64,
    ) -> Result<Self, String> {
        let shared = Arc::new(Mutex::new(SharedState { inner, runtime }));
        let ledger = Arc::new(SharedLedger {
            shared: shared.clone(),
        });
        let venue =
            PaperVenue::with_order_sequence(config.paper.clone(), ledger.clone(), last_order_id);
        let symbol = Symbol::from(config.market.clone());
        Ok(Self {
            audit: None,
            config,
            shared,
            venue: Arc::new(venue),
            symbol,
            strategy_store: LocalCheckpoints::default(),
            strategy_cache: tokio::sync::Mutex::default(),
            last_loop_ms: AtomicI64::new(0),
            without_prices: AtomicBool::new(false),
        })
    }

    /// Mark one iteration of the loop that drives this runtime.
    pub fn mark_loop(&self, now_ms: i64) {
        self.last_loop_ms.store(now_ms, Ordering::Relaxed);
    }

    /// Without fresh prices no entry can open, whatever the other guards say.
    pub fn set_without_prices(&self, missing: bool) {
        self.without_prices.store(missing, Ordering::Relaxed);
    }

    pub fn last_loop_ms(&self) -> Option<i64> {
        Some(self.last_loop_ms.load(Ordering::Relaxed)).filter(|at| *at > 0)
    }

    fn lock(&self) -> MutexGuard<'_, SharedState> {
        self.shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn scope_id(&self) -> String {
        self.lock().runtime.scope_id()
    }

    pub fn to_json(&self) -> Result<String, String> {
        let last_order_id = self.venue.last_order_id();
        let state = self.lock();
        let persisted = PersistedPaperRuntime {
            entry_intents: state.inner.entry_intents.clone(),
            last_order_id,
            decisions: state.inner.decisions.clone(),
            pending_strategy_exit: state.inner.strategy_exit.clone(),
            strategy_exit_config: self.config.strategy_exit.clone(),
            risk: state.runtime.persisted_state().clone(),
            strategy: self.strategy_store.snapshot().map_err(|error| error.0)?,
            candles_by_timeframe: state.inner.candles_by_timeframe.clone(),
            funding_rates: state.inner.funding_rates.clone(),
            oracle_prices: state.inner.oracle_prices.clone(),
            cursors: state.inner.cursors.clone(),
            protection_ids: state.inner.protection_ids.clone(),
            last_quote: state.inner.last_quote.clone(),
            now_ms: state.inner.now_ms,
            applied_actions: state.inner.applied_actions.clone(),
            applied_risks: state.inner.applied_risks.clone(),
            paused: state.inner.paused,
            pause_reason: state.inner.pause_reason.clone(),
            pending_action: state.inner.pending_action,
            last_review_ms: state.inner.last_review_ms,
            reviewed_settlement_ms: state.inner.reviewed_settlement_ms,
            next_settlement_ms: state.inner.next_settlement_ms,
            last_funding_check_ms: state.inner.last_funding_check_ms,
            funding_forecast: state.inner.funding_forecast.clone(),
            last_protection_verified_at_ms: state.inner.last_protection_verified_at_ms,
        };
        serde_json::to_string(&persisted).map_err(|error| error.to_string())
    }

    pub fn from_json(config: PaperRuntimeConfig, json: &str) -> Result<Self, String> {
        config.validate()?;
        let persisted: PersistedPaperRuntime =
            serde_json::from_str(json).map_err(|error| error.to_string())?;
        if persisted.pending_strategy_exit.is_some()
            && persisted.strategy_exit_config != config.strategy_exit
        {
            return Err("pending paper strategy exit configuration changed".into());
        }
        let runtime = RiskRuntime::restore(
            &config.bot_name,
            &config.network,
            &config.market,
            Mode::Paper,
            config.risk.clone(),
            config.max_data_age_ms,
            PerpetualRisk::CONTRACT.id,
            persisted.risk,
        )
        .map_err(|error| error.0)?;
        if runtime.account() != config.account {
            return Err("persisted paper runtime belongs to another account".into());
        }
        let risk = runtime.persisted_state();
        if let Some(pending) = &persisted.pending_strategy_exit {
            let exit_config = config
                .strategy_exit
                .as_ref()
                .ok_or("missing strategy exit configuration")?;
            let position = risk
                .events
                .last()
                .and_then(|event| event.position.as_ref())
                .ok_or("pending strategy exit has no open position")?;
            let fill = &pending.last_fill;
            let journaled = risk.events.iter().any(|event| {
                event.trade_id == pending.signal.trade_id
                    && event.market == pending.signal.market
                    && event.direction == pending.signal.position_direction
                    && event.reason == ExitReason::Strategy
                    && event.event_type == EventType::Reduce
                    && event.price == fill.price
                    && event.quantity == fill.quantity
                    && event.fee == fill.fee
                    && event.timestamp.0 == fill.filled_at_ms as u64
                    && event.exit_evidence.as_ref().is_some_and(|evidence| {
                        evidence.order_ids.contains(&fill.order_id)
                            && evidence.client_order_id == fill.client_order_id
                            && evidence.strategy_candle_close
                                == Some(pending.signal.candle_closed_at)
                    })
            });
            let candle_recorded = persisted
                .candles_by_timeframe
                .get(&timeframe_ms(exit_config.interval_ms))
                .into_iter()
                .flatten()
                .any(|candle| {
                    u64::try_from(candle.close_time).ok() == Some(pending.signal.candle_closed_at.0)
                        && candle.close_time.checked_sub(candle.open_time)
                            == Some(exit_config.interval_ms)
                });
            let close = i64::try_from(pending.signal.candle_closed_at.0)
                .map_err(|_| "invalid strategy exit candle time")?;
            let candles = persisted
                .candles_by_timeframe
                .get(&timeframe_ms(exit_config.interval_ms))
                .into_iter()
                .flatten()
                .filter(|candle| candle.close_time <= close)
                .map(PaperCandle::to_strategy)
                .collect::<Vec<_>>();
            let expected = strategies::EmaCrossoverExit::new(
                exit_config.fast_period,
                exit_config.slow_period,
                exit_config.interval_ms,
            )
            .map_err(|error| error.to_string())?
            .evaluate(
                ExitPosition {
                    trade_id: &position.trade_id,
                    market: &position.market,
                    direction: position.direction,
                    opened_at: position.opened_at,
                },
                &candles,
                close,
            )
            .map_err(|error| error.to_string())?;
            if let Some(record) = &pending.evaluation {
                let input: ExitReplayInput = serde_json::from_value(record.input.clone())
                    .map_err(|_| "invalid pending strategy exit evaluation")?;
                if record.engine_version != EXIT_REPLAY_VERSION
                    || input.fast_period != exit_config.fast_period
                    || input.slow_period != exit_config.slow_period
                    || input.interval_ms != exit_config.interval_ms
                    || input.trade_id != position.trade_id
                    || input.market != position.market
                    || input.direction != position.direction
                    || input.opened_at != position.opened_at
                    || input.observed_at_ms > fill.filled_at_ms
                    || input.candles != candles
                    || input.evaluate()? != Some(pending.signal.clone())
                    || record.decision
                        != serde_json::to_value(&pending.signal).map_err(|e| e.to_string())?
                {
                    return Err("invalid pending strategy exit evaluation".into());
                }
            }
            if position.trade_id != pending.signal.trade_id
                || position.market != pending.signal.market
                || position.direction != pending.signal.position_direction
                || pending.signal.candle_closed_at <= position.opened_at
                || pending.signal.candle_closed_at.0 > persisted.now_ms.max(0) as u64
                || fill.filled_at_ms < 0
                || fill.reason != "STRATEGY"
                || fill.order_id > persisted.last_order_id
                || !candle_recorded
                || expected.as_ref() != Some(&pending.signal)
                || !journaled
            {
                return Err("invalid journaled paper strategy exit recovery".into());
            }
        }
        // A missing historical intent is unknown. A stored one must agree
        // with its authoritative open before it can be reused after restart.
        if !persisted.entry_intents.is_empty() {
            let opens: BTreeMap<_, _> = risk
                .events
                .iter()
                .filter(|event| event.event_type == EventType::Open)
                .map(|event| (&event.trade_id, event))
                .collect();
            for (trade, intent) in &persisted.entry_intents {
                let open = opens.get(trade).ok_or("paper intent has no journal open")?;
                if intent.trade_id != *trade
                    || intent.bot_name != open.bot_name
                    || intent.market != open.market
                    || intent.network != open.network
                    || intent.mode != Mode::Paper
                    || intent.direction != open.direction
                    || intent.journal_event_id.as_ref() != Some(&open.event_id)
                    || intent.filled_quantity != Some(open.quantity)
                    || intent.filled_price != Some(open.price)
                    || intent.filled_fee != Some(open.fee)
                {
                    return Err("paper intent disagrees with journal open".into());
                }
            }
        }
        let recorded: BTreeSet<_> = risk
            .funding
            .iter()
            .map(|payment| payment.settled_at)
            .collect();
        let funding_recovery = persisted
            .funding_rates
            .iter()
            .filter(|rate| {
                let at = Timestamp(rate.time as u64);
                rate.time > 0
                    && at <= risk.funding_complete_through
                    && !recorded.contains(&at)
                    && position_before(&risk.events, at).is_some()
            })
            .map(|rate| rate.time)
            .collect();
        let inner = PaperLedgerState {
            entry_intents: persisted.entry_intents,
            decisions: persisted.decisions,
            restore_strategy_exit: persisted.pending_strategy_exit.is_some(),
            strategy_exit: persisted.pending_strategy_exit,
            // Re-emit an audit gap after restart rather than assuming an
            // asynchronous observation was durably recorded before snapshot.
            strategy_exit_audit_key: None,
            candles_by_timeframe: persisted.candles_by_timeframe,
            funding_rates: persisted.funding_rates,
            oracle_prices: persisted.oracle_prices,
            funding_recovery,
            cursors: persisted.cursors,
            protection_ids: persisted.protection_ids,
            last_quote: persisted.last_quote,
            now_ms: persisted.now_ms,
            applied_actions: persisted.applied_actions,
            applied_risks: persisted.applied_risks,
            paused: persisted.paused,
            pause_reason: persisted.pause_reason,
            pending_action: persisted.pending_action,
            last_review_ms: persisted.last_review_ms,
            reviewed_settlement_ms: persisted.reviewed_settlement_ms,
            next_settlement_ms: persisted.next_settlement_ms,
            last_funding_check_ms: persisted.last_funding_check_ms,
            funding_forecast: persisted.funding_forecast,
            last_protection_verified_at_ms: persisted.last_protection_verified_at_ms,
        };
        // Older state files only record actual fills. Never reuse their IDs.
        let last_order_id = inner
            .applied_actions
            .values()
            .filter_map(|action| match &action.outcome {
                PaperActionOutcome::EntryFilled { fill, .. }
                | PaperActionOutcome::RiskReduce { fill, .. }
                | PaperActionOutcome::RiskClose { fill, .. }
                | PaperActionOutcome::StrategyReduce { fill, .. }
                | PaperActionOutcome::StrategyClose { fill, .. }
                | PaperActionOutcome::ProtectionFill { fill, .. }
                | PaperActionOutcome::ProtectiveSettled { fill, .. } => Some(fill.order_id),
                _ => None,
            })
            .chain(
                inner
                    .applied_risks
                    .values()
                    .filter_map(|risk| risk.fill.as_ref().map(|fill| fill.order_id)),
            )
            .fold(persisted.last_order_id, u64::max);
        let mut paper = Self::assemble(config, runtime, inner, last_order_id)?;
        paper.strategy_store = LocalCheckpoints::from_snapshot(persisted.strategy);
        Ok(paper)
    }

    pub(crate) fn staged_decisions(&self) -> Option<Decisions> {
        self.lock().inner.decisions.clone()
    }

    pub(crate) fn save_decisions(&self, decisions: Decisions) {
        self.lock().inner.decisions = Some(decisions);
    }

    pub fn persisted_risk(&self) -> PersistedRiskState {
        self.lock().runtime.persisted_state().clone()
    }

    pub fn journal_events(&self) -> Vec<JournalEvent> {
        self.lock().runtime.persisted_state().events.clone()
    }

    pub fn position(&self) -> Option<OpenPosition> {
        let state = self.lock();
        SharedLedger::position_snapshot(&state)
    }

    pub async fn open_orders(&self) -> Result<Vec<domain::model::OpenOrderSnapshot>, String> {
        self.venue
            .open_orders(&self.symbol)
            .await
            .inspect_err(|error| {
                if let Some(rec) = &self.audit {
                    rec.failure("open_orders", error)
                }
            })
            .map_err(|error| error.to_string())
    }

    pub fn paused(&self) -> bool {
        self.lock().inner.paused
    }

    /// Share the same synthetic order sequence and journal with a market-data provider.
    pub fn bind_paper_market(
        &mut self,
        minimum: Decimal,
    ) -> Result<Arc<dyn exchange_port::PaperExecution>, String> {
        Arc::get_mut(&mut self.venue)
            .ok_or("paper market already bound")?
            .set_minimum_size(minimum)
            .map_err(|e| e.to_string())?;
        Ok(self.venue.clone())
    }

    pub fn with_audit(mut self, audit: Option<crate::recorder::Recorder>) -> Self {
        self.lock().runtime.set_audit(audit.clone());
        self.audit = audit;
        self
    }

    pub(crate) fn recorder(&self) -> Option<&crate::recorder::Recorder> {
        self.audit.as_ref()
    }

    fn audit_blocked(&self) -> bool {
        self.audit
            .as_ref()
            .is_some_and(crate::recorder::Recorder::blocked)
    }

    fn strategy_exit_warmup_ready(&self, state: &SharedState, now_ms: i64) -> bool {
        let Some(config) = &self.config.strategy_exit else {
            return true;
        };
        let Ok(now) = u64::try_from(now_ms) else {
            return false;
        };
        let candles = state
            .inner
            .candles_by_timeframe
            .get(&timeframe_ms(config.interval_ms))
            .into_iter()
            .flatten()
            .filter(|candle| candle.close_time <= now_ms)
            .map(PaperCandle::to_strategy)
            .collect::<Vec<_>>();
        if candles.len() < config.slow_period
            || candles.last().is_none_or(|candle| {
                candle.close_time != now_ms - now_ms.rem_euclid(config.interval_ms)
            })
        {
            return false;
        }
        strategies::EmaCrossoverExit::new(
            config.fast_period,
            config.slow_period,
            config.interval_ms,
        )
        .and_then(|rule| {
            rule.evaluate(
                ExitPosition {
                    trade_id: "warmup",
                    market: &self.config.market,
                    direction: Direction::Long,
                    opened_at: Timestamp(now),
                },
                &candles,
                now_ms,
            )
        })
        .is_ok()
    }

    pub fn entries_paused(&self) -> bool {
        if self.audit_blocked() {
            return true;
        }
        let state = self.lock();
        state.inner.paused
            || state
                .runtime
                .day()
                .is_some_and(|day| day.daily_loss_latched())
    }

    pub(crate) fn entry_block_reason(&self) -> Option<String> {
        if self.audit_blocked() {
            return Some(crate::recorder::UNAVAILABLE.into());
        }
        let state = self.lock();
        if state.inner.paused {
            return Some(
                state
                    .inner
                    .pause_reason
                    .clone()
                    .unwrap_or_else(|| "entries_paused".into()),
            );
        }
        if state
            .runtime
            .day()
            .is_some_and(|day| day.daily_loss_latched())
        {
            return Some("daily_loss_limit".into());
        }
        if state.inner.pending_action {
            return Some("action_pending".into());
        }
        if !self.strategy_exit_warmup_ready(&state, state.inner.now_ms) {
            return Some("strategy_exit_warmup".into());
        }
        if self.without_prices.load(Ordering::Relaxed) {
            return Some("market_data_unavailable".into());
        }
        if state.runtime.day().is_some()
            && (!Self::accounting_ready(&state, state.inner.now_ms)
                || !SharedLedger::accounting_ready(&state, state.inner.now_ms))
        {
            return Some("risk_accounting_pending".into());
        }
        None
    }

    /// Controller Pause/Play: stops only new entries. Protection, funding and
    /// open-position risk reviews stay active.
    pub(crate) fn operator_pause(&self, paused: bool, reason: Option<&str>) {
        self.set_entries_paused(paused, reason);
        if let Some(audit) = &self.audit {
            audit.command(paused, reason);
        }
    }

    pub fn set_entries_paused(&self, paused: bool, reason: Option<&str>) {
        let mut state = self.lock();
        state.inner.paused = paused;
        state.inner.pause_reason = if paused {
            reason.map(str::to_string)
        } else {
            None
        };
    }

    pub fn set_next_settlement(&self, settlement_ms: Option<i64>) {
        self.lock().inner.next_settlement_ms = settlement_ms;
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply_capital_change(
        &self,
        effective_from: Timestamp,
        new_allocation: Decimal,
        now_ms: i64,
        observed_at_ms: i64,
        venue_available_margin: Decimal,
        max_evidence_age_ms: i64,
    ) -> Result<Decimal, String> {
        let mut state = self.lock();
        state
            .runtime
            .apply_capital_change(
                effective_from,
                new_allocation,
                now_ms,
                observed_at_ms,
                venue_available_margin,
                max_evidence_age_ms,
            )
            .map_err(|error| error.0)
    }

    pub fn latest_candle_close(&self, frame: &str) -> Option<i64> {
        self.lock()
            .inner
            .candles_by_timeframe
            .get(frame)?
            .last()
            .map(|bar| bar.close_time)
    }

    /// The oldest unresolved settlement takes priority after an outage.
    pub fn missing_funding_hour(&self, now_ms: i64) -> Result<Option<i64>, String> {
        let state = self.lock();
        let current = chrono::DateTime::from_timestamp_millis(now_ms)
            .and_then(|time| {
                chrono::DurationRound::duration_trunc(time, chrono::TimeDelta::hours(1)).ok()
            })
            .ok_or("invalid funding clock")?
            .timestamp_millis();
        let hour = Self::pending_settlement(&state)?
            .filter(|at| *at <= now_ms)
            .unwrap_or(current);
        let rates = &state.inner.funding_rates;
        let index = rates.partition_point(|entry| entry.time < hour);
        let known = rates
            .get(index)
            .is_some_and(|entry| entry.time.abs_diff(hour) <= FUNDING_SETTLEMENT_OFFSET_MS);
        Ok((!known).then_some(hour))
    }

    pub fn observation_time(&self) -> i64 {
        self.lock().inner.now_ms
    }

    /// Timers run while exposure or settlement still needs attention.
    pub fn needs_wakeup(&self) -> bool {
        let state = self.lock();
        SharedLedger::position_snapshot(&state).is_some()
            || !state.inner.funding_recovery.is_empty()
            || Self::pending_settlement(&state)
                .ok()
                .flatten()
                .is_some_and(|at| at <= state.inner.now_ms)
    }

    fn pending_settlement(state: &SharedState) -> Result<Option<i64>, String> {
        let persisted = state.runtime.persisted_state();
        let watermark = i64::try_from(persisted.funding_complete_through.0)
            .map_err(|_| "invalid paper funding cutoff".to_string())?;
        let next_hour = next_funding_hour(watermark)?;
        let inferred_settlement =
            position_before(&persisted.events, Timestamp(next_hour as u64)).map(|_| next_hour);
        Ok(state
            .inner
            .next_settlement_ms
            .filter(|settlement| *settlement > watermark)
            .into_iter()
            .chain(inferred_settlement)
            .chain(state.inner.funding_recovery.first().copied())
            .min())
    }

    fn remember_forecast(state: &mut SharedState, now_ms: i64, forecast: Option<&FundingForecast>) {
        if let Some(forecast) = forecast.filter(|forecast| {
            state
                .runtime
                .funding_debit_per_unit(now_ms, forecast)
                .is_ok()
        }) {
            if state
                .inner
                .funding_forecast
                .as_ref()
                .is_none_or(|current| forecast.observed_at_ms > current.observed_at_ms)
            {
                state.inner.next_settlement_ms = Some(forecast.next_settlement_ms);
                state.inner.funding_forecast = Some(forecast.clone());
                state.inner.reviewed_settlement_ms = None;
            }
        }
    }

    pub fn next_wakeup(&self, now_ms: i64) -> Result<RiskWakeup, String> {
        let state = self.lock();
        let pending = Self::pending_settlement(&state)?;
        let schedule = self.config.schedule;
        let wakeup = schedule
            .next_wakeup(
                now_ms,
                state.inner.last_review_ms,
                pending,
                state.inner.reviewed_settlement_ms,
            )
            .map_err(|error| error.0)?;
        if wakeup.trigger != RiskTrigger::FundingCheck {
            return Ok(wakeup);
        }
        let Some(checked_at) = state
            .inner
            .last_funding_check_ms
            .filter(|checked_at| pending.is_some_and(|settlement| settlement <= *checked_at))
        else {
            return Ok(wakeup);
        };
        let retry = checked_at.saturating_add(schedule.watchdog_interval_ms);
        if wakeup.at_ms >= retry {
            return Ok(wakeup);
        }
        let watchdog = schedule
            .next_wakeup(now_ms, state.inner.last_review_ms, None, None)
            .map_err(|error| error.0)?;
        if retry <= watchdog.at_ms {
            Ok(RiskWakeup {
                at_ms: retry,
                trigger: RiskTrigger::FundingCheck,
            })
        } else {
            Ok(watchdog)
        }
    }

    pub async fn on_wakeup(&self, wakeup: RiskWakeup) -> Result<PaperActionResult, String> {
        let (event_id, forecast) = {
            let mut state = self.lock();
            Self::advance_time_locked(&mut state, wakeup.at_ms)?;
            let settlement = Self::pending_settlement(&state)?;
            match wakeup.trigger {
                RiskTrigger::BeforeFunding => state.inner.reviewed_settlement_ms = settlement,
                RiskTrigger::FundingCheck => state.inner.last_funding_check_ms = Some(wakeup.at_ms),
                RiskTrigger::Watchdog => {}
                _ => return Err("unsupported paper timer trigger".into()),
            }
            state.inner.last_review_ms = wakeup.at_ms;
            let event_id = format!("timer:{:?}:{}", wakeup.trigger, wakeup.at_ms);
            let forecast = state
                .inner
                .funding_forecast
                .as_ref()
                .filter(|forecast| {
                    state
                        .runtime
                        .funding_debit_per_unit(wakeup.at_ms, forecast)
                        .is_ok()
                })
                .cloned();
            (event_id, forecast)
        };
        self.review_last_quote(&event_id, wakeup.trigger, wakeup.at_ms, forecast.as_ref())
            .await
    }

    pub fn open_day_snapshot(&self, at_ms: i64) -> Result<(), String> {
        let mut state = self.lock();
        Self::advance_time_locked(&mut state, at_ms)?;
        Self::refresh_accounting_locked(&mut state, at_ms)?;
        if Self::accounting_ready(&state, at_ms) {
            Ok(())
        } else {
            Err("risk accounting is pending at the opening snapshot".into())
        }
    }

    pub fn feed_funding_entry(&self, entry: FundingRateEntry) -> Result<(), String> {
        self.feed_settlement(entry, None)
    }

    pub(crate) fn feed_settlement(
        &self,
        entry: FundingRateEntry,
        oracle: Option<Decimal>,
    ) -> Result<(), String> {
        if entry.time <= 0 {
            return Err("invalid paper funding timestamp".into());
        }
        let mut state = self.lock();
        match (&state.inner.oracle_prices, oracle) {
            (Some(prices), Some(price))
                if price > Decimal::ZERO
                    && prices.get(&entry.time).is_none_or(|old| *old == price) => {}
            (None, None) => {}
            _ => return Err("missing or conflicting funding oracle".into()),
        }
        let timestamp = Timestamp(entry.time as u64);
        let persisted = state.runtime.persisted_state();
        let recovery = (oracle.is_some() || timestamp <= persisted.funding_complete_through)
            && position_before(&persisted.events, timestamp).is_some()
            && !persisted
                .funding
                .iter()
                .any(|payment| payment.settled_at == timestamp);
        let time = entry.time;
        let rates = &mut state.inner.funding_rates;
        match rates.binary_search_by_key(&entry.time, |existing| existing.time) {
            Ok(index) if rates.get(index) != Some(&entry) => {
                return Err("conflicting paper funding rate".into());
            }
            Ok(_) => {}
            Err(index) => rates.insert(index, entry),
        }
        if let (Some(prices), Some(price)) = (&mut state.inner.oracle_prices, oracle) {
            prices.insert(time, price);
        }
        if recovery {
            state.inner.funding_recovery.insert(time);
        }
        Ok(())
    }

    pub fn feed_candle(
        &self,
        timeframe: &str,
        candle: Candle,
        observed_at_ms: i64,
    ) -> Result<(), String> {
        self.feed_candle_with_volume(timeframe, candle, None, observed_at_ms)
    }

    pub fn feed_candle_with_volume(
        &self,
        timeframe: &str,
        candle: Candle,
        volume: Option<Decimal>,
        observed_at_ms: i64,
    ) -> Result<(), String> {
        if timeframe.is_empty()
            || candle.open_time >= candle.close_time
            || candle.close_time > observed_at_ms
            || !candle.open.is_finite()
            || !candle.high.is_finite()
            || !candle.low.is_finite()
            || !candle.close.is_finite()
            || candle.low <= 0.0
            || candle.low > candle.open.min(candle.close)
            || candle.high < candle.open.max(candle.close)
        {
            return Err("invalid or unclosed paper candle".into());
        }
        if volume.is_some_and(|volume| volume < Decimal::ZERO) {
            return Err("invalid paper candle volume".into());
        }
        let mut stored = PaperCandle::from_venue(candle, volume)?;
        let mut state = self.lock();
        state.inner.now_ms = state.inner.now_ms.max(observed_at_ms);
        let entries = state
            .inner
            .candles_by_timeframe
            .entry(timeframe.to_string())
            .or_default();
        if let Some(existing) = entries
            .iter_mut()
            .find(|entry| entry.open_time == stored.open_time)
        {
            stored.volume = stored.volume.or(existing.volume);
            if stored != *existing {
                if let Some(audit) = &self.audit {
                    audit.paper_candle(&self.config.market, timeframe, &stored, observed_at_ms);
                }
            }
            *existing = stored;
        } else {
            if let Some(audit) = &self.audit {
                audit.paper_candle(&self.config.market, timeframe, &stored, observed_at_ms);
            }
            entries.push(stored);
            entries.sort_by_key(|entry| entry.open_time);
        }
        Ok(())
    }

    fn settle_funding_through_locked(state: &mut SharedState, now_ms: i64) -> Result<(), String> {
        let persisted = state.runtime.persisted_state();
        let watermark = i64::try_from(persisted.funding_complete_through.0)
            .map_err(|_| "invalid paper funding cutoff".to_string())?;
        let rates = &state.inner.funding_rates;
        let events = &persisted.events;
        let mut payments = Vec::new();
        let mut covered = watermark;
        if now_ms > watermark {
            let start = events.partition_point(|event| event.timestamp.0 <= watermark as u64);
            let mut position = start
                .checked_sub(1)
                .and_then(|index| events.get(index))
                .and_then(|event| event.position.as_ref());
            let intervals = events
                .iter()
                .skip(start)
                .take_while(|event| event.timestamp.0 <= now_ms as u64)
                .map(|event| (event.timestamp.0 as i64, event.position.as_ref()))
                .chain(std::iter::once((now_ms, None)));
            for (end, next_position) in intervals {
                if let Some(held) = position {
                    covered =
                        paper_funding_window(held, covered, end, &state.inner, &mut payments)?;
                } else {
                    covered = end;
                }
                if covered < end {
                    break;
                }
                position = next_position;
            }
        }
        // Reconcile legacy late rates and any observed oracle payment
        // beyond a gap, without advancing the contiguous watermark.
        for &time in state.inner.funding_recovery.range(..=now_ms) {
            if payments
                .iter()
                .any(|payment| payment.settled_at.0 == time as u64)
            {
                continue;
            }
            let rate = rates
                .binary_search_by_key(&time, |rate| rate.time)
                .ok()
                .and_then(|index| rates.get(index))
                .ok_or_else(|| "missing rate for pending paper funding recovery".to_string())?;
            let position = position_before(events, Timestamp(time as u64))
                .ok_or_else(|| "missing position for pending paper funding recovery".to_string())?;
            if let Some(payment) = paper_funding_payment(position, rate, &state.inner)? {
                payments.push(payment);
            }
        }
        for payment in payments {
            state
                .runtime
                .record_funding(
                    &payment.id,
                    &payment.trade_id,
                    payment.settled_at,
                    payment.amount,
                )
                .map_err(|error| error.0)?;
            state
                .inner
                .funding_recovery
                .remove(&(payment.settled_at.0 as i64));
        }
        state
            .runtime
            .mark_funding_complete_through(Timestamp(covered as u64))
            .map_err(|error| error.0)
    }

    fn advance_time_locked(state: &mut SharedState, now_ms: i64) -> Result<(), String> {
        if now_ms < state.inner.now_ms {
            return Err("paper event time moved backwards".into());
        }
        state.inner.now_ms = now_ms;
        Ok(())
    }

    fn refresh_accounting_locked(state: &mut SharedState, now_ms: i64) -> Result<(), String> {
        Self::settle_funding_through_locked(state, now_ms)?;
        if state
            .runtime
            .day()
            .is_some_and(|day| day.covers_day(now_ms))
        {
            return Ok(());
        }
        let midnight = utc_day_start(now_ms)?;
        let day_start = if state.runtime.day().is_some() {
            midnight
        } else {
            now_ms
        };
        let cutoff = if day_start == midnight && midnight > 0 {
            midnight - 1
        } else {
            day_start
        };
        let persisted = state.runtime.persisted_state();
        if persisted.funding_complete_through.0 < cutoff as u64
            || state
                .inner
                .funding_recovery
                .range(..=cutoff)
                .next()
                .is_some()
        {
            return Ok(());
        }
        let mark = state
            .inner
            .last_quote
            .as_ref()
            .filter(|quote| quote.observed_at_ms <= cutoff)
            .and_then(|quote| quote.mark().ok())
            .or_else(|| {
                state
                    .inner
                    .candles_by_timeframe
                    .get("5m")
                    .and_then(|candles| {
                        candles
                            .iter()
                            .find(|candle| candle.close_time == day_start)
                            .map(|candle| candle.close)
                    })
            });
        if mark.is_none()
            && persisted
                .events
                .iter()
                .rev()
                .find(|event| event.timestamp.0 <= cutoff as u64)
                .is_some_and(|event| event.position.is_some())
        {
            return Ok(());
        }
        let opening = state
            .runtime
            .accounting(cutoff, mark)
            .map_err(|error| error.0)?;
        state
            .runtime
            .open_day(
                day_start,
                opening.settled_balance,
                opening.unrealized_price_pnl,
                opening.journal.capital_usd,
            )
            .map_err(|error| error.0)?;
        Ok(())
    }

    fn accounting_ready(state: &SharedState, now_ms: i64) -> bool {
        state.runtime.persisted_state().funding_complete_through.0 >= now_ms as u64
            && state
                .inner
                .funding_recovery
                .range(..=now_ms)
                .next()
                .is_none()
            && state
                .runtime
                .day()
                .is_some_and(|day| day.covers_day(now_ms))
    }

    /// Process a closed entry-timeframe candle and admit any generated signal.
    #[allow(clippy::too_many_arguments)]
    pub async fn on_entry_candle(
        &self,
        event_id: &str,
        timeframe: &str,
        candle: Candle,
        quote: &MarketQuote,
        quote_observed_at_ms: i64,
        strategy: Option<&strategies::EmaAtrPullback>,
        trend_candles: &[strategies::Candle],
    ) -> Result<PaperActionResult, String> {
        if timeframe != timeframe_ms(self.config.entry_interval_ms) {
            return Err("paper candle does not match the entry timeframe".into());
        }
        let strategy = strategy.ok_or("entry candle requires a configured strategy")?;
        self.feed_candle(timeframe, candle, quote_observed_at_ms)?;
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(existing);
        }
        let result = self
            .evaluate_strategy(
                event_id,
                strategy,
                candle.close_time,
                quote,
                quote_observed_at_ms,
                None,
                Some(trend_candles).filter(|candles| !candles.is_empty()),
                StrategyExecutionSettings::default(),
            )
            .await?;
        Ok(result.unwrap_or(PaperActionResult {
            event_id: event_id.to_string(),
            outcome: PaperActionOutcome::Hold,
        }))
    }

    /// Use the newest closed entry candle and a fresh quote for the configured
    /// strategy. The candle identity keeps entry admission idempotent.
    pub async fn on_strategy_quote(
        &self,
        strategy: &strategies::EmaAtrPullback,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
    ) -> Result<Option<PaperActionResult>, String> {
        self.on_configured_strategy_quote(
            strategy,
            StrategyExecutionSettings::default(),
            quote,
            observed_at_ms,
            funding,
        )
        .await
    }

    pub async fn on_configured_strategy_quote(
        &self,
        strategy: &strategies::EmaAtrPullback,
        execution: StrategyExecutionSettings,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
    ) -> Result<Option<PaperActionResult>, String> {
        let execution = execution.validate()?;
        if observed_at_ms < self.observation_time() {
            return Ok(None);
        }
        let timeframe = timeframe_ms(self.config.entry_interval_ms);
        let close_time = self
            .lock()
            .inner
            .candles_by_timeframe
            .get(&timeframe)
            .and_then(|candles| {
                candles
                    .iter()
                    .rev()
                    .find(|candle| candle.close_time <= observed_at_ms)
            })
            .map(|candle| candle.close_time);
        let Some(close_time) = close_time else {
            return Ok(None);
        };
        if observed_at_ms - close_time >= self.config.entry_interval_ms {
            return Ok(None);
        }
        let event_id = format!("strategy:{timeframe}:{close_time}");
        if self.lock().inner.applied_actions.contains_key(&event_id) {
            return Ok(None);
        }
        self.evaluate_strategy(
            &event_id,
            strategy,
            close_time,
            quote,
            observed_at_ms,
            funding,
            None,
            execution,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_strategy(
        &self,
        event_id: &str,
        strategy: &strategies::EmaAtrPullback,
        close_time: i64,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
        trend_candles: Option<&[strategies::Candle]>,
        execution: StrategyExecutionSettings,
    ) -> Result<Option<PaperActionResult>, String> {
        if strategy.entry_duration_ms() != self.config.entry_interval_ms {
            return Err("configured strategy does not match the paper entry interval".into());
        }
        let mut cache = self.strategy_cache.lock().await;
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(Some(existing));
        }
        let evaluation = match self
            .strategy_decision(strategy, execution, close_time, trend_candles, &mut cache)
            .await
        {
            Ok(evaluation) => evaluation,
            Err(error) => {
                return Ok(Some(PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Reconcile { reason: error.0 },
                }))
            }
        };
        let Some(risk_signal) = evaluation.signal else {
            if evaluation.readiness == domain::strategy::Readiness::Ready {
                self.record_action(PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Hold,
                })?;
            }
            return Ok(None);
        };
        self.on_signal(event_id, &risk_signal, quote, observed_at_ms, funding)
            .await
            .map(Some)
    }

    pub(crate) fn paper_config(&self) -> &PaperRuntimeConfig {
        &self.config
    }

    pub(crate) fn entry_frame(&self) -> String {
        timeframe_ms(self.config.entry_interval_ms)
    }

    async fn strategy_decision(
        &self,
        strategy: &strategies::EmaAtrPullback,
        execution: StrategyExecutionSettings,
        close_time: i64,
        trend_candles: Option<&[strategies::Candle]>,
        cache: &mut EmaAtrCache,
    ) -> Result<crate::strategy_runtime::EmaAtrEvaluation, strategies::StrategyError> {
        if strategy.entry_duration_ms() != self.config.entry_interval_ms {
            return Err(strategies::StrategyError::new(
                "strategy entry interval mismatch",
            ));
        }
        let (entry, trend) = {
            let state = self.lock();
            let history = |interval_ms| {
                state
                    .inner
                    .candles_by_timeframe
                    .get(&timeframe_ms(interval_ms))
                    .into_iter()
                    .flatten()
                    .take_while(|stored| stored.close_time <= close_time)
                    .map(PaperCandle::to_strategy)
                    .collect::<Vec<_>>()
            };
            (
                history(strategy.entry_duration_ms()),
                history(strategy.trend_duration_ms()),
            )
        };
        cache.set_audit(self.audit.clone());
        evaluate_ema_atr(
            strategy,
            execution,
            trend_candles.unwrap_or(&trend),
            &entry,
            close_time,
            &self.strategy_store,
            cache,
        )
        .await
    }

    pub(crate) fn require_warmup(
        &self,
        strategy: &strategies::EmaAtrPullback,
        settings: StrategyExecutionSettings,
        close: i64,
    ) -> Result<(), String> {
        let state = self.lock();
        for (interval, count) in [
            (strategy.entry_duration_ms(), settings.entry_history_bars),
            (strategy.trend_duration_ms(), settings.trend_history_bars),
        ] {
            let frame = timeframe_ms(interval);
            let bars = state
                .inner
                .candles_by_timeframe
                .get(&frame)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let available = bars.partition_point(|bar| bar.close_time <= close);
            let latest = close - close.rem_euclid(interval);
            if available < count
                || bars
                    .get(available.saturating_sub(1))
                    .is_none_or(|bar| bar.close_time != latest)
            {
                return Err(format!("missing {frame} warmup at activation"));
            }
        }
        Ok(())
    }

    pub async fn strategy_snapshot(
        &self,
    ) -> Option<(
        domain::strategy::StrategyActivation,
        domain::strategy::StrategyCheckpoint,
    )> {
        self.strategy_cache.lock().await.snapshot()
    }

    pub(crate) async fn decide_closed_bar(
        &self,
        strategy: &strategies::EmaAtrPullback,
        execution: StrategyExecutionSettings,
        close_time: i64,
    ) -> Result<crate::strategy_runtime::EmaAtrEvaluation, String> {
        let mut cache = self.strategy_cache.lock().await;
        self.strategy_decision(strategy, execution, close_time, None, &mut cache)
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn shutdown_strategy(&self) -> Result<(), String> {
        self.strategy_cache
            .lock()
            .await
            .shutdown(&self.strategy_store)
            .await
            .map_err(|error| error.0)
    }

    /// Admit a strategy signal observed on a closed entry-timeframe candle.
    pub async fn on_signal(
        &self,
        event_id: &str,
        signal: &RiskSignal,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
    ) -> Result<PaperActionResult, String> {
        if signal.entry_interval_ms != self.config.entry_interval_ms
            || signal.candle_close_time > observed_at_ms
            || signal
                .candle_close_time
                .checked_sub(signal.candle_open_time)
                != Some(signal.entry_interval_ms)
        {
            return Err("signal is not on a closed configured entry candle".into());
        }
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(existing);
        }
        {
            let state = self.lock();
            let tf = timeframe_ms(self.config.entry_interval_ms);
            let closes = state
                .inner
                .candles_by_timeframe
                .get(&tf)
                .is_some_and(|candles| {
                    candles.iter().any(|candle| {
                        candle.open_time == signal.candle_open_time
                            && candle.close_time == signal.candle_close_time
                            && candle.close_time <= observed_at_ms
                    })
                });
            if !closes {
                return Err("signal candle is not a closed entry-timeframe candle".into());
            }
        }
        let direction = match signal.direction {
            RiskDirection::Long => Direction::Long,
            RiskDirection::Short => Direction::Short,
        };
        let mut state = self.lock();
        Self::advance_time_locked(&mut state, observed_at_ms)?;
        Self::remember_forecast(&mut state, observed_at_ms, funding);
        Self::refresh_accounting_locked(&mut state, observed_at_ms)?;
        let mark = quote
            .bid
            .checked_add(quote.ask)
            .and_then(|sum| sum.checked_div(Decimal::from(2)));
        state.inner.last_quote = Some(StoredQuote::from_market_quote(quote, observed_at_ms));
        if !Self::accounting_ready(&state, observed_at_ms) {
            return Ok(accounting_pending(event_id));
        }
        if self.audit_blocked() {
            return Ok(PaperActionResult {
                event_id: event_id.into(),
                outcome: PaperActionOutcome::Blocked {
                    reason: crate::recorder::UNAVAILABLE.into(),
                },
            });
        }
        if !self.strategy_exit_warmup_ready(&state, observed_at_ms) {
            if let Some(rec) = &self.audit {
                rec.observe(
                    ::audit::AuditEvent::AuditGap(::audit::AuditGapRecord {
                        from_ms: signal.candle_open_time.max(0),
                        to_ms: observed_at_ms,
                        reason: "strategy_exit_warmup_unavailable".into(),
                        dropped_records: 0,
                        last_confirmed_seq: None,
                        last_confirmed_record_id: None,
                    }),
                    observed_at_ms,
                    Some(&signal.id),
                    None,
                );
            }
            let result = PaperActionResult {
                event_id: event_id.into(),
                outcome: PaperActionOutcome::Blocked {
                    reason: "strategy_exit_warmup".into(),
                },
            };
            state
                .inner
                .applied_actions
                .insert(event_id.into(), result.clone());
            return Ok(result);
        }
        let paused = state.inner.paused
            || state
                .runtime
                .day()
                .is_some_and(|day| day.daily_loss_latched());
        let pending_action = state.inner.pending_action;
        let risk_quote = RiskQuote {
            market: Some(self.config.market.clone()),
            sz_decimals: Some(self.config.paper.size_decimals),
            timestamp: observed_at_ms,
            bid: quote.bid.as_f64(),
            ask: quote.ask.as_f64(),
            bid_size: quote.bid_size.as_f64(),
            ask_size: quote.ask_size.as_f64(),
        };
        let available_capital = {
            let accounting = state
                .runtime
                .accounting(observed_at_ms, mark)
                .map_err(|error| error.0)?;
            let active = state.runtime.active_allocation(observed_at_ms);
            let basis = PaperAccountBasis::from_risk_accounting(
                &accounting,
                active,
                Timestamp(observed_at_ms.max(0) as u64),
            )
            .map_err(|error| error.0)?;
            basis.operating_capital()
        };
        let assessment = state
            .runtime
            .review_entry_with_funding(
                signal,
                &risk_quote,
                observed_at_ms,
                mark,
                available_capital,
                paused,
                pending_action,
                funding,
            )
            .map_err(|error| error.0)?;
        let RiskDecision::Allowed { plan } = assessment.decision else {
            let reason = match assessment.decision {
                RiskDecision::Blocked { reason } => reason.to_string(),
                RiskDecision::Allowed { .. } => "allowed".to_string(),
            };
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::Blocked { reason },
            };
            state
                .inner
                .applied_actions
                .insert(event_id.to_string(), result.clone());
            return Ok(result);
        };
        let accounting_before = state
            .runtime
            .accounting(observed_at_ms, mark)
            .map_err(|error| error.0)?;
        let previous_journal_balance = accounting_before.journal.balance;
        let trade_id = signal.id.clone();
        let quantity =
            Decimal::try_from(plan.quantity).map_err(|_| "invalid sized quantity".to_string())?;
        let hyperliquid = state.inner.oracle_prices.is_some();
        let quantity = if hyperliquid || self.venue.minimum_size().is_some() {
            let rounded = quantity.trunc_with_scale(self.config.paper.size_decimals.into());
            let touch = if direction == Direction::Long {
                quote.ask
            } else {
                quote.bid
            };
            let minimum = Decimal::try_from(self.config.paper.min_order_value_usd)
                .map_err(|_| "invalid minimum")?;
            if self.venue.minimum_size().is_some_and(|size| rounded < size)
                || rounded.checked_mul(touch).ok_or("order value overflow")? < minimum
            {
                let result = PaperActionResult {
                    event_id: event_id.into(),
                    outcome: PaperActionOutcome::Blocked {
                        reason: "order_below_minimum".into(),
                    },
                };
                state
                    .inner
                    .applied_actions
                    .insert(event_id.into(), result.clone());
                return Ok(result);
            }
            rounded
        } else {
            quantity
        };
        let mut protection = plan.protection_request().map_err(|error| error.0)?;
        let fill_relative = signal.fill_relative_protection().map_err(|error| error.0)?;
        drop(state);
        let client_order_id = ClientOrderId::new(format!("paper-entry:{trade_id}"));
        let stop_id = format!("{trade_id}:stop");
        let target_id = protection
            .target
            .as_ref()
            .map(|_| format!("{trade_id}:target"));
        protection.stop.client_order_id = Some(ClientOrderId::new(stop_id.clone()));
        if let (Some(leg), Some(id)) = (&mut protection.target, &target_id) {
            leg.client_order_id = Some(ClientOrderId::new(id.clone()));
        }
        let mut intent = safety::EntryIntent::prepare(
            &self.config.bot_name,
            &self.config.network,
            &self.config.market,
            Mode::Paper,
            &signal.id,
            &trade_id,
            direction,
            quantity,
            Decimal::try_from(plan.price).map_err(|_| "invalid paper entry price")?,
            protection.stop.price,
            protection.target.as_ref().map(|leg| leg.price),
            self.config.paper.size_decimals,
            assessment
                .approved_trade_budget
                .ok_or("approved paper budget missing")?,
            &client_order_id.0,
            &stop_id,
            target_id.as_deref(),
            0,
            observed_at_ms,
        )
        .map_err(|error| error.to_string())?;
        intent.fill_relative_protection = fill_relative;
        intent.set_policy_version(PerpetualRisk::CONTRACT.id);
        intent.observation = Some(safety::OrderObservation {
            bid: quote.bid,
            ask: quote.ask,
            quoted_at_ms: observed_at_ms,
            signal_candle_open_ms: signal.candle_open_time,
        });
        let order = Order::entry(&intent);
        if let Some(rec) = &self.audit {
            if let Some(price) = self.venue.ioc_limit(&self.config.market, direction, quote) {
                order.submitted(rec, observed_at_ms, direction, quantity, price, false);
            } else {
                rec.loss();
            }
        }
        let fill = self
            .venue
            .execute_ioc(
                &self.symbol,
                direction,
                quote,
                quantity,
                false,
                client_order_id.clone(),
            )
            .await
            .inspect_err(|err| {
                if let Some(rec) = &self.audit {
                    order.failed(rec, observed_at_ms, err);
                }
            })
            .map_err(|error| error.to_string())?;
        let fee = fill
            .fee
            .ok_or_else(|| "paper entry fill is missing its fee".to_string())?;
        let fee = if hyperliquid {
            self.taker_fee(fill.price, fill.quantity)?
        } else {
            fee
        };
        if let Some(rec) = &self.audit {
            order.filled(
                rec,
                observed_at_ms,
                quantity,
                fill.order_id,
                fill.quantity,
                fill.price,
                fee,
            );
        }
        let (stop, target) = fill_relative.prices(
            fill.price,
            protection.stop.price,
            protection.target.as_ref().map(|leg| leg.price),
        );
        let (stop, target) = if hyperliquid {
            let round = |price| {
                hyperliquid::perp_book_price(
                    price,
                    self.config.paper.size_decimals,
                    direction == Direction::Long,
                )
                .ok_or("invalid Hyperliquid trigger")
            };
            let stop = round(stop)?;
            let target = target.map(round).transpose()?;
            if match direction {
                Direction::Long => stop >= fill.price || target.is_some_and(|p| p <= fill.price),
                Direction::Short => stop <= fill.price || target.is_some_and(|p| p >= fill.price),
            } {
                return Err("rounded protection crosses entry".into());
            }
            (stop, target)
        } else {
            (stop, target)
        };
        protection.stop.price = stop;
        if let (Some(leg), Some(price)) = (&mut protection.target, target) {
            leg.price = price;
        }
        let protection_ids = self
            .venue
            .place_protection_orders(
                &self.symbol,
                direction,
                fill.quantity,
                protection,
                self.config.paper.size_decimals,
                &trade_id,
            )
            .await
            .inspect_err(|error| {
                if let Some(rec) = &self.audit {
                    rec.failure(
                        "place_protection_orders",
                        &error.clone().into_exchange_error(),
                    )
                }
            })
            .map_err(|error| error.to_string())?;
        let event = JournalEvent {
            bot_name: self.config.bot_name.clone(),
            network: self.config.network.clone(),
            mode: Mode::Paper,
            event_id: format!("{trade_id}:open"),
            trade_id: trade_id.clone(),
            event_type: EventType::Open,
            market: self.config.market.clone(),
            direction,
            timestamp: Timestamp(observed_at_ms.max(0) as u64),
            quote_timestamp: Timestamp(observed_at_ms.max(0) as u64),
            signal_candle_time: Timestamp(signal.candle_open_time.max(0) as u64),
            bid: quote.bid,
            ask: quote.ask,
            price: fill.price,
            quantity: fill.quantity,
            spread: quote.ask - quote.bid,
            slippage: match direction {
                Direction::Long => (fill.price - quote.ask).max(Decimal::ZERO),
                Direction::Short => (quote.bid - fill.price).max(Decimal::ZERO),
            },
            fee,
            balance: previous_journal_balance
                .checked_sub(fee)
                .ok_or_else(|| "paper balance overflow".to_string())?,
            stop,
            target,
            reason: ExitReason::Signal,
            realized_pnl: None,
            funding: Some(Decimal::ZERO),
            exit_price_source: None,
            exit_evidence: None,
            trigger_candle: None,
            position: Some(OpenPosition {
                trade_id: trade_id.clone(),
                market: self.config.market.clone(),
                direction,
                quantity: fill.quantity,
                entry_price: fill.price,
                entry_fee: fee,
                size_decimals: Some(self.config.paper.size_decimals),
                stop,
                target,
                opened_at: Timestamp(observed_at_ms.max(0) as u64),
                signal_candle_time: Timestamp(signal.candle_open_time.max(0) as u64),
                protection_generation: Some(0),
                funding_settled_through: None,
                protection_evaluated_through: None,
            }),
        };
        intent
            .record_authoritative_fill(
                fill.order_id,
                event.quantity,
                event.price,
                event.fee,
                observed_at_ms,
            )
            .map_err(|error| error.to_string())?;
        intent
            .link_journal_event(&event.event_id, observed_at_ms)
            .map_err(|error| error.to_string())?;
        intent.mark_protected(observed_at_ms);
        let mut state = self.lock();
        // Simulated fills have no external side effects. Commit the intent and
        // journal under the same lock so a restart sees both or neither.
        state
            .runtime
            .append_event(event.clone())
            .map_err(|error| error.0)?;
        state.inner.entry_intents.insert(trade_id.clone(), intent);
        if let (Some(rec), Some(position)) = (&self.audit, &event.position) {
            rec.protection(position, stop, target, true, observed_at_ms);
        }
        state.inner.protection_ids.insert(
            trade_id.clone(),
            (
                protection_ids.stop.0.clone(),
                protection_ids.target.as_ref().map(|id| id.0.clone()),
            ),
        );
        state.inner.last_protection_verified_at_ms = observed_at_ms;
        state.inner.last_review_ms = observed_at_ms;
        let record = PaperFillRecord {
            order_id: fill.order_id,
            client_order_id: fill.client_order_id.map(|id| id.0),
            price: fill.price,
            quantity: fill.quantity,
            fee,
            realized_pnl: fill.realized_pnl,
            filled_at_ms: observed_at_ms,
            reason: "SIGNAL".into(),
            price_source: "venue_fill".into(),
            trigger_candle: None,
        };
        let result = PaperActionResult {
            event_id: event_id.to_string(),
            outcome: PaperActionOutcome::EntryFilled {
                trade_id,
                unfilled_quantity: quantity.saturating_sub(record.quantity).max(Decimal::ZERO),
                fill: record,
            },
        };
        state
            .inner
            .applied_actions
            .insert(event_id.to_string(), result.clone());
        drop(state);
        self.venue.entry_recorded();
        Ok(result)
    }

    /// Process a fresh book observation. Open-position risk is evaluated
    /// regardless of Play/Pause.
    pub async fn on_book(
        &self,
        event_id: &str,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
    ) -> Result<PaperActionResult, String> {
        self.on_book_at_cadence(
            event_id,
            quote,
            observed_at_ms,
            funding,
            Some(RiskTrigger::Book),
        )
        .await
    }

    /// Apply the same market observation, including independent protection,
    /// with the risk review selected by the comparison schedule.
    pub async fn on_book_at_cadence(
        &self,
        event_id: &str,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
        review_trigger: Option<RiskTrigger>,
    ) -> Result<PaperActionResult, String> {
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(existing);
        }
        let mut state = self.lock();
        let reviewed_at_ms = observed_at_ms.max(state.inner.now_ms);
        if observed_at_ms < 0
            || reviewed_at_ms - observed_at_ms > self.config.max_data_age_ms
            || state
                .inner
                .last_quote
                .as_ref()
                .is_some_and(|last| last.observed_at_ms > observed_at_ms)
        {
            return Ok(PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::Reconcile {
                    reason: "stale_risk_evidence".into(),
                },
            });
        }
        Self::advance_time_locked(&mut state, reviewed_at_ms)?;
        Self::remember_forecast(&mut state, reviewed_at_ms, funding);
        let observed_quote = StoredQuote::from_market_quote(quote, observed_at_ms);
        let position = SharedLedger::position_snapshot(&state);
        let Some(position) = position else {
            Self::refresh_accounting_locked(&mut state, reviewed_at_ms)?;
            state.inner.last_quote = Some(observed_quote);
            if !Self::accounting_ready(&state, reviewed_at_ms) {
                return Ok(accounting_pending(event_id));
            }
            state.inner.last_review_ms = reviewed_at_ms;
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::NoPosition,
            };
            state
                .inner
                .applied_actions
                .insert(event_id.to_string(), result.clone());
            return Ok(result);
        };
        drop(state);
        if let Some(result) = self
            .reconcile_protective_locked(event_id, &position, &observed_quote, reviewed_at_ms)
            .await?
        {
            return Ok(result);
        }
        {
            let mut state = self.lock();
            Self::refresh_accounting_locked(&mut state, reviewed_at_ms)?;
            state.inner.last_quote = Some(observed_quote);
        }
        let Some(trigger) = review_trigger else {
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::Hold,
            };
            self.finish_action(result.clone())?;
            if self.config.strategy_exit.is_some() {
                if let Some(exit) = self
                    .apply_strategy_exit(event_id, quote, observed_at_ms, reviewed_at_ms)
                    .await?
                {
                    return Ok(exit);
                }
            }
            return Ok(result);
        };
        let result = self
            .review_and_apply(event_id, trigger, &position, quote, reviewed_at_ms, funding)
            .await?;
        if matches!(result.outcome, PaperActionOutcome::Hold) && self.config.strategy_exit.is_some()
        {
            if let Some(exit) = self
                .apply_strategy_exit(event_id, quote, observed_at_ms, reviewed_at_ms)
                .await?
            {
                return Ok(exit);
            }
        }
        Ok(result)
    }

    fn record_strategy_exit_gap(&self, from: i64, to: i64, trade: &str) {
        let Some(rec) = &self.audit else {
            return;
        };
        let key = format!("gap:{from}:{to}:{trade}");
        let mut state = self.lock();
        if state.inner.strategy_exit_audit_key.as_deref() == Some(&key) {
            return;
        }
        rec.observe(
            ::audit::AuditEvent::AuditGap(::audit::AuditGapRecord {
                from_ms: from,
                to_ms: to,
                reason: "strategy_exit_replay_unavailable".into(),
                dropped_records: 0,
                last_confirmed_seq: None,
                last_confirmed_record_id: None,
            }),
            to,
            None,
            Some(trade),
        );
        state.inner.strategy_exit_audit_key = Some(key);
    }

    fn record_strategy_exit_evaluation(
        &self,
        evaluation: Option<&::audit::StrategyExitEvaluatedRecord>,
        from: i64,
        observed_at_ms: i64,
        trade: &str,
        continuation: bool,
    ) {
        let Some(rec) = &self.audit else {
            return;
        };
        let Some(evaluation) = evaluation else {
            self.record_strategy_exit_gap(from, observed_at_ms, trade);
            return;
        };
        let Some(day) =
            chrono::DateTime::from_timestamp_millis(observed_at_ms).map(|t| t.date_naive())
        else {
            rec.loss();
            return;
        };
        let mut stable = evaluation.clone();
        if let Some(fields) = stable.input.as_object_mut() {
            fields.remove("observed_at_ms");
        }
        let Ok(bytes) = serde_json::to_vec(&stable) else {
            rec.loss();
            return;
        };
        let key = format!("evaluation:{day}:{:x}", Sha256::digest(bytes));
        let mut state = self.lock();
        if !continuation && state.inner.strategy_exit_audit_key.as_deref() == Some(&key) {
            return;
        }
        rec.observe(
            ::audit::AuditEvent::StrategyExitEvaluated(Box::new(evaluation.clone())),
            observed_at_ms,
            None,
            Some(trade),
        );
        state.inner.strategy_exit_audit_key = Some(key);
    }

    async fn apply_strategy_exit(
        &self,
        event_id: &str,
        quote: &MarketQuote,
        quote_at_ms: i64,
        observed_at_ms: i64,
    ) -> Result<Option<PaperActionResult>, String> {
        let Some(config) = &self.config.strategy_exit else {
            return Ok(None);
        };
        // The candle cache does not retain each candle's receipt time. A book
        // older than the current observation may predate the decision data.
        if quote_at_ms < observed_at_ms {
            return Ok(None);
        }
        let (position, pending, candles, restore) = {
            let state = self.lock();
            let Some(position) = SharedLedger::position_snapshot(&state) else {
                return Ok(None);
            };
            let candles = state
                .inner
                .candles_by_timeframe
                .get(&timeframe_ms(config.interval_ms))
                .into_iter()
                .flatten()
                .filter(|candle| candle.close_time <= quote_at_ms)
                .map(PaperCandle::to_strategy)
                .collect::<Vec<_>>();
            (
                position,
                state.inner.strategy_exit.clone(),
                candles,
                state.inner.restore_strategy_exit,
            )
        };
        let boundary = observed_at_ms - observed_at_ms.rem_euclid(config.interval_ms);
        let gap_from = candles.last().map_or_else(
            || boundary.saturating_sub(config.interval_ms).max(0),
            |candle| candle.open_time,
        );
        let (signal, evaluation) = if let Some(pending) = &pending {
            (Some(pending.signal.clone()), pending.evaluation.clone())
        } else {
            if !self.strategy_exit_warmup_ready(&self.lock(), observed_at_ms) {
                self.record_strategy_exit_gap(gap_from, observed_at_ms, &position.trade_id);
                return Ok(None);
            }
            let input = ExitReplayInput {
                fast_period: config.fast_period,
                slow_period: config.slow_period,
                interval_ms: config.interval_ms,
                trade_id: position.trade_id.clone(),
                market: position.market.clone(),
                direction: position.direction,
                opened_at: position.opened_at,
                observed_at_ms,
                candles,
            };
            let decision = input.evaluate()?;
            let record = strategy_exit_evaluation_record(input, &decision)?;
            (decision, record)
        };
        self.record_strategy_exit_evaluation(
            evaluation.as_ref(),
            gap_from,
            observed_at_ms,
            &position.trade_id,
            pending.is_some(),
        );
        let Some(signal) = signal else {
            return Ok(None);
        };
        if signal.trade_id != position.trade_id
            || signal.market != position.market
            || signal.position_direction != position.direction
        {
            return Err("pending paper strategy exit does not match the position".into());
        }
        if signal.candle_closed_at.0
            > u64::try_from(quote_at_ms).map_err(|_| "invalid strategy quote time")?
        {
            return Ok(None);
        }
        if restore {
            let prior = pending
                .as_ref()
                .ok_or("missing paper strategy exit recovery")?;
            let fill = domain::model::Fill {
                order_id: prior.last_fill.order_id,
                client_order_id: prior
                    .last_fill
                    .client_order_id
                    .clone()
                    .map(ClientOrderId::new),
                price: prior.last_fill.price,
                quantity: prior.last_fill.quantity,
                fee: Some(prior.last_fill.fee),
                realized_pnl: prior.last_fill.realized_pnl,
            };
            self.venue
                .restore_strategy_exit(&signal, &fill)
                .await
                .map_err(|e| e.to_string())?;
            self.lock().inner.restore_strategy_exit = false;
        }
        {
            let mut state = self.lock();
            state.inner.applied_actions.remove(event_id);
            state.inner.pending_action = true;
        }
        let client_id = pending.as_ref().map_or_else(
            || signal.id(),
            |prior| format!("{}:after:{}", signal.id(), prior.last_fill.order_id),
        );
        let order = Order {
            trade: &position.trade_id,
            intent: None,
            client: &client_id,
        };
        if let Some(rec) = &self.audit {
            if let Some(price) =
                self.venue
                    .ioc_limit(&self.config.market, signal.closing_direction(), quote)
            {
                order.submitted(
                    rec,
                    observed_at_ms,
                    signal.closing_direction(),
                    position.quantity,
                    price,
                    true,
                );
            } else {
                rec.loss();
            }
        }
        let outcome = match &pending {
            Some(prior) => {
                self.venue
                    .continue_strategy_exit(&signal, prior.last_fill.order_id, quote)
                    .await
            }
            None => self.venue.execute_strategy_exit(&signal, quote).await,
        };
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                if let Some(rec) = &self.audit {
                    order.failed(rec, observed_at_ms, &paper_exit_failure(&error));
                }
                self.lock().inner.pending_action = false;
                return Err(error.to_string());
            }
        };
        match outcome {
            PaperExitOutcome::ProtectionPending => {
                if let Some(rec) = &self.audit {
                    order.outcome(
                        rec,
                        observed_at_ms,
                        ::audit::OrderOutcomeKind::Unfilled,
                        None,
                    );
                }
                let observed_quote = StoredQuote::from_market_quote(quote, quote_at_ms);
                let result = self
                    .reconcile_protective_locked(
                        event_id,
                        &position,
                        &observed_quote,
                        observed_at_ms,
                    )
                    .await?;
                result
                    .map(Some)
                    .ok_or_else(|| "strategy exit yielded without a protective fill".into())
            }
            PaperExitOutcome::StrategyFill(fill) => self
                .apply_strategy_fill(
                    event_id,
                    &position,
                    &signal,
                    fill,
                    quote,
                    quote_at_ms,
                    observed_at_ms,
                    evaluation,
                )
                .await
                .map(Some),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_strategy_fill(
        &self,
        event_id: &str,
        position: &OpenPosition,
        signal: &StrategyExit,
        fill: domain::model::Fill,
        quote: &MarketQuote,
        quote_at_ms: i64,
        observed_at_ms: i64,
        evaluation: Option<::audit::StrategyExitEvaluatedRecord>,
    ) -> Result<PaperActionResult, String> {
        let fee = fill.fee.ok_or("paper strategy fill is missing its fee")?;
        let fee = if self.requires_oracle() {
            self.taker_fee(fill.price, fill.quantity)?
        } else {
            fee
        };
        let mut state = self.lock();
        let mark = state
            .inner
            .last_quote
            .as_ref()
            .and_then(|stored| stored.mark().ok());
        let accounting = state
            .runtime
            .accounting(observed_at_ms, mark)
            .map_err(|error| error.0)?;
        let journal_event_id = format!(
            "{}:strategy:{}:{}",
            position.trade_id, signal.candle_closed_at.0, fill.order_id
        );
        let event = build_exit_event(
            &self.config,
            position,
            &JournalFill {
                price: fill.price,
                quantity: fill.quantity,
                fee,
                timestamp: observed_at_ms,
                quote_timestamp: quote_at_ms,
                bid: quote.bid,
                ask: quote.ask,
                reason: ExitReason::Strategy,
                evidence: journal::ExitEvidence {
                    quote_source: domain::trace::QuoteSource::Book,
                    client_order_id: fill.client_order_id.as_ref().map(|id| id.0.clone()),
                    order_ids: vec![fill.order_id],
                    fill_ids: Vec::new(),
                    candle_available: false,
                    strategy_candle_close: Some(signal.candle_closed_at),
                    funding_complete_through: state
                        .runtime
                        .persisted_state()
                        .funding_complete_through,
                },
                exit_price_source: journal::ExitPriceSource::VenueFill,
                trigger_candle: None,
                journal_event_id: journal_event_id.clone(),
            },
            accounting.journal.balance,
        )?;
        let residual = event.position.clone();
        if let Some(rec) = &self.audit {
            let client = fill
                .client_order_id
                .as_ref()
                .map(|id| id.0.as_str())
                .ok_or("strategy fill missing client id")?;
            Order {
                trade: &position.trade_id,
                intent: None,
                client,
            }
            .filled(
                rec,
                observed_at_ms,
                position.quantity,
                fill.order_id,
                fill.quantity,
                fill.price,
                fee,
            );
        }
        state.append_exit(event)?;
        let record = PaperFillRecord {
            order_id: fill.order_id,
            client_order_id: fill.client_order_id.map(|id| id.0),
            price: fill.price,
            quantity: fill.quantity,
            fee,
            realized_pnl: fill.realized_pnl,
            filled_at_ms: observed_at_ms,
            reason: "STRATEGY".into(),
            price_source: "venue_fill".into(),
            trigger_candle: None,
        };
        let outcome = if let Some(residual) = &residual {
            state.inner.strategy_exit = Some(PendingStrategyExit {
                signal: signal.clone(),
                last_fill: record.clone(),
                evaluation,
            });
            PaperActionOutcome::StrategyReduce {
                residual_quantity: residual.quantity,
                fill: record,
                journal_event_id,
            }
        } else {
            PaperActionOutcome::StrategyClose {
                fill: record,
                journal_event_id,
            }
        };
        state.inner.pending_action = false;
        let result = PaperActionResult {
            event_id: event_id.into(),
            outcome,
        };
        state
            .inner
            .applied_actions
            .insert(event_id.into(), result.clone());
        let remaining_quote = consume_closing_liquidity(quote, position.direction, fill.quantity);
        state.inner.last_quote = Some(StoredQuote::from_market_quote(
            &remaining_quote,
            quote_at_ms,
        ));
        drop(state);
        if let Some(residual) = residual {
            self.verify_residual_stop(&residual, observed_at_ms).await?;
        }
        Ok(result)
    }

    /// A settled funding event (or funding wakeup) reconciles the durable
    /// payment and runs an open-position risk review under its own event ID.
    pub async fn on_funding_settled(
        &self,
        event_id: &str,
        observed_at_ms: i64,
        funding_forecast: Option<&FundingForecast>,
    ) -> Result<PaperActionResult, String> {
        self.review_last_quote(
            event_id,
            RiskTrigger::FundingSettled,
            observed_at_ms,
            funding_forecast,
        )
        .await
    }

    async fn review_last_quote(
        &self,
        event_id: &str,
        trigger: RiskTrigger,
        observed_at_ms: i64,
        funding_forecast: Option<&FundingForecast>,
    ) -> Result<PaperActionResult, String> {
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(existing);
        }
        let mut state = self.lock();
        Self::advance_time_locked(&mut state, observed_at_ms)?;
        Self::remember_forecast(&mut state, observed_at_ms, funding_forecast);
        let quote = state.inner.last_quote.clone();
        let position = SharedLedger::position_snapshot(&state);
        drop(state);
        let Some(position) = position else {
            let mut state = self.lock();
            Self::refresh_accounting_locked(&mut state, observed_at_ms)?;
            if !Self::accounting_ready(&state, observed_at_ms) {
                return Ok(accounting_pending(event_id));
            }
            state.inner.last_review_ms = observed_at_ms;
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::NoPosition,
            };
            state
                .inner
                .applied_actions
                .insert(event_id.to_string(), result.clone());
            return Ok(result);
        };
        let Some(quote) = quote else {
            return Ok(PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::Reconcile {
                    reason: "missing_risk_evidence".into(),
                },
            });
        };
        if let Some(result) = self
            .reconcile_protective_locked(event_id, &position, &quote, observed_at_ms)
            .await?
        {
            return Ok(result);
        }
        {
            let mut state = self.lock();
            Self::refresh_accounting_locked(&mut state, observed_at_ms)?;
            if !Self::accounting_ready(&state, observed_at_ms) {
                return Ok(accounting_pending(event_id));
            }
        }
        if observed_at_ms - quote.observed_at_ms > self.config.max_data_age_ms {
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::Reconcile {
                    reason: "stale_risk_evidence".into(),
                },
            };
            let mut state = self.lock();
            state.inner.last_review_ms = observed_at_ms;
            state
                .inner
                .applied_actions
                .insert(event_id.to_string(), result.clone());
            return Ok(result);
        }
        if trigger == RiskTrigger::BeforeFunding && funding_forecast.is_none() {
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::Reconcile {
                    reason: "funding_forecast_unavailable".into(),
                },
            };
            self.finish_action(result.clone())?;
            return Ok(result);
        }
        self.review_and_apply(
            event_id,
            trigger,
            &position,
            &quote.to_market_quote(),
            observed_at_ms,
            funding_forecast,
        )
        .await
    }

    /// Process a protection-change event or reconcile an observable
    /// protective fill before any further risk action.
    pub async fn on_protection_event(
        &self,
        event_id: &str,
        observed_at_ms: i64,
    ) -> Result<PaperActionResult, String> {
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(existing);
        }
        let mut state = self.lock();
        Self::advance_time_locked(&mut state, observed_at_ms)?;
        let position = SharedLedger::position_snapshot(&state);
        let quote = state.inner.last_quote.clone();
        drop(state);
        let Some(position) = position else {
            let mut state = self.lock();
            Self::refresh_accounting_locked(&mut state, observed_at_ms)?;
            let result = PaperActionResult {
                event_id: event_id.to_string(),
                outcome: PaperActionOutcome::NoPosition,
            };
            state
                .inner
                .applied_actions
                .insert(event_id.to_string(), result.clone());
            return Ok(result);
        };
        let Some(quote) = quote else {
            return Err("protection review requires a book quote".into());
        };
        if let Some(result) = self
            .reconcile_protective_locked(event_id, &position, &quote, observed_at_ms)
            .await?
        {
            return Ok(result);
        }
        Self::refresh_accounting_locked(&mut self.lock(), observed_at_ms)?;
        self.review_and_apply(
            event_id,
            RiskTrigger::ProtectionChanged,
            &position,
            &quote.to_market_quote(),
            observed_at_ms,
            None,
        )
        .await
    }

    async fn reconcile_protective_locked(
        &self,
        event_id: &str,
        position: &OpenPosition,
        quote: &StoredQuote,
        observed_at_ms: i64,
    ) -> Result<Option<PaperActionResult>, String> {
        let (stop_id, target_id) = {
            let state = self.lock();
            state
                .inner
                .protection_ids
                .get(&position.trade_id)
                .cloned()
                .unwrap_or_else(|| {
                    (
                        format!("{}:stop", position.trade_id),
                        position
                            .target
                            .map(|_| format!("{}:target", position.trade_id)),
                    )
                })
        };
        let mut ids = vec![ClientOrderId::new(stop_id.clone())];
        if let Some(target) = &target_id {
            ids.push(ClientOrderId::new(target.clone()));
        }
        let start = Timestamp(position.opened_at.0);
        let fills = self
            .venue
            .protective_fills(&self.symbol, start, &ids)
            .await
            .inspect_err(|error| {
                if let Some(rec) = &self.audit {
                    rec.failure("protective_fills", error)
                }
            })
            .map_err(|error| error.to_string())?;
        let Some(mut fill) = fills.into_iter().next() else {
            return Ok(None);
        };
        if self.requires_oracle() {
            // The protection model already applied exit slippage. Round the
            // resulting execution adversely, keeping the trigger unchanged.
            fill.price = hyperliquid::perp_book_price(
                fill.price,
                self.config.paper.size_decimals,
                position.direction == Direction::Short,
            )
            .ok_or("invalid protective execution price")?;
            fill.fee = self.taker_fee(fill.price, fill.size)?;
            fill.closed_pnl = exit_gross(position, fill.price, fill.size)?;
        }
        let reason = if fill.client_order_id.0 == stop_id {
            ExitReason::Stop
        } else {
            ExitReason::Target
        };
        let trigger_candle = fill.trigger_candle.clone();
        let journal_event_id = format!("{}:protective:{}", position.trade_id, fill.tid);
        let filled_at = fill.time.0 as i64;
        let mut state = self.lock();
        if state.inner.applied_risks.contains_key(event_id) {
            // Already journaled under this event.
            let stored = state.inner.applied_actions.get(event_id).cloned();
            if let Some(stored) = stored {
                return Ok(Some(stored));
            }
        }
        // A protective fill must be recorded even while settlement evidence
        // is missing. Its journal balance does not include pending funding.
        let persisted = state.runtime.persisted_state();
        let previous_journal_balance = journal::replay(
            &persisted.events,
            persisted.seed_capital,
            &persisted.capital_epochs,
            fill.time,
        )
        .map_err(|error| error.0)?
        .balance;
        let event = build_exit_event(
            &self.config,
            position,
            &JournalFill {
                price: fill.price,
                quantity: fill.size,
                fee: fill.fee,
                timestamp: filled_at,
                quote_timestamp: quote.observed_at_ms,
                bid: quote.bid,
                ask: quote.ask,
                reason,
                evidence: journal::ExitEvidence {
                    quote_source: domain::trace::QuoteSource::Book,
                    client_order_id: Some(fill.client_order_id.0.clone()),
                    order_ids: vec![fill.order_id],
                    fill_ids: vec![fill.tid],
                    candle_available: trigger_candle.is_some(),
                    strategy_candle_close: None,
                    funding_complete_through: persisted.funding_complete_through,
                },
                exit_price_source: journal::ExitPriceSource::TradeOhlc,
                trigger_candle,
                journal_event_id: journal_event_id.clone(),
            },
            previous_journal_balance,
        )?;
        if let Some(rec) = &self.audit {
            Order {
                trade: &position.trade_id,
                intent: None,
                client: &fill.client_order_id.0,
            }
            .filled(
                rec,
                filled_at,
                position.quantity,
                fill.order_id,
                fill.size,
                fill.price,
                fill.fee,
            );
        }
        let residual = event.position.clone();
        state.append_exit(event)?;
        let residual_quantity = residual
            .as_ref()
            .map(|position| position.quantity)
            .unwrap_or(Decimal::ZERO);
        let record = PaperFillRecord {
            order_id: fill.order_id,
            client_order_id: Some(fill.client_order_id.0.clone()),
            price: fill.price,
            quantity: fill.size,
            fee: fill.fee,
            realized_pnl: Some(fill.closed_pnl),
            filled_at_ms: filled_at,
            reason: format!("{reason:?}").to_uppercase(),
            price_source: "trade_ohlc".into(),
            trigger_candle: fill.trigger_candle.clone(),
        };
        let outcome = if residual_quantity > Decimal::ZERO {
            PaperActionOutcome::ProtectionFill {
                fill: record.clone(),
                journal_event_id: journal_event_id.clone(),
                residual_quantity,
            }
        } else {
            PaperActionOutcome::ProtectiveSettled {
                fill: record.clone(),
                journal_event_id: journal_event_id.clone(),
                residual_quantity: Decimal::ZERO,
            }
        };
        state.inner.pending_action = false;
        let result = PaperActionResult {
            event_id: event_id.to_string(),
            outcome,
        };
        state
            .inner
            .applied_actions
            .insert(event_id.to_string(), result.clone());
        Self::refresh_accounting_locked(&mut state, observed_at_ms)?;
        if state
            .inner
            .last_quote
            .as_ref()
            .is_none_or(|last| last.observed_at_ms <= quote.observed_at_ms)
        {
            state.inner.last_quote = Some(quote.clone());
        }
        // Reassess a residual under a fresh event ID after a partial
        // protective fill.
        drop(state);
        if let Some(residual) = residual {
            let fresh_id = format!("{event_id}:residual:{}", fill.tid);
            let _ = Box::pin(self.review_and_apply(
                &fresh_id,
                RiskTrigger::Fill,
                &residual,
                &quote.to_market_quote(),
                observed_at_ms.max(filled_at),
                None,
            ))
            .await;
        }
        Ok(Some(result))
    }

    #[allow(clippy::too_many_arguments)]
    async fn review_and_apply(
        &self,
        event_id: &str,
        trigger: RiskTrigger,
        position: &OpenPosition,
        quote: &MarketQuote,
        observed_at_ms: i64,
        funding: Option<&FundingForecast>,
    ) -> Result<PaperActionResult, String> {
        if let Some(existing) = self.lock().inner.applied_actions.get(event_id).cloned() {
            return Ok(existing);
        }
        let (quote_obs, protection_obs, mark) = {
            let state = self.lock();
            if !Self::accounting_ready(&state, observed_at_ms) {
                return Ok(accounting_pending(event_id));
            }
            let quote_obs = state
                .inner
                .last_quote
                .as_ref()
                .map(|stored| stored.observed_at_ms)
                .unwrap_or(observed_at_ms);
            (
                quote_obs.min(observed_at_ms),
                state
                    .inner
                    .last_protection_verified_at_ms
                    .min(observed_at_ms),
                state
                    .inner
                    .last_quote
                    .as_ref()
                    .and_then(|stored| stored.mark().ok())
                    .or_else(|| {
                        quote
                            .bid
                            .checked_add(quote.ask)
                            .and_then(|sum| sum.checked_div(Decimal::from(2)))
                    })
                    .ok_or_else(|| "verified mark unavailable".to_string())?,
            )
        };
        let direction = match position.direction {
            Direction::Long => RiskDirection::Long,
            Direction::Short => RiskDirection::Short,
        };
        let executable = match executable_close_price(
            quote,
            direction,
            position.quantity,
            self.config.risk.slippage_bps,
            self.config.risk.thin_book_bps,
        ) {
            Ok(executable) => executable,
            Err(error) => {
                let mut state = self.lock();
                state.inner.last_review_ms = observed_at_ms;
                let result = PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Reconcile { reason: error.0 },
                };
                state
                    .inner
                    .applied_actions
                    .insert(event_id.to_string(), result.clone());
                return Ok(result);
            }
        };
        let stop_id = {
            let state = self.lock();
            state
                .inner
                .protection_ids
                .get(&position.trade_id)
                .map(|(stop, _)| stop.clone())
                .unwrap_or_else(|| format!("{}:stop", position.trade_id))
        };
        let orders = {
            self.venue
                .open_orders(&self.symbol)
                .await
                .inspect_err(|error| {
                    if let Some(rec) = &self.audit {
                        rec.failure("open_orders", error)
                    }
                })
                .map_err(|error| error.to_string())?
        };
        let stop_order = orders.iter().find(|order| {
            order.client_order_id == ClientOrderId::new(stop_id.clone())
                && order.is_trigger
                && order.reduce_only
                && order.trigger_price.is_some()
        });
        let tolerance = position
            .size_decimals
            .map(|decimals| Decimal::try_from(quantity_tolerance(decimals)))
            .transpose()
            .map_err(|_| "invalid quantity tolerance".to_string())?;
        let stop_verified = tolerance.is_some_and(|tolerance| {
            stop_order.is_some_and(|order| {
                order
                    .size
                    .checked_add(tolerance)
                    .is_some_and(|covered| covered >= position.quantity)
            })
        });
        let stop_covered_quantity = if stop_verified {
            position.quantity
        } else {
            Decimal::ZERO
        };
        let stop_trigger = stop_order
            .and_then(|order| order.trigger_price)
            .unwrap_or(position.stop);
        if let Some(rec) = &self.audit {
            rec.protection(
                position,
                stop_trigger,
                position.target,
                stop_verified,
                observed_at_ms,
            );
        }
        if stop_verified {
            let mut state = self.lock();
            state.inner.last_protection_verified_at_ms = observed_at_ms;
        }
        let observations = OpenRiskObservations {
            event_id: event_id.to_string(),
            trigger,
            now_ms: observed_at_ms,
            quote_as_of_ms: quote_obs,
            protection_as_of_ms: if stop_verified {
                observed_at_ms
            } else {
                protection_obs
            },
            mark_price: mark,
            executable_close_price: executable,
            stop_trigger,
            stop_covered_quantity,
            next_funding_debit_per_unit: Decimal::ZERO,
            action_pending: false,
        };
        let decision = {
            let mut state = self.lock();
            state.inner.last_review_ms = observed_at_ms;
            let reviewed = state
                .runtime
                .review_open_position_with_funding(&observations, funding)
                .map_err(|error| error.0)?;
            state.inner.applied_risks.insert(
                event_id.to_string(),
                AppliedRiskResult {
                    decision: Some(format!("{reviewed:?}")),
                    fill: None,
                    journal_event_id: None,
                    residual_quantity: position.quantity,
                    protective_event_id: None,
                },
            );
            reviewed
        };
        match decision {
            PositionRiskDecision::Hold => {
                let result = PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Hold,
                };
                self.finish_action(result.clone())?;
                Ok(result)
            }
            PositionRiskDecision::Reconcile { reason } => {
                let result = PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Reconcile {
                        reason: reason.to_string(),
                    },
                };
                self.finish_action(result.clone())?;
                Ok(result)
            }
            PositionRiskDecision::Reduce { request } | PositionRiskDecision::Close { request } => {
                {
                    let mut state = self.lock();
                    state.inner.pending_action = true;
                }
                let id = request.id();
                let order = Order {
                    trade: &position.trade_id,
                    intent: None,
                    client: &id,
                };
                if let Some(rec) = &self.audit {
                    let direction = match position.direction {
                        Direction::Long => Direction::Short,
                        Direction::Short => Direction::Long,
                    };
                    if let Some(price) = self.venue.ioc_limit(&self.config.market, direction, quote)
                    {
                        order.submitted(
                            rec,
                            observed_at_ms,
                            direction,
                            request.quantity,
                            price,
                            true,
                        );
                    } else {
                        rec.loss();
                    }
                }
                let outcome = match self.venue.execute_risk_exit(&request, quote).await {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        if let Some(rec) = &self.audit {
                            order.failed(rec, observed_at_ms, &paper_exit_failure(&error));
                        }
                        self.lock().inner.pending_action = false;
                        return Err(error.to_string());
                    }
                };
                match outcome {
                    PaperRiskExitOutcome::ProtectionPending => {
                        if let Some(rec) = &self.audit {
                            order.outcome(
                                rec,
                                observed_at_ms,
                                ::audit::OrderOutcomeKind::Unfilled,
                                None,
                            );
                        }
                        let stored = self
                            .reconcile_protective_locked(
                                event_id,
                                position,
                                &StoredQuote::from_market_quote(quote, quote_obs),
                                observed_at_ms,
                            )
                            .await?;
                        stored.ok_or_else(|| {
                            "paper risk exit yielded to protection but no protective fill was found"
                                .to_string()
                        })
                    }
                    PaperRiskExitOutcome::Fill(fill) => {
                        self.apply_risk_fill(
                            event_id,
                            position,
                            &request,
                            fill,
                            quote,
                            quote_obs,
                            observed_at_ms,
                        )
                        .await
                    }
                }
            }
        }
    }

    fn finish_action(&self, result: PaperActionResult) -> Result<(), String> {
        let mut state = self.lock();
        state
            .inner
            .applied_actions
            .insert(result.event_id.clone(), result);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_risk_fill(
        &self,
        event_id: &str,
        position: &OpenPosition,
        request: &domain::model::RiskExit,
        fill: domain::model::Fill,
        quote: &MarketQuote,
        quote_obs: i64,
        observed_at_ms: i64,
    ) -> Result<PaperActionResult, String> {
        let fee = fill
            .fee
            .ok_or_else(|| "paper risk fill is missing its fee".to_string())?;
        let fee = if self.requires_oracle() {
            self.taker_fee(fill.price, fill.quantity)?
        } else {
            fee
        };
        let mut state = self.lock();
        let mark = state
            .inner
            .last_quote
            .as_ref()
            .and_then(|stored| stored.mark().ok());
        let accounting = state
            .runtime
            .accounting(observed_at_ms, mark)
            .map_err(|error| error.0)?;
        let previous_journal_balance = accounting.journal.balance;
        let journal_event_id = format!("{}:risk:{}", position.trade_id, request.decision_id);
        let event = build_exit_event(
            &self.config,
            position,
            &JournalFill {
                price: fill.price,
                quantity: fill.quantity,
                fee,
                timestamp: observed_at_ms,
                quote_timestamp: quote_obs,
                bid: quote.bid,
                ask: quote.ask,
                reason: ExitReason::Risk,
                evidence: journal::ExitEvidence {
                    quote_source: domain::trace::QuoteSource::Book,
                    client_order_id: fill.client_order_id.as_ref().map(|id| id.0.clone()),
                    order_ids: vec![fill.order_id],
                    // Paper IOC fills have an order ID but no separate trade ID.
                    fill_ids: Vec::new(),
                    candle_available: false,
                    strategy_candle_close: None,
                    funding_complete_through: state
                        .runtime
                        .persisted_state()
                        .funding_complete_through,
                },
                exit_price_source: journal::ExitPriceSource::VenueFill,
                trigger_candle: None,
                journal_event_id: journal_event_id.clone(),
            },
            previous_journal_balance,
        )?;
        if let Some(rec) = &self.audit {
            Order {
                trade: &position.trade_id,
                intent: None,
                client: &request.id(),
            }
            .filled(
                rec,
                observed_at_ms,
                request.quantity,
                fill.order_id,
                fill.quantity,
                fill.price,
                fee,
            );
        }
        let residual = event.position.clone();
        state.append_exit(event)?;
        let residual_quantity = residual
            .as_ref()
            .map(|residual| residual.quantity)
            .unwrap_or(Decimal::ZERO);
        let record = PaperFillRecord {
            order_id: fill.order_id,
            client_order_id: fill.client_order_id.map(|id| id.0),
            price: fill.price,
            quantity: fill.quantity,
            fee,
            realized_pnl: fill.realized_pnl,
            filled_at_ms: observed_at_ms,
            reason: "RISK".into(),
            price_source: "venue_fill".into(),
            trigger_candle: None,
        };
        let outcome = if residual_quantity > Decimal::ZERO {
            PaperActionOutcome::RiskReduce {
                request_id: request.decision_id.clone(),
                residual_quantity,
                fill: record.clone(),
                journal_event_id: journal_event_id.clone(),
            }
        } else {
            PaperActionOutcome::RiskClose {
                request_id: request.decision_id.clone(),
                fill: record.clone(),
                journal_event_id: journal_event_id.clone(),
            }
        };
        state.inner.pending_action = false;
        let result = PaperActionResult {
            event_id: event_id.to_string(),
            outcome,
        };
        state
            .inner
            .applied_actions
            .insert(event_id.to_string(), result.clone());
        state.inner.applied_risks.insert(
            event_id.to_string(),
            AppliedRiskResult {
                decision: None,
                fill: Some(record),
                journal_event_id: Some(journal_event_id),
                residual_quantity,
                protective_event_id: None,
            },
        );
        let filled_quantity = fill.quantity;
        let band_exhausted = filled_quantity < request.quantity;
        let remaining_quote = consume_closing_liquidity(quote, position.direction, filled_quantity);
        if state
            .inner
            .last_quote
            .as_ref()
            .is_none_or(|last| last.observed_at_ms <= observed_at_ms)
        {
            state.inner.last_quote = Some(StoredQuote::from_market_quote(
                &remaining_quote,
                observed_at_ms,
            ));
        }
        drop(state);
        // Reassess the residual under a fresh event ID so stop coverage of
        // the actual residual is verified without double-counting liquidity
        // already consumed from this book snapshot.
        if let Some(residual) = residual {
            if band_exhausted {
                self.verify_residual_stop(&residual, observed_at_ms).await?;
            } else {
                let fresh_id = format!("{event_id}:residual");
                let _ = Box::pin(self.review_and_apply(
                    &fresh_id,
                    RiskTrigger::Fill,
                    &residual,
                    &remaining_quote,
                    observed_at_ms,
                    None,
                ))
                .await;
            }
        }
        Ok(result)
    }

    async fn verify_residual_stop(
        &self,
        residual: &OpenPosition,
        observed_at_ms: i64,
    ) -> Result<(), String> {
        let stop_id = {
            let state = self.lock();
            state
                .inner
                .protection_ids
                .get(&residual.trade_id)
                .map(|(stop, _)| stop.clone())
                .unwrap_or_else(|| format!("{}:stop", residual.trade_id))
        };
        let orders = self
            .venue
            .open_orders(&self.symbol)
            .await
            .inspect_err(|error| {
                if let Some(rec) = &self.audit {
                    rec.failure("open_orders", error)
                }
            })
            .map_err(|error| error.to_string())?;
        let tolerance = residual
            .size_decimals
            .map(|decimals| Decimal::try_from(quantity_tolerance(decimals)))
            .transpose()
            .map_err(|_| "invalid quantity tolerance".to_string())?;
        let stop_verified = tolerance.is_some_and(|tolerance| {
            orders.iter().any(|order| {
                order.client_order_id == ClientOrderId::new(stop_id.clone())
                    && order.is_trigger
                    && order.reduce_only
                    && order.trigger_price.is_some()
                    && order
                        .size
                        .checked_add(tolerance)
                        .is_some_and(|covered| covered >= residual.quantity)
            })
        });
        if let Some(rec) = &self.audit {
            rec.protection(
                residual,
                residual.stop,
                residual.target,
                stop_verified,
                observed_at_ms,
            );
        }
        if stop_verified {
            self.lock().inner.last_protection_verified_at_ms = observed_at_ms;
        }
        Ok(())
    }

    fn record_action(&self, result: PaperActionResult) -> Result<(), String> {
        let mut state = self.lock();
        state
            .inner
            .applied_actions
            .insert(result.event_id.clone(), result);
        Ok(())
    }
}

fn consume_closing_liquidity(
    quote: &MarketQuote,
    position_direction: Direction,
    consumed: Decimal,
) -> MarketQuote {
    let mut updated = quote.clone();
    let drain_levels = |levels: &Option<Vec<BookLevel>>| -> Option<Vec<BookLevel>> {
        let levels = levels.as_ref()?;
        let mut left = consumed;
        let mut remaining_levels = Vec::with_capacity(levels.len());
        for level in levels {
            if left <= Decimal::ZERO {
                remaining_levels.push(level.clone());
                continue;
            }
            if level.size <= left {
                left = left.checked_sub(level.size).unwrap_or(Decimal::ZERO);
            } else {
                let new_size = level.size.checked_sub(left).unwrap_or(Decimal::ZERO);
                left = Decimal::ZERO;
                remaining_levels.push(BookLevel {
                    price: level.price,
                    size: new_size,
                });
            }
        }
        Some(remaining_levels)
    };
    match position_direction {
        Direction::Long => {
            updated.bid_size = updated
                .bid_size
                .checked_sub(consumed)
                .unwrap_or(Decimal::ZERO)
                .max(Decimal::ZERO);
            updated.bid_levels = drain_levels(&updated.bid_levels);
            if let Some(best) = updated
                .bid_levels
                .as_ref()
                .and_then(|levels| levels.first())
            {
                updated.bid = best.price.min(updated.ask);
            }
        }
        Direction::Short => {
            updated.ask_size = updated
                .ask_size
                .checked_sub(consumed)
                .unwrap_or(Decimal::ZERO)
                .max(Decimal::ZERO);
            updated.ask_levels = drain_levels(&updated.ask_levels);
            if let Some(best) = updated
                .ask_levels
                .as_ref()
                .and_then(|levels| levels.first())
            {
                updated.ask = best.price.max(updated.bid);
            }
        }
    }
    updated
}

pub fn timeframe_ms(interval_ms: i64) -> String {
    if interval_ms % 86_400_000 == 0 {
        format!("{}d", interval_ms / 86_400_000)
    } else if interval_ms % 3_600_000 == 0 {
        format!("{}h", interval_ms / 3_600_000)
    } else {
        format!("{}m", interval_ms / 60_000)
    }
}

impl PaperLedgerState {
    fn empty() -> Self {
        Self {
            candles_by_timeframe: BTreeMap::new(),
            funding_rates: Vec::new(),
            decisions: None,
            strategy_exit: None,
            restore_strategy_exit: false,
            strategy_exit_audit_key: None,
            oracle_prices: None,
            funding_recovery: BTreeSet::new(),
            cursors: BTreeMap::new(),
            entry_intents: BTreeMap::new(),
            protection_ids: BTreeMap::new(),
            last_quote: None,
            now_ms: 0,
            applied_actions: BTreeMap::new(),
            applied_risks: BTreeMap::new(),
            paused: false,
            pause_reason: None,
            pending_action: false,
            last_review_ms: 0,
            reviewed_settlement_ms: None,
            next_settlement_ms: None,
            last_funding_check_ms: None,
            funding_forecast: None,
            last_protection_verified_at_ms: 0,
        }
    }
}

fn accounting_pending(event_id: &str) -> PaperActionResult {
    PaperActionResult {
        event_id: event_id.to_string(),
        outcome: PaperActionOutcome::Reconcile {
            reason: "risk_accounting_pending".into(),
        },
    }
}

pub(crate) fn position_before(
    events: &[JournalEvent],
    timestamp: Timestamp,
) -> Option<&OpenPosition> {
    let previous = events.partition_point(|event| event.timestamp < timestamp);
    events.get(previous.checked_sub(1)?)?.position.as_ref()
}

pub(crate) fn next_funding_hour(after: i64) -> Result<i64, String> {
    use chrono::{DateTime, DurationRound, TimeDelta};
    let hour = TimeDelta::hours(1);
    DateTime::from_timestamp_millis(after)
        .and_then(|time| time.duration_trunc(hour).ok())
        .and_then(|time| time.checked_add_signed(hour))
        .map(|time| time.timestamp_millis())
        .ok_or_else(|| "invalid paper funding hour".into())
}

fn paper_funding_window(
    position: &OpenPosition,
    from: i64,
    end: i64,
    ledger: &PaperLedgerState,
    payments: &mut Vec<SettledFunding>,
) -> Result<i64, String> {
    if end <= from {
        return Ok(end);
    }
    let rates = &ledger.funding_rates;
    let mut through = end;
    let mut hour = next_funding_hour(from)?;
    while hour <= through {
        let first = rates.partition_point(|rate| rate.time < hour);
        let last = (hour as u64).saturating_add(FUNDING_SETTLEMENT_OFFSET_MS);
        let mut published = rates
            .iter()
            .skip(first)
            .take_while(|rate| (rate.time as u64) <= last);
        match (published.next(), published.next()) {
            (None, _) => {
                through = hour - 1;
                break;
            }
            (Some(_), Some(_)) => return Err("multiple paper funding rates for one hour".into()),
            (Some(_), None) => {}
        }
        if hour == through {
            break;
        }
        hour = next_funding_hour(hour)?;
    }
    let first_rate = rates.partition_point(|rate| rate.time <= from);
    for rate in rates
        .iter()
        .skip(first_rate)
        .take_while(|rate| rate.time <= through)
    {
        let Some(payment) = paper_funding_payment(position, rate, ledger)? else {
            return Ok(rate.time - 1);
        };
        payments.push(payment);
    }
    Ok(through)
}

fn paper_funding_payment(
    position: &OpenPosition,
    rate: &FundingRateEntry,
    ledger: &PaperLedgerState,
) -> Result<Option<SettledFunding>, String> {
    let price = match &ledger.oracle_prices {
        Some(prices) => prices.get(&rate.time).copied(),
        None => ledger
            .candles_by_timeframe
            .get("5m")
            .and_then(|bars| {
                bars.iter().rev().find(|candle| {
                    candle.close_time <= rate.time
                        && candle.close_time.abs_diff(rate.time) <= FUNDING_SETTLEMENT_OFFSET_MS
                })
            })
            .map(|bar| bar.close),
    };
    let Some(price) = price else {
        return Ok(None);
    };
    let signed_rate = match position.direction {
        Direction::Long => rate.rate,
        Direction::Short => -rate.rate,
    };
    let amount = position
        .quantity
        .checked_mul(price)
        .and_then(|notional| notional.checked_mul(signed_rate))
        .ok_or_else(|| "paper funding amount overflow".to_string())?;
    let settled_at = Timestamp(rate.time as u64);
    Ok(Some(SettledFunding {
        id: RiskRuntime::funding_payment_id(settled_at),
        trade_id: position.trade_id.clone(),
        settled_at,
        amount,
    }))
}

fn utc_day_start(at_ms: i64) -> Result<i64, String> {
    use chrono::{DateTime, Utc};
    let dt = DateTime::<Utc>::from_timestamp_millis(at_ms)
        .filter(|_| at_ms >= 0)
        .ok_or_else(|| "invalid paper event timestamp".to_string())?;
    let midnight = dt
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| "invalid paper UTC day".to_string())?;
    let start = midnight.and_utc().timestamp_millis();
    Ok(start)
}

struct JournalFill {
    evidence: journal::ExitEvidence,
    price: Decimal,
    quantity: Decimal,
    fee: Decimal,
    timestamp: i64,
    quote_timestamp: i64,
    bid: Decimal,
    ask: Decimal,
    reason: ExitReason,
    exit_price_source: journal::ExitPriceSource,
    trigger_candle: Option<CandleSnapshot>,
    journal_event_id: String,
}

fn exit_gross(
    position: &OpenPosition,
    price: Decimal,
    quantity: Decimal,
) -> Result<Decimal, String> {
    match position.direction {
        Direction::Long => price.checked_sub(position.entry_price),
        Direction::Short => position.entry_price.checked_sub(price),
    }
    .and_then(|diff| diff.checked_mul(quantity))
    .ok_or_else(|| "paper exit gross P&L overflow".to_string())
}

fn next_protection_generation(generation: Option<u32>) -> Result<u32, String> {
    generation
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| "paper protection generation exhausted".to_string())
}

fn build_exit_event(
    config: &PaperRuntimeConfig,
    position: &OpenPosition,
    fill: &JournalFill,
    previous_journal_balance: Decimal,
) -> Result<JournalEvent, String> {
    if fill.quantity <= Decimal::ZERO
        || fill.quantity > position.quantity
        || fill.price <= Decimal::ZERO
        || fill.fee < Decimal::ZERO
    {
        return Err("invalid paper exit fill".into());
    }
    let gross = exit_gross(position, fill.price, fill.quantity)?;
    let closed_entry_fee = fill
        .quantity
        .checked_mul(position.entry_fee)
        .and_then(|value| value.checked_div(position.quantity))
        .ok_or_else(|| "paper entry fee attribution overflow".to_string())?;
    let realized = gross
        .checked_sub(closed_entry_fee)
        .and_then(|value| value.checked_sub(fill.fee))
        .ok_or_else(|| "paper exit P&L overflow".to_string())?;
    let balance = previous_journal_balance
        .checked_add(gross)
        .and_then(|value| value.checked_sub(fill.fee))
        .ok_or_else(|| "paper balance overflow".to_string())?;
    let residual_quantity = position
        .quantity
        .checked_sub(fill.quantity)
        .ok_or_else(|| "paper fill exceeds position".to_string())?;
    let size_decimals = position
        .size_decimals
        .ok_or_else(|| "paper position is missing size precision".to_string())?;
    let tolerance = Decimal::try_from(quantity_tolerance(size_decimals))
        .map_err(|_| "invalid quantity tolerance".to_string())?;
    let closing = residual_quantity <= tolerance;
    let residual_position = if closing {
        None
    } else {
        let residual_entry_fee = position
            .entry_fee
            .checked_sub(closed_entry_fee)
            .ok_or_else(|| "paper entry fee overflow".to_string())?;
        let evaluated = (fill.timestamp / PROTECTION_INTERVAL_MS * PROTECTION_INTERVAL_MS).max(0);
        Some(OpenPosition {
            quantity: residual_quantity,
            entry_fee: residual_entry_fee,
            protection_generation: Some(next_protection_generation(
                position.protection_generation,
            )?),
            protection_evaluated_through: Some(Timestamp(evaluated as u64)),
            funding_settled_through: position.funding_settled_through,
            ..position.clone()
        })
    };
    let quantity = if closing {
        position.quantity
    } else {
        fill.quantity
    };
    let reference = match fill.reason {
        ExitReason::Stop if fill.trigger_candle.is_some() => position.stop,
        ExitReason::Target if fill.trigger_candle.is_some() => position
            .target
            .ok_or("paper target fill without a target")?,
        _ => match position.direction {
            Direction::Long => fill.bid,
            Direction::Short => fill.ask,
        },
    };
    let slippage = match position.direction {
        Direction::Long => reference.checked_sub(fill.price),
        Direction::Short => fill.price.checked_sub(reference),
    }
    .ok_or("paper slippage overflow")?
    .max(Decimal::ZERO);
    Ok(JournalEvent {
        bot_name: config.bot_name.clone(),
        network: config.network.clone(),
        mode: Mode::Paper,
        event_id: fill.journal_event_id.clone(),
        trade_id: position.trade_id.clone(),
        event_type: if closing {
            EventType::Close
        } else {
            EventType::Reduce
        },
        market: config.market.clone(),
        direction: position.direction,
        timestamp: Timestamp(fill.timestamp.max(0) as u64),
        quote_timestamp: Timestamp(fill.quote_timestamp.max(0) as u64),
        signal_candle_time: position.signal_candle_time,
        bid: fill.bid,
        ask: fill.ask,
        price: fill.price,
        quantity,
        spread: fill
            .ask
            .checked_sub(fill.bid)
            .ok_or("paper spread overflow")?,
        slippage,
        fee: fill.fee,
        balance,
        stop: position.stop,
        target: position.target,
        reason: fill.reason,
        realized_pnl: Some(realized),
        funding: None,
        exit_price_source: Some(fill.exit_price_source),
        exit_evidence: Some(fill.evidence.clone()),
        trigger_candle: fill.trigger_candle.clone(),
        position: residual_position,
    })
}

#[allow(dead_code)]
fn _assert_serializable(_: &PaperExitOutcome, _: &CandleSnapshot, _: &MarketId, _: &PriceSource) {
    let _ = Timeframe("5m".to_string());
}

/// A simulated exit either applied nothing or awaits journal accounting,
/// which the venue reports as `Ambiguous`.
fn paper_exit_failure(error: &ExchangeError) -> WriteError {
    match error {
        ExchangeError::Ambiguous { .. } => WriteError::Unknown(error.clone()),
        _ => WriteError::Refused(error.clone()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn oversized_strategy_exit_history_remains_explicitly_unavailable() {
        let candle = strategies::Candle {
            open_time: 0,
            close_time: 300_000,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: None,
        };
        let input = ExitReplayInput {
            fast_period: 1,
            slow_period: 2,
            interval_ms: 300_000,
            trade_id: "trade".into(),
            market: "BTC".into(),
            direction: Direction::Long,
            opened_at: Timestamp(0),
            observed_at_ms: 300_000,
            candles: vec![candle; MAX_EXIT_AUDIT_BARS + 1],
        };
        assert!(strategy_exit_evaluation_record(input, &None)
            .unwrap()
            .is_none());
    }

    #[test]
    fn hostile_protection_generation_cannot_wrap() {
        assert_eq!(next_protection_generation(None).unwrap(), 1);
        assert_eq!(
            next_protection_generation(Some(u32::MAX - 1)).unwrap(),
            u32::MAX
        );
        assert!(next_protection_generation(Some(u32::MAX)).is_err());
    }

    #[test]
    fn paper_candle_round_trips_finite_ohlc() {
        let candle = Candle {
            open_time: 0,
            close_time: 300_000,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.5,
        };
        let stored = PaperCandle::from_venue(candle, Some(Decimal::new(12_345, 3))).unwrap();
        assert_eq!(stored.to_venue(), candle);
        assert_eq!(
            stored.to_strategy().volume,
            stored.volume.map(|volume| volume.as_f64())
        );
        assert!(PaperCandle::from_venue(
            Candle {
                open: f64::NAN,
                ..candle
            },
            None,
        )
        .is_err());
    }
}
