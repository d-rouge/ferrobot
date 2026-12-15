//! Event-driven paper risk runtime.
//!
//! Combines the durable [`RiskRuntime`], the paper venue, a journal-backed
//! `PaperLedger`, closed-candle/funding feeds and durable applied-event
//! deduplication. Entry signals are evaluated only on closed entry-timeframe
//! candles; book, fill, protection and funding events drive open-position risk
//! independently of Play/Pause.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use domain::model::{
    BookLevel, ClientOrderId, Direction, MarketQuote, Symbol, Timestamp,
    FUNDING_SETTLEMENT_OFFSET_MS,
};
use domain::quantity::quantity_tolerance;
use domain::trace::{CandleSnapshot, MarketId, Mode, PriceSource, Timeframe};
use domain::Decimal;
use exchange_port::ExecutionClient;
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

use crate::risk_runtime::{FundingForecast, OpenRiskObservations, PersistedRiskState, RiskRuntime};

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

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StrategyExecutionSettings {
    pub stop_atr_multiple: f64,
    pub target_r_multiple: Option<f64>,
    pub entry_history_bars: usize,
    pub trend_history_bars: usize,
}

impl Default for StrategyExecutionSettings {
    fn default() -> Self {
        Self {
            stop_atr_multiple: 1.0,
            target_r_multiple: None,
            entry_history_bars: 500,
            trend_history_bars: 500,
        }
    }
}

impl StrategyExecutionSettings {
    pub fn validate(self) -> Result<Self, String> {
        if !self.stop_atr_multiple.is_finite()
            || self.stop_atr_multiple <= 0.0
            || self
                .target_r_multiple
                .is_some_and(|ratio| !ratio.is_finite() || ratio <= 0.0)
            || !(1..=500).contains(&self.entry_history_bars)
            || !(1..=500).contains(&self.trend_history_bars)
        {
            return Err("invalid paper strategy execution settings".into());
        }
        Ok(self)
    }
}

impl PaperRuntimeConfig {
    pub fn validate(&self) -> Result<(), String> {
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

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PaperActionOutcome {
    NoPosition,
    Hold,
    EntryFilled {
        trade_id: String,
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

#[derive(Debug, Clone)]
struct PaperLedgerState {
    candles_by_timeframe: BTreeMap<String, Vec<PaperCandle>>,
    funding_rates: Vec<FundingRateEntry>,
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
    risk: PersistedRiskState,
    candles_by_timeframe: BTreeMap<String, Vec<PaperCandle>>,
    funding_rates: Vec<FundingRateEntry>,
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
    config: PaperRuntimeConfig,
    shared: Arc<Mutex<SharedState>>,
    venue: PaperVenue,
    symbol: Symbol,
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
        Self::assemble(config, runtime, PaperLedgerState::empty())
    }

    fn assemble(
        config: PaperRuntimeConfig,
        runtime: RiskRuntime,
        inner: PaperLedgerState,
    ) -> Result<Self, String> {
        let shared = Arc::new(Mutex::new(SharedState { inner, runtime }));
        let ledger = Arc::new(SharedLedger {
            shared: shared.clone(),
        });
        let venue = PaperVenue::new(config.paper.clone(), ledger.clone());
        let symbol = Symbol::from(config.market.clone());
        Ok(Self {
            config,
            shared,
            venue,
            symbol,
        })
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
        let state = self.lock();
        let persisted = PersistedPaperRuntime {
            risk: state.runtime.persisted_state().clone(),
            candles_by_timeframe: state.inner.candles_by_timeframe.clone(),
            funding_rates: state.inner.funding_rates.clone(),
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
            candles_by_timeframe: persisted.candles_by_timeframe,
            funding_rates: persisted.funding_rates,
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
        Self::assemble(config, runtime, inner)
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
            .map_err(|error| error.to_string())
    }

    pub fn paused(&self) -> bool {
        self.lock().inner.paused
    }

    pub fn entries_paused(&self) -> bool {
        let state = self.lock();
        state.inner.paused
            || state
                .runtime
                .day()
                .is_some_and(|day| day.daily_loss_latched())
    }

    pub(crate) fn entry_block_reason(&self) -> Option<String> {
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
        if entry.time <= 0 {
            return Err("invalid paper funding timestamp".into());
        }
        let mut state = self.lock();
        let timestamp = Timestamp(entry.time as u64);
        let persisted = state.runtime.persisted_state();
        let recovery = timestamp <= persisted.funding_complete_through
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
            *existing = stored;
        } else {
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
        let candles = state
            .inner
            .candles_by_timeframe
            .get("5m")
            .map(Vec::as_slice)
            .unwrap_or_default();
        let events = &persisted.events;
        let mut payments = Vec::new();
        // Old snapshots may have advanced the cutoff ahead of a delayed rate.
        // Recover those payments from the position held at the settlement.
        for &time in state.inner.funding_recovery.range(..=now_ms) {
            let rate = rates
                .binary_search_by_key(&time, |rate| rate.time)
                .ok()
                .and_then(|index| rates.get(index))
                .ok_or_else(|| "missing rate for pending paper funding recovery".to_string())?;
            let position = position_before(events, Timestamp(time as u64))
                .ok_or_else(|| "missing position for pending paper funding recovery".to_string())?;
            if let Some(payment) = paper_funding_payment(position, rate, candles)? {
                payments.push(payment);
            }
        }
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
                        paper_funding_window(held, covered, end, rates, candles, &mut payments)?;
                } else {
                    covered = end;
                }
                if covered < end {
                    break;
                }
                position = next_position;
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
        let (entry, trend) = {
            let state = self.lock();
            let history = |interval_ms, bars| {
                state
                    .inner
                    .candles_by_timeframe
                    .get(&timeframe_ms(interval_ms))
                    .into_iter()
                    .flatten()
                    .rev()
                    .filter(|stored| stored.close_time <= close_time)
                    .take(bars)
                    .map(PaperCandle::to_strategy)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
            };
            (
                history(strategy.entry_duration_ms(), execution.entry_history_bars),
                history(strategy.trend_duration_ms(), execution.trend_history_bars),
            )
        };
        let analysis = match strategy.analyze(trend_candles.unwrap_or(&trend), &entry, close_time) {
            Ok(analysis) => analysis,
            Err(error) => {
                return Ok(Some(PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Reconcile {
                        reason: error.to_string(),
                    },
                }))
            }
        };
        let Some(signal) = analysis.signal else {
            if analysis.reason != strategies::Reason::NotReady {
                self.record_action(PaperActionResult {
                    event_id: event_id.to_string(),
                    outcome: PaperActionOutcome::Hold,
                })?;
            }
            return Ok(None);
        };
        let direction = match signal.direction {
            strategies::Direction::Long => RiskDirection::Long,
            strategies::Direction::Short => RiskDirection::Short,
        };
        let risk_signal = RiskSignal {
            id: signal.id,
            market: signal.market,
            direction,
            candle_open_time: signal.candle.open_time,
            candle_close_time: signal.candle.close_time,
            entry_interval_ms: strategy.entry_duration_ms(),
            atr: Some(signal.indicators.atr),
            stop_loss: risk_engine::StopLoss::Distance(
                signal.indicators.atr * execution.stop_atr_multiple,
            ),
            take_profit: execution
                .target_r_multiple
                .map(risk_engine::TakeProfit::RiskMultiple),
        };
        self.on_signal(event_id, &risk_signal, quote, observed_at_ms, funding)
            .await
            .map(Some)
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
            || signal.candle_close_time - signal.candle_open_time != signal.entry_interval_ms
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
        let mut protection = plan.protection_request().map_err(|error| error.0)?;
        let fill_relative = signal.fill_relative_protection().map_err(|error| error.0)?;
        drop(state);
        let client_order_id = ClientOrderId::new(format!("paper-entry:{trade_id}"));
        let fill = self
            .venue
            .execute_ioc(
                &self.symbol,
                direction,
                quote,
                quantity,
                false,
                client_order_id,
            )
            .await
            .map_err(|error| error.to_string())?;
        let fee = fill
            .fee
            .ok_or_else(|| "paper entry fill is missing its fee".to_string())?;
        let (stop, target) = fill_relative.prices(
            fill.price,
            protection.stop.price,
            protection.target.as_ref().map(|leg| leg.price),
        );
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
        let mut state = self.lock();
        state.inner.protection_ids.insert(
            trade_id.clone(),
            (
                protection_ids.stop.0.clone(),
                protection_ids.target.as_ref().map(|id| id.0.clone()),
            ),
        );
        state.runtime.append_event(event).map_err(|error| error.0)?;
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
                fill: record,
            },
        };
        state
            .inner
            .applied_actions
            .insert(event_id.to_string(), result.clone());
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
            return Ok(result);
        };
        let result = self
            .review_and_apply(event_id, trigger, &position, quote, reviewed_at_ms, funding)
            .await?;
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
            .map_err(|error| error.to_string())?;
        let Some(fill) = fills.into_iter().next() else {
            return Ok(None);
        };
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
                exit_price_source: journal::ExitPriceSource::TradeOhlc,
                trigger_candle,
                journal_event_id: journal_event_id.clone(),
            },
            previous_journal_balance,
        )?;
        let residual = event.position.clone();
        state.runtime.append_event(event).map_err(|error| error.0)?;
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
                let outcome = match self.venue.execute_risk_exit(&request, quote).await {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        self.lock().inner.pending_action = false;
                        return Err(error.to_string());
                    }
                };
                match outcome {
                    PaperRiskExitOutcome::ProtectionPending => {
                        let stored = self
                            .reconcile_protective_locked(
                                event_id,
                                position,
                                &StoredQuote::from_market_quote(quote, observed_at_ms),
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
        observed_at_ms: i64,
    ) -> Result<PaperActionResult, String> {
        let fee = fill
            .fee
            .ok_or_else(|| "paper risk fill is missing its fee".to_string())?;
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
                quote_timestamp: observed_at_ms,
                bid: quote.bid,
                ask: quote.ask,
                reason: ExitReason::Risk,
                exit_price_source: journal::ExitPriceSource::VenueFill,
                trigger_candle: None,
                journal_event_id: journal_event_id.clone(),
            },
            previous_journal_balance,
        )?;
        let residual = event.position.clone();
        state.runtime.append_event(event).map_err(|error| error.0)?;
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

fn timeframe_ms(interval_ms: i64) -> String {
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
            funding_recovery: BTreeSet::new(),
            cursors: BTreeMap::new(),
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

fn position_before(events: &[JournalEvent], timestamp: Timestamp) -> Option<&OpenPosition> {
    let previous = events.partition_point(|event| event.timestamp < timestamp);
    events.get(previous.checked_sub(1)?)?.position.as_ref()
}

fn next_funding_hour(after: i64) -> Result<i64, String> {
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
    rates: &[FundingRateEntry],
    candles: &[PaperCandle],
    payments: &mut Vec<SettledFunding>,
) -> Result<i64, String> {
    if end <= from {
        return Ok(end);
    }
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
        let Some(payment) = paper_funding_payment(position, rate, candles)? else {
            return Ok(rate.time - 1);
        };
        payments.push(payment);
    }
    Ok(through)
}

fn paper_funding_payment(
    position: &OpenPosition,
    rate: &FundingRateEntry,
    candles: &[PaperCandle],
) -> Result<Option<SettledFunding>, String> {
    let Some(candle) = candles.iter().rev().find(|candle| {
        candle.close_time <= rate.time
            && candle.close_time.abs_diff(rate.time) <= FUNDING_SETTLEMENT_OFFSET_MS
    }) else {
        return Ok(None);
    };
    let signed_rate = match position.direction {
        Direction::Long => rate.rate,
        Direction::Short => -rate.rate,
    };
    let amount = position
        .quantity
        .checked_mul(candle.close)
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
    let gross = match position.direction {
        Direction::Long => fill
            .price
            .checked_sub(position.entry_price)
            .and_then(|diff| diff.checked_mul(fill.quantity)),
        Direction::Short => position
            .entry_price
            .checked_sub(fill.price)
            .and_then(|diff| diff.checked_mul(fill.quantity)),
    }
    .ok_or_else(|| "paper exit gross P&L overflow".to_string())?;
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
            protection_generation: Some(position.protection_generation.unwrap_or(0) + 1),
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
        trigger_candle: fill.trigger_candle.clone(),
        position: residual_position,
    })
}

#[allow(dead_code)]
fn _assert_serializable(_: &PaperExitOutcome, _: &CandleSnapshot, _: &MarketId, _: &PriceSource) {
    let _ = Timeframe("5m".to_string());
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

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
