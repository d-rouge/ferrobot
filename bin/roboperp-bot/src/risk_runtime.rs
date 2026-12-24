//! Per-bot risk runtime: immutable day snapshots, durable funding history,
//! capital epochs, approved trade budgets and decision review.
//!
//! State is serializable so a restart reloads the same opening snapshot,
//! funding watermark, budget and events before the next decision.

use std::collections::BTreeMap;
use std::fmt;

use domain::model::Timestamp;
use domain::trace::Mode;
use domain::Decimal;
use journal::{replay, JournalEvent, ReplayEpoch, RiskAccounting, RiskJournal, SettledFunding};
use risk_engine::{
    EntryAssessment, EntryReview, ExitReview, OpenPosition as RiskPosition, OpenRiskPosition,
    PerpetualRisk, PositionRiskDecision, RiskConfig, RiskDay, RiskError, RiskQuote, RiskSignal,
    RiskState, RiskTrigger,
};
use serde::{Deserialize, Serialize};
use telemetry::MongoStore;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeError(pub String);

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RuntimeError {}

impl From<RiskError> for RuntimeError {
    fn from(value: RiskError) -> Self {
        Self(value.0)
    }
}

impl From<journal::JournalError> for RuntimeError {
    fn from(value: journal::JournalError) -> Self {
        Self(value.0)
    }
}

fn error(message: &str) -> RuntimeError {
    RuntimeError(message.to_string())
}

/// Full execution scope bound to persisted risk data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeBinding {
    pub bot_name: String,
    pub account: String,
    pub network: String,
    pub market: String,
    pub mode: Mode,
}

/// Serializable durable risk state for one bot/account/market/mode scope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersistedRiskState {
    pub day: Option<RiskDay>,
    /// Immutable opening snapshots keyed by UTC calendar day.
    #[serde(default)]
    pub days: BTreeMap<String, RiskDay>,
    #[serde(default)]
    pub policy_version: String,
    #[serde(default)]
    pub scope: Option<ScopeBinding>,
    pub approved_budgets: BTreeMap<String, Decimal>,
    /// Durable journal projections (also recoverable from `events`).
    #[serde(default)]
    pub processed_signals: Vec<String>,
    #[serde(default)]
    pub trade_count: usize,
    #[serde(default)]
    pub last_closed_at: Option<Timestamp>,
    pub events: Vec<JournalEvent>,
    pub funding: Vec<SettledFunding>,
    pub funding_complete_through: Timestamp,
    pub capital_epochs: Vec<ReplayEpoch>,
    /// Lifetime allocation adjustments. Daily reviews use effective transfers
    /// relative to the allocation in the opening snapshot.
    pub net_transfers: Decimal,
    pub seed_capital: Decimal,
}

impl PersistedRiskState {
    fn new(seed_capital: Decimal) -> Self {
        Self {
            day: None,
            days: BTreeMap::new(),
            policy_version: String::new(),
            scope: None,
            approved_budgets: BTreeMap::new(),
            processed_signals: Vec::new(),
            trade_count: 0,
            last_closed_at: None,
            events: Vec::new(),
            funding: Vec::new(),
            funding_complete_through: Timestamp(0),
            capital_epochs: Vec::new(),
            net_transfers: Decimal::ZERO,
            seed_capital,
        }
    }
}

/// Conservative funding observation horizon. A forecast older than the risk
/// data age or farther than one day before settlement is rejected.
pub const MAX_FUNDING_HORIZON_MS: i64 = 86_400_000;

/// A normalized funding observation used to forecast the next settlement
/// debit. Forecasts are kept separate from durable settled payments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingForecast {
    pub mark_price: Decimal,
    pub funding_rate: Decimal,
    pub direction: risk_engine::Direction,
    pub observed_at_ms: i64,
    pub next_settlement_ms: i64,
}

pub struct RiskRuntime {
    audit: Option<crate::recorder::Recorder>,
    bot_name: String,
    account: String,
    network: String,
    market: String,
    mode: Mode,
    config: RiskConfig,
    max_data_age_ms: i64,
    policy: PerpetualRisk,
    state: PersistedRiskState,
}

impl RiskRuntime {
    pub fn set_audit(&mut self, audit: Option<crate::recorder::Recorder>) {
        self.audit = audit;
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        bot_name: &str,
        network: &str,
        market: &str,
        mode: Mode,
        config: RiskConfig,
        max_data_age_ms: i64,
        seed_capital: Decimal,
        contract_id: &str,
    ) -> Result<Self, RuntimeError> {
        Self::new_with_account(
            bot_name,
            "default",
            network,
            market,
            mode,
            config,
            max_data_age_ms,
            seed_capital,
            contract_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_account(
        bot_name: &str,
        account: &str,
        network: &str,
        market: &str,
        mode: Mode,
        config: RiskConfig,
        max_data_age_ms: i64,
        seed_capital: Decimal,
        contract_id: &str,
    ) -> Result<Self, RuntimeError> {
        if bot_name.is_empty()
            || account.is_empty()
            || network.is_empty()
            || market.is_empty()
            || config.market != market
            || seed_capital <= Decimal::ZERO
        {
            return Err(error("invalid risk runtime settings or scope"));
        }
        if contract_id != PerpetualRisk::CONTRACT.id {
            return Err(error("unsupported risk contract version"));
        }
        let policy = PerpetualRisk::new(config.clone(), max_data_age_ms)?;
        let mut state = PersistedRiskState::new(seed_capital);
        state.policy_version = contract_id.to_string();
        state.scope = Some(ScopeBinding {
            bot_name: bot_name.to_string(),
            account: account.to_string(),
            network: network.to_string(),
            market: market.to_string(),
            mode,
        });
        Ok(Self {
            audit: None,
            bot_name: bot_name.to_string(),
            account: account.to_string(),
            network: network.to_string(),
            market: market.to_string(),
            mode,
            config,
            max_data_age_ms,
            policy,
            state,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn restore(
        bot_name: &str,
        network: &str,
        market: &str,
        mode: Mode,
        config: RiskConfig,
        max_data_age_ms: i64,
        contract_id: &str,
        mut state: PersistedRiskState,
    ) -> Result<Self, RuntimeError> {
        if state.seed_capital <= Decimal::ZERO
            || !state.capital_epochs.windows(2).all(
                |pair| matches!(pair, [left, right] if left.effective_from < right.effective_from),
            )
        {
            return Err(error("invalid persisted risk state"));
        }
        if !state.policy_version.is_empty() && state.policy_version != contract_id {
            return Err(error("persisted risk state uses another policy version"));
        }
        if !state.events.is_empty() {
            let last_timestamp = state
                .events
                .last()
                .map(|event| event.timestamp)
                .unwrap_or(Timestamp(0));
            let projected = replay(
                &state.events,
                state.seed_capital,
                &state.capital_epochs,
                last_timestamp,
            )?;
            if state.trade_count == 0 && state.processed_signals.is_empty() {
                // Legacy record: recover the projections from the journal.
                state.trade_count = projected.opened_at.len();
                state.processed_signals = projected.processed_signals;
                state.last_closed_at = projected.last_closed_at;
            } else if state.trade_count != projected.opened_at.len()
                || state.processed_signals != projected.processed_signals
                || state.last_closed_at != projected.last_closed_at
            {
                return Err(error(
                    "persisted risk state projections disagree with the journal",
                ));
            }
        }
        let account = if let Some(scope) = &state.scope {
            if scope.bot_name != bot_name
                || scope.network != network
                || scope.market != market
                || scope.mode != mode
            {
                return Err(error("persisted risk state belongs to another scope"));
            }
            scope.account.clone()
        } else {
            // Legacy records without an explicit scope binding are accepted
            // only when the caller's default scope can be established from
            // the journal/funding records themselves.
            if !state.events.iter().all(|event| {
                event.bot_name == bot_name
                    && event.network == network
                    && event.market == market
                    && event.mode == mode
            }) || state.events.iter().any(|event| event.mode != mode)
            {
                return Err(error("persisted legacy risk state scope is unverified"));
            }
            "default".to_string()
        };
        let mut runtime = Self::new_with_account(
            bot_name,
            &account,
            network,
            market,
            mode,
            config,
            max_data_age_ms,
            state.seed_capital,
            contract_id,
        )?;
        state.policy_version = contract_id.to_string();
        state.scope = Some(ScopeBinding {
            bot_name: bot_name.to_string(),
            account,
            network: network.to_string(),
            market: market.to_string(),
            mode,
        });
        runtime.state = state;
        Ok(runtime)
    }

    pub fn persisted_state(&self) -> &PersistedRiskState {
        &self.state
    }

    pub fn scope_id(&self) -> String {
        let mode = match self.mode {
            Mode::Paper => "paper",
            Mode::Exchange => "exchange",
        };
        format!(
            "{}:{}:{}:{}:{}",
            self.bot_name, self.network, self.market, mode, self.account
        )
    }

    pub fn account(&self) -> &str {
        &self.account
    }

    pub fn risk_config(&self) -> &RiskConfig {
        &self.config
    }

    pub fn max_data_age_ms(&self) -> i64 {
        self.max_data_age_ms
    }

    pub fn bot_name(&self) -> &str {
        &self.bot_name
    }

    /// Persist the full risk state document in MongoDB for restart recovery.
    pub async fn save_to_mongo(&self, store: &MongoStore, now_ms: i64) -> Result<(), RuntimeError> {
        let value =
            serde_json::to_value(&self.state).map_err(|error| RuntimeError(error.to_string()))?;
        store
            .save_risk_state(&self.scope_id(), &value, now_ms)
            .await
            .map_err(|error| RuntimeError(error.to_string()))
    }

    /// Persist the state with compare-and-swap revision fencing bound to the
    /// writer's ownership lease. Returns the new revision.
    pub async fn save_to_mongo_fenced(
        &mut self,
        store: &MongoStore,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<u64, RuntimeError> {
        let expected = store
            .risk_state_revision(&self.scope_id())
            .await
            .map_err(|error| RuntimeError(error.to_string()))?
            .map(|(revision, _, _)| revision)
            .unwrap_or(0);
        let next = expected
            .checked_add(1)
            .ok_or_else(|| error("risk state revision overflow"))?;
        let value =
            serde_json::to_value(&self.state).map_err(|error| RuntimeError(error.to_string()))?;
        store
            .save_risk_state_fenced(
                &self.scope_id(),
                &value,
                expected,
                next,
                owner,
                fencing_epoch,
                now_ms,
            )
            .await
            .map_err(|error| RuntimeError(error.to_string()))?;
        Ok(next)
    }

    /// Load a persisted risk state from MongoDB and validate its scope/settings.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_from_mongo(
        bot_name: &str,
        network: &str,
        market: &str,
        mode: Mode,
        config: RiskConfig,
        max_data_age_ms: i64,
        seed_capital: Decimal,
        contract_id: &str,
        store: &MongoStore,
    ) -> Result<Option<Self>, RuntimeError> {
        Self::load_from_mongo_with_account(
            bot_name,
            "default",
            network,
            market,
            mode,
            config,
            max_data_age_ms,
            seed_capital,
            contract_id,
            store,
        )
        .await
    }

    /// Load a persisted risk state bound to a specific account identity.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_from_mongo_with_account(
        bot_name: &str,
        account: &str,
        network: &str,
        market: &str,
        mode: Mode,
        config: RiskConfig,
        max_data_age_ms: i64,
        seed_capital: Decimal,
        contract_id: &str,
        store: &MongoStore,
    ) -> Result<Option<Self>, RuntimeError> {
        let mode_label = match mode {
            Mode::Paper => "paper",
            Mode::Exchange => "exchange",
        };
        let scope_id = format!("{bot_name}:{network}:{market}:{mode_label}:{account}");
        let Some(value) = store
            .load_risk_state(&scope_id)
            .await
            .map_err(|error| RuntimeError(error.to_string()))?
        else {
            return Ok(None);
        };
        let state: PersistedRiskState =
            serde_json::from_value(value).map_err(|error| RuntimeError(error.to_string()))?;
        let runtime = Self::restore(
            bot_name,
            network,
            market,
            mode,
            config,
            max_data_age_ms,
            contract_id,
            state,
        )?;
        if runtime.account != account {
            return Err(RuntimeError(
                "persisted risk state belongs to another account".to_string(),
            ));
        }
        if runtime.state.seed_capital != seed_capital {
            return Err(RuntimeError(
                "persisted risk state seed capital does not match settings".to_string(),
            ));
        }
        Ok(Some(runtime))
    }

    pub fn to_json(&self) -> Result<String, RuntimeError> {
        serde_json::to_string(&self.state).map_err(|e| RuntimeError(e.to_string()))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_json(
        bot_name: &str,
        network: &str,
        market: &str,
        mode: Mode,
        config: RiskConfig,
        max_data_age_ms: i64,
        contract_id: &str,
        json: &str,
    ) -> Result<Self, RuntimeError> {
        let state: PersistedRiskState =
            serde_json::from_str(json).map_err(|e| RuntimeError(e.to_string()))?;
        Self::restore(
            bot_name,
            network,
            market,
            mode,
            config,
            max_data_age_ms,
            contract_id,
            state,
        )
    }

    pub fn day(&self) -> Option<&RiskDay> {
        self.state.day.as_ref()
    }

    /// Open the UTC day snapshot once and return the immutable persisted copy
    /// on later calls, including after a restart. At midnight, pass the capital
    /// and equity from immediately before the cutoff.
    pub fn open_day(
        &mut self,
        at_ms: i64,
        settled_balance: Decimal,
        unrealized_price_pnl: Decimal,
        allocation_ceiling: Decimal,
    ) -> Result<RiskDay, RuntimeError> {
        let candidate = RiskDay::open(
            at_ms,
            settled_balance,
            unrealized_price_pnl,
            allocation_ceiling,
        )?;
        let day_key = candidate.calendar_day_utc().to_string();
        // An already persisted UTC day snapshot is immutable and reused on
        // restart, duplicate events and competing/out-of-order opens. Its
        // latch cannot be cleared by reopening the day.
        if let Some(existing) = self.state.days.get(&day_key) {
            if self
                .state
                .day
                .as_ref()
                .is_none_or(|active| active.calendar_day_utc() <= existing.calendar_day_utc())
            {
                self.state.day = Some(existing.clone());
            }
            return Ok(existing.clone());
        }
        if let Some(active) = &self.state.day {
            if day_key.as_str() < active.calendar_day_utc() {
                return Err(error(
                    "late event cannot replace the active UTC day snapshot",
                ));
            }
            if active.covers_day(at_ms) {
                // Same day but the map was absent (legacy state): preserve
                // the active snapshot rather than replacing it.
                self.state.days.insert(day_key, active.clone());
                return Ok(active.clone());
            }
        }
        self.state.days.insert(day_key, candidate.clone());
        self.state.day = Some(candidate.clone());
        Ok(candidate)
    }

    pub fn append_event(&mut self, event: JournalEvent) -> Result<(), RuntimeError> {
        if event.bot_name != self.bot_name
            || event.network != self.network
            || event.market != self.market
            || event.mode != self.mode
        {
            return Err(error("journal event belongs to another risk scope"));
        }
        if let Some(existing) = self
            .state
            .events
            .iter()
            .find(|candidate| candidate.event_id == event.event_id)
        {
            if existing == &event {
                return Ok(());
            }
            return Err(error("conflicting journal event with the same ID"));
        }
        if let Some(last) = self.state.events.last() {
            if event.timestamp < last.timestamp {
                return Err(error("journal event is out of sequence"));
            }
        }
        let mut events = self.state.events.clone();
        events.push(event.clone());
        let projected = replay(
            &events,
            self.state.seed_capital,
            &self.state.capital_epochs,
            event.timestamp,
        )?;
        self.state.processed_signals = projected.processed_signals;
        self.state.trade_count = projected.opened_at.len();
        self.state.last_closed_at = projected.last_closed_at;
        self.state.events = events;
        Ok(())
    }

    /// Record a settled funding payment once per durable payment ID.
    pub fn record_funding(
        &mut self,
        id: &str,
        trade_id: &str,
        settled_at: Timestamp,
        amount: Decimal,
    ) -> Result<bool, RuntimeError> {
        if id.is_empty() || trade_id.is_empty() || settled_at.0 == 0 {
            return Err(error("invalid settled funding record"));
        }
        if let Some(existing) = self.state.funding.iter().find(|payment| payment.id == id) {
            if existing.trade_id == trade_id
                && existing.settled_at == settled_at
                && existing.amount == amount
            {
                return Ok(false);
            }
            return Err(error("conflicting funding payment with the same ID"));
        }
        self.state.funding.push(SettledFunding {
            id: id.to_string(),
            trade_id: trade_id.to_string(),
            settled_at,
            amount,
        });
        Ok(true)
    }

    /// Advance the verified funding-history cutoff monotonically.
    pub fn mark_funding_complete_through(&mut self, cutoff: Timestamp) -> Result<(), RuntimeError> {
        if cutoff < self.state.funding_complete_through {
            return Err(error("funding history cutoff moved backwards"));
        }
        self.state.funding_complete_through = cutoff;
        Ok(())
    }

    /// Deterministic durable identity for a venue funding payment. Funding
    /// settles at most once per market and settlement timestamp.
    pub fn funding_payment_id(charge_time: Timestamp) -> String {
        format!("funding:{}", charge_time.0)
    }

    pub(crate) fn trade_held_before(&self, at: Timestamp) -> Option<&str> {
        let cutoff = self
            .state
            .events
            .partition_point(|event| event.timestamp < at);
        self.state
            .events
            .get(cutoff.checked_sub(1)?)?
            .position
            .as_ref()
            .map(|position| position.trade_id.as_str())
    }

    /// Backfill and reconcile venue funding history over a proven coverage
    /// window. Duplicate deliveries are idempotent, conflicting records at the
    /// same settlement timestamp are rejected, and the watermark advances only
    /// after the complete window has been processed.
    pub fn reconcile_funding_history(
        &mut self,
        history: &[domain::model::FundingCharge],
        history_start: Timestamp,
        history_end: Timestamp,
        now_ms: i64,
    ) -> Result<usize, RuntimeError> {
        let history_end_ms = match i64::try_from(history_end.0) {
            Ok(end) => end,
            Err(_) => return Err(error("invalid funding history coverage window")),
        };
        if now_ms < 0
            || history_start > history_end
            || history_end_ms.saturating_sub(now_ms) > self.config.max_clock_skew_ms
        {
            return Err(error("invalid funding history coverage window"));
        }
        let watermark = self.state.funding_complete_through;
        if watermark.0 > 0 && history_start > watermark {
            return Err(error(
                "funding history has an unverified gap before its coverage window",
            ));
        }
        let mut staged = Vec::with_capacity(history.len());
        let mut added = 0usize;
        for charge in history {
            if charge.charge_time < history_start
                || charge.charge_time > history_end
                || charge.charge_time.0 == 0
            {
                return Err(error("funding payment is outside the history window"));
            }
            let id = Self::funding_payment_id(charge.charge_time);
            if let Some(existing) = self.state.funding.iter().find(|payment| payment.id == id) {
                if existing.settled_at != charge.charge_time || existing.amount != charge.amount {
                    return Err(error(
                        "conflicting funding payment at the same settlement time",
                    ));
                }
                continue;
            }
            if staged
                .iter()
                .any(|payment: &SettledFunding| payment.id == id && payment.amount != charge.amount)
            {
                return Err(error(
                    "conflicting funding payment at the same settlement time",
                ));
            }
            let Some(trade_id) = self.trade_held_before(charge.charge_time) else {
                // No position was held at settlement; the payment is not
                // attributable to this bot scope.
                continue;
            };
            staged.push(SettledFunding {
                id,
                trade_id: trade_id.to_string(),
                settled_at: charge.charge_time,
                amount: charge.amount,
            });
        }
        for payment in staged {
            let is_new = self.record_funding(
                &payment.id,
                &payment.trade_id,
                payment.settled_at,
                payment.amount,
            )?;
            if is_new {
                added += 1;
            }
        }
        self.mark_funding_complete_through(history_end)?;
        Ok(added)
    }

    /// Book an explicit allocation change after confirming fresh available
    /// margin evidence. Returns the new active allocation.
    pub fn apply_capital_change(
        &mut self,
        effective_from: Timestamp,
        new_allocation: Decimal,
        now_ms: i64,
        observed_at_ms: i64,
        venue_available_margin: Decimal,
        max_evidence_age_ms: i64,
    ) -> Result<Decimal, RuntimeError> {
        if new_allocation <= Decimal::ZERO
            || now_ms < 0
            || observed_at_ms < 0
            || observed_at_ms.saturating_sub(now_ms) > self.config.max_clock_skew_ms
            || max_evidence_age_ms <= 0
            || now_ms.saturating_sub(observed_at_ms) > max_evidence_age_ms
            || venue_available_margin < new_allocation
            || effective_from.0 == 0
            || self
                .state
                .capital_epochs
                .last()
                .is_some_and(|last| effective_from <= last.effective_from)
        {
            return Err(error(
                "capital change lacks fresh sufficient available-margin evidence",
            ));
        }
        let previous = self
            .state
            .capital_epochs
            .last()
            .map(|epoch| epoch.starting_balance_usd)
            .unwrap_or(self.state.seed_capital);
        let delta = new_allocation
            .checked_sub(previous)
            .ok_or_else(|| error("capital change overflow"))?;
        self.state.net_transfers = self
            .state
            .net_transfers
            .checked_add(delta)
            .ok_or_else(|| error("capital transfer overflow"))?;
        self.state.capital_epochs.push(ReplayEpoch {
            effective_from,
            starting_balance_usd: new_allocation,
        });
        Ok(new_allocation)
    }

    pub fn active_allocation(&self, at_ms: i64) -> Decimal {
        self.state
            .capital_epochs
            .iter()
            .filter(|epoch| epoch.effective_from.0 <= at_ms.max(0) as u64)
            .map(|epoch| epoch.starting_balance_usd)
            .next_back()
            .unwrap_or(self.state.seed_capital)
    }

    fn current_day(&self, at_ms: i64) -> Result<&RiskDay, RuntimeError> {
        self.state
            .day
            .as_ref()
            .filter(|day| day.covers_day(at_ms))
            .ok_or_else(|| error("missing opening snapshot for the current UTC day"))
    }

    fn transfers_since_open(
        day: &RiskDay,
        active_allocation: Decimal,
    ) -> Result<Decimal, RuntimeError> {
        active_allocation
            .checked_sub(day.allocation_ceiling())
            .ok_or_else(|| error("daily capital transfers overflow"))
    }

    pub fn daily_pnl(&self, at_ms: i64, equity: Decimal) -> Result<Decimal, RuntimeError> {
        let day = self.current_day(at_ms)?;
        let transfers = Self::transfers_since_open(day, self.active_allocation(at_ms))?;
        Ok(day.pnl(at_ms, equity, transfers)?)
    }

    /// Opening surplus still reserved for release. A capital allocation
    /// increase above the opening allocation releases the corresponding part
    /// of the reserve; decreases do not create a new release.
    pub fn remaining_unreleased_surplus(&self, at_ms: i64) -> Result<Decimal, RuntimeError> {
        let day = self.current_day(at_ms)?;
        let active = self.active_allocation(at_ms);
        let released = active
            .checked_sub(day.allocation_ceiling())
            .ok_or_else(|| error("capital allocation overflow"))?
            .max(Decimal::ZERO);
        Ok((day.surplus_at_open() - released).max(Decimal::ZERO))
    }

    /// Validate a funding forecast against observation freshness and the next
    /// settlement horizon, then return its conservative per-unit debit.
    pub fn funding_debit_per_unit(
        &self,
        now_ms: i64,
        forecast: &FundingForecast,
    ) -> Result<Decimal, RuntimeError> {
        if now_ms < 0
            || forecast.observed_at_ms < 0
            || forecast.observed_at_ms.saturating_sub(now_ms) > self.config.max_clock_skew_ms
            || now_ms.saturating_sub(forecast.observed_at_ms) > self.max_data_age_ms
        {
            return Err(error("funding forecast observation is stale or invalid"));
        }
        if forecast.next_settlement_ms <= now_ms
            || forecast.next_settlement_ms <= forecast.observed_at_ms
            || forecast.next_settlement_ms - forecast.observed_at_ms > MAX_FUNDING_HORIZON_MS
        {
            return Err(error("funding forecast settlement horizon is invalid"));
        }
        Ok(risk_engine::conservative_funding_debit_per_unit(
            forecast.mark_price,
            forecast.funding_rate,
            forecast.direction,
        )?)
    }

    pub(crate) fn observe_daily_loss(
        &mut self,
        at_ms: i64,
        equity: Decimal,
    ) -> Result<(), RuntimeError> {
        let active_allocation = self.active_allocation(at_ms);
        if let Some(day) = self.state.day.as_mut().filter(|day| day.covers_day(at_ms)) {
            let transfers = Self::transfers_since_open(day, active_allocation)?;
            day.update_loss_latch(at_ms, equity, transfers, self.config.max_daily_loss)?;
        }
        Ok(())
    }

    pub fn accounting(
        &self,
        as_of_ms: i64,
        mark_price: Option<Decimal>,
    ) -> Result<RiskAccounting, RuntimeError> {
        if as_of_ms < 0 {
            return Err(error("invalid accounting timestamp"));
        }
        let journal = RiskJournal {
            bot_name: &self.bot_name,
            network: &self.network,
            market: &self.market,
            mode: self.mode,
            events: &self.state.events,
            funding: &self.state.funding,
            funding_complete_through: self.state.funding_complete_through,
            capital_epochs: &self.state.capital_epochs,
            seed_capital: self.state.seed_capital,
        };
        Ok(
            journal
                .mark_to_market_with_capital_transfers(Timestamp(as_of_ms as u64), mark_price)?,
        )
    }

    pub fn accounting_before(
        &self,
        cutoff_ms: i64,
        mark_price: Option<Decimal>,
    ) -> Result<RiskAccounting, RuntimeError> {
        if cutoff_ms <= 0 {
            return Err(error("invalid accounting cutoff"));
        }
        self.accounting(cutoff_ms - 1, mark_price)
    }

    pub fn approved_budget(&self, trade_id: &str) -> Option<Decimal> {
        self.state.approved_budgets.get(trade_id).copied()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn review_entry(
        &mut self,
        signal: &RiskSignal,
        quote: &RiskQuote,
        now_ms: i64,
        mark_price: Option<Decimal>,
        venue_available_margin: Decimal,
        entries_paused: bool,
        action_pending: bool,
    ) -> Result<EntryAssessment, RuntimeError> {
        self.review_entry_with_funding(
            signal,
            quote,
            now_ms,
            mark_price,
            venue_available_margin,
            entries_paused,
            action_pending,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn review_entry_with_funding(
        &mut self,
        signal: &RiskSignal,
        quote: &RiskQuote,
        now_ms: i64,
        mark_price: Option<Decimal>,
        venue_available_margin: Decimal,
        entries_paused: bool,
        action_pending: bool,
        funding: Option<&FundingForecast>,
    ) -> Result<EntryAssessment, RuntimeError> {
        self.current_day(now_ms)?;
        let next_funding_debit_per_unit = match funding {
            Some(forecast) => self.funding_debit_per_unit(
                now_ms,
                &FundingForecast {
                    direction: signal.direction,
                    ..forecast.clone()
                },
            )?,
            None => Decimal::ZERO,
        };
        let accounting = self.accounting(now_ms, mark_price)?;
        let journal = &accounting.journal;
        if journal.position.is_none()
            || (quote.market.as_deref() == Some(self.market.as_str())
                && self.policy.is_fresh(now_ms, quote.timestamp))
        {
            self.observe_daily_loss(now_ms, accounting.equity)?;
        }
        let day = self.current_day(now_ms)?.clone();
        let active_allocation = self.active_allocation(now_ms);
        let net_transfers = Self::transfers_since_open(&day, active_allocation)?;
        let unreleased_surplus = self.remaining_unreleased_surplus(now_ms)?;
        let mut opened_at = Vec::with_capacity(journal.opened_at.len());
        for timestamp in &journal.opened_at {
            opened_at
                .push(i64::try_from(timestamp.0).map_err(|_| error("invalid open timestamp"))?);
        }
        let closed_trades = journal
            .closed_trades
            .iter()
            .map(|trade| {
                Ok(risk_engine::ClosedTrade {
                    timestamp: i64::try_from(trade.timestamp.0)
                        .map_err(|_| error("invalid close timestamp"))?,
                    pnl: decimal_f64(trade.pnl)?,
                })
            })
            .collect::<Result<Vec<_>, RuntimeError>>()?;
        let position = journal
            .position
            .as_ref()
            .map(|position| -> Result<RiskPosition, RuntimeError> {
                Ok(RiskPosition {
                    trade_id: position.trade_id.clone(),
                    market: position.market.clone(),
                    direction: risk_direction(position.direction),
                    quantity: decimal_f64(position.quantity)?,
                    entry_price: decimal_f64(position.entry_price)?,
                    entry_fee: decimal_f64(position.entry_fee)?,
                    stop: decimal_f64(position.stop)?,
                    target: position.target.map(decimal_f64).transpose()?,
                    opened_at: i64::try_from(position.opened_at.0)
                        .map_err(|_| error("invalid position timestamp"))?,
                })
            })
            .transpose()?;
        let state = RiskState {
            balance: decimal_f64(accounting.settled_balance)?,
            position,
            opened_at,
            closed_trades,
            processed_signals: journal.processed_signals.clone(),
            last_closed_at: journal
                .last_closed_at
                .map(|timestamp| {
                    i64::try_from(timestamp.0).map_err(|_| error("invalid last-close timestamp"))
                })
                .transpose()?,
            peak_balance: Some(decimal_f64(journal.peak_balance)?),
            capital_usd: Some(decimal_f64(active_allocation)?),
        };
        let review = EntryReview {
            now_ms,
            signal: signal.clone(),
            quote: quote.clone(),
            state,
            unreleased_surplus,
            day,
            equity: accounting.equity,
            net_transfers,
            venue_available_margin,
            next_funding_debit_per_unit,
            entries_paused,
            action_pending,
        };
        let result = self.policy.review_entry(&review);
        if let Some(audit) = &self.audit {
            audit.entry(
                &review,
                &self.config,
                self.max_data_age_ms,
                result.as_ref().ok(),
            );
        }
        let assessment = result?;
        if let Some(budget) = assessment.approved_trade_budget {
            self.state
                .approved_budgets
                .insert(signal.id.clone(), budget);
        }
        Ok(assessment)
    }

    pub fn review_open(&self, review: &ExitReview) -> Result<PositionRiskDecision, RiskError> {
        let result = self.policy.review_open(review);
        if let Some(audit) = &self.audit {
            audit.exit(
                review,
                &self.config,
                self.max_data_age_ms,
                result.as_ref().ok(),
            );
        }
        result
    }

    /// Build an open-position review from reconciled journal cash P&L, the
    /// persisted approved budget and verified venue/book observations.
    pub fn review_open_position(
        &mut self,
        observations: &OpenRiskObservations,
    ) -> Result<PositionRiskDecision, RuntimeError> {
        self.review_open_position_with_funding(observations, None)
    }

    /// Review an open trade using an optional validated funding forecast.
    /// Settled funding remains in the reconciled cash P&L; the forecast only
    /// affects the conservative stop scenario.
    pub fn review_open_position_with_funding(
        &mut self,
        observations: &OpenRiskObservations,
        funding: Option<&FundingForecast>,
    ) -> Result<PositionRiskDecision, RuntimeError> {
        let accounting = self.accounting(observations.now_ms, Some(observations.mark_price))?;
        let position = accounting
            .journal
            .position
            .as_ref()
            .ok_or_else(|| error("open risk review requires an open journal position"))?;
        let next_funding_debit_per_unit = match funding {
            Some(forecast) => self.funding_debit_per_unit(
                observations.now_ms,
                &FundingForecast {
                    direction: risk_direction(position.direction),
                    ..forecast.clone()
                },
            )?,
            None => observations.next_funding_debit_per_unit,
        };
        let net_cash_pnl = accounting
            .open_trade_cash_pnl
            .ok_or_else(|| error("open risk cash P&L is unavailable"))?;
        let approved_trade_budget = self
            .approved_budget(&position.trade_id)
            .ok_or_else(|| error("approved trade budget is unavailable"))?;
        let Some(size_decimals) = position.size_decimals else {
            let decision = PositionRiskDecision::Reconcile {
                reason: "size_precision_unverified",
            };
            if let Some(audit) = &self.audit {
                audit.observe(
                    ::audit::AuditEvent::ExitReviewed(::audit::ExitReviewedRecord {
                        input: serde_json::json!({"observations":observations,"size_decimals":null,
                        "config":self.config,"max_data_age_ms":self.max_data_age_ms}),
                        decision: serde_json::json!(decision),
                        policy_version: PerpetualRisk::CONTRACT.id.into(),
                    }),
                    observations.now_ms,
                    None,
                    Some(&position.trade_id),
                );
            }
            return Ok(decision);
        };
        if self
            .policy
            .is_fresh(observations.now_ms, observations.quote_as_of_ms)
        {
            self.observe_daily_loss(observations.now_ms, accounting.equity)?;
        }
        let review = ExitReview {
            event_id: observations.event_id.clone(),
            trigger: observations.trigger,
            now_ms: observations.now_ms,
            quote_as_of_ms: observations.quote_as_of_ms,
            protection_as_of_ms: observations.protection_as_of_ms,
            position: OpenRiskPosition {
                trade_id: position.trade_id.clone(),
                market: position.market.clone(),
                direction: risk_direction(position.direction),
                quantity: position.quantity,
                entry_price: position.entry_price,
                net_cash_pnl,
                approved_trade_budget,
                size_decimals,
            },
            executable_close_price: observations.executable_close_price,
            stop_trigger: observations.stop_trigger,
            stop_covered_quantity: observations.stop_covered_quantity,
            next_funding_debit_per_unit,
            action_pending: observations.action_pending,
        };
        Ok(self.review_open(&review)?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OpenRiskObservations {
    pub event_id: String,
    pub trigger: RiskTrigger,
    pub now_ms: i64,
    pub quote_as_of_ms: i64,
    pub protection_as_of_ms: i64,
    pub mark_price: Decimal,
    pub executable_close_price: Decimal,
    pub stop_trigger: Decimal,
    pub stop_covered_quantity: Decimal,
    pub next_funding_debit_per_unit: Decimal,
    pub action_pending: bool,
}

fn decimal_f64(value: Decimal) -> Result<f64, RuntimeError> {
    let converted = value.as_f64();
    if !converted.is_finite() {
        return Err(error("risk amount is not finite"));
    }
    Ok(converted)
}

fn risk_direction(direction: domain::model::Direction) -> risk_engine::Direction {
    match direction {
        domain::model::Direction::Long => risk_engine::Direction::Long,
        domain::model::Direction::Short => risk_engine::Direction::Short,
    }
}
