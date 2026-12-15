//! Durable intent, ownership lease and readiness state.
//!
//! The runtime owns one serializable state record per bot scope. Readiness is
//! derived from fresh heartbeat, active lease, fresh venue reconciliation and
//! unresolved intents; a heartbeat alone never makes a bot ready to trade.

use std::collections::BTreeMap;

use domain::model::Direction;
use domain::trace::Mode;
use domain::Decimal;
use serde::{Deserialize, Serialize};

use crate::{ExposureSnapshot, SafetyError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentState {
    Prepared,
    Dispatching,
    SubmissionUnknown,
    EntryFilled,
    ProtectionPending,
    Protected,
    ReconciliationRequired,
    Closed,
    FlatPendingAccounting,
}

impl IntentState {
    pub fn is_unresolved(self) -> bool {
        matches!(
            self,
            Self::Prepared
                | Self::Dispatching
                | Self::SubmissionUnknown
                | Self::EntryFilled
                | Self::ProtectionPending
                | Self::ReconciliationRequired
        )
    }
}

/// Durable entry intent written before submission (S1/S2/S8) and carrying
/// the approved USD trade budget and authoritative fill fee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryIntent {
    pub intent_id: String,
    pub bot_name: String,
    pub network: String,
    pub market: String,
    pub mode: Mode,
    pub signal_id: String,
    pub trade_id: String,
    pub direction: Direction,
    pub quantity: Decimal,
    pub price: Decimal,
    pub stop: Decimal,
    pub target: Option<Decimal>,
    #[serde(default)]
    pub fill_relative_protection: domain::model::FillRelativeProtection,
    pub size_decimals: u8,
    pub approved_trade_budget: Decimal,
    pub entry_client_order_id: String,
    pub stop_client_order_id: String,
    pub target_client_order_id: Option<String>,
    pub state: IntentState,
    pub exchange_order_id: Option<u64>,
    pub filled_quantity: Option<Decimal>,
    pub filled_price: Option<Decimal>,
    pub filled_fee: Option<Decimal>,
    pub fencing_epoch: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default)]
    pub policy_version: String,
    #[serde(default)]
    pub journal_event_id: Option<String>,
    #[serde(default)]
    pub observation: Option<OrderObservation>,
    #[serde(default)]
    pub account_reservation_id: Option<String>,
    #[serde(default)]
    pub protection_generation: u32,
    #[serde(default)]
    pub pending_protection: Option<ProtectionOrderGeneration>,
    #[serde(default)]
    pub retired_protection: Vec<ProtectionOrderGeneration>,
}

/// Identities retained across protection replacement and late venue fills.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectionOrderGeneration {
    pub generation: u32,
    pub stop: String,
    pub target: Option<String>,
}

/// Quote and signal evidence persisted with an order so a successor can
/// journal the confirmed fill against the same basis after takeover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderObservation {
    pub bid: Decimal,
    pub ask: Decimal,
    pub quoted_at_ms: i64,
    pub signal_candle_open_ms: i64,
}

impl EntryIntent {
    /// Deterministic intent id so a retry reads the existing record (S1/S8).
    pub fn deterministic_id(
        bot_name: &str,
        network: &str,
        market: &str,
        mode: Mode,
        signal_id: &str,
    ) -> String {
        format!("{bot_name}:{network}:{market}:{mode:?}:{signal_id}:entry")
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare(
        bot_name: &str,
        network: &str,
        market: &str,
        mode: Mode,
        signal_id: &str,
        trade_id: &str,
        direction: Direction,
        quantity: Decimal,
        price: Decimal,
        stop: Decimal,
        target: Option<Decimal>,
        size_decimals: u8,
        approved_trade_budget: Decimal,
        entry_client_order_id: &str,
        stop_client_order_id: &str,
        target_client_order_id: Option<&str>,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<Self, SafetyError> {
        if bot_name.is_empty()
            || network.is_empty()
            || market.is_empty()
            || signal_id.is_empty()
            || trade_id.is_empty()
            || entry_client_order_id.is_empty()
            || stop_client_order_id.is_empty()
            || size_decimals > 8
            || quantity <= Decimal::ZERO
            || price <= Decimal::ZERO
            || stop <= Decimal::ZERO
            || approved_trade_budget <= Decimal::ZERO
            || now_ms < 0
        {
            return Err(SafetyError("invalid durable entry intent".to_string()));
        }
        Ok(Self {
            intent_id: Self::deterministic_id(bot_name, network, market, mode, signal_id),
            bot_name: bot_name.to_string(),
            network: network.to_string(),
            market: market.to_string(),
            mode,
            signal_id: signal_id.to_string(),
            trade_id: trade_id.to_string(),
            direction,
            quantity,
            price,
            stop,
            target,
            fill_relative_protection: domain::model::FillRelativeProtection::default(),
            size_decimals,
            approved_trade_budget,
            entry_client_order_id: entry_client_order_id.to_string(),
            stop_client_order_id: stop_client_order_id.to_string(),
            target_client_order_id: target_client_order_id.map(str::to_string),
            state: IntentState::Prepared,
            exchange_order_id: None,
            filled_quantity: None,
            filled_price: None,
            filled_fee: None,
            fencing_epoch,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            policy_version: String::new(),
            journal_event_id: None,
            observation: None,
            account_reservation_id: None,
            protection_generation: 0,
            pending_protection: None,
            retired_protection: Vec::new(),
        })
    }

    pub fn set_policy_version(&mut self, policy_version: &str) {
        self.policy_version = policy_version.to_string();
    }

    pub fn link_journal_event(&mut self, event_id: &str, now_ms: i64) -> Result<(), SafetyError> {
        if event_id.is_empty() || now_ms < 0 {
            return Err(SafetyError("invalid journal event linkage".to_string()));
        }
        if let Some(existing) = &self.journal_event_id {
            if existing != event_id {
                return Err(SafetyError(
                    "entry intent is already linked to another journal event".to_string(),
                ));
            }
        }
        self.journal_event_id = Some(event_id.to_string());
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn mark_submission_unknown(&mut self, now_ms: i64) {
        self.state = IntentState::SubmissionUnknown;
        self.updated_at_ms = now_ms;
    }

    /// Record the authoritative fill lookup result, including its fee. The
    /// normal path must persist the fee together with size and price.
    pub fn record_authoritative_fill(
        &mut self,
        exchange_order_id: u64,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        if quantity <= Decimal::ZERO
            || price <= Decimal::ZERO
            || fee < Decimal::ZERO
            || quantity > self.quantity
            || now_ms < 0
        {
            return Err(SafetyError("invalid authoritative intent fill".to_string()));
        }
        if self.state == IntentState::EntryFilled
            && self.exchange_order_id == Some(exchange_order_id)
            && self.filled_quantity == Some(quantity)
            && self.filled_price == Some(price)
            && self.filled_fee == Some(fee)
        {
            return Ok(());
        }
        self.exchange_order_id = Some(exchange_order_id);
        self.filled_quantity = Some(quantity);
        self.filled_price = Some(price);
        self.filled_fee = Some(fee);
        self.state = IntentState::EntryFilled;
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn mark_protection_pending(&mut self, now_ms: i64) {
        self.state = IntentState::ProtectionPending;
        self.updated_at_ms = now_ms;
    }

    pub fn mark_protected(&mut self, now_ms: i64) {
        self.state = IntentState::Protected;
        self.updated_at_ms = now_ms;
    }

    pub fn require_reconciliation(&mut self, now_ms: i64) {
        self.state = IntentState::ReconciliationRequired;
        self.updated_at_ms = now_ms;
    }

    pub fn is_unresolved(&self) -> bool {
        self.state.is_unresolved()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskIntentState {
    Prepared,
    Dispatching,
    SubmissionUnknown,
    ReconciliationRequired,
    Filled,
    ResolvedNoFill,
}

impl RiskIntentState {
    pub fn is_unresolved(self) -> bool {
        matches!(
            self,
            Self::Prepared
                | Self::Dispatching
                | Self::SubmissionUnknown
                | Self::ReconciliationRequired
        )
    }
}

/// Durable reduce-only risk action (reduce/close) with deterministic identity
/// across retries of the same risk decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskIntent {
    pub intent_id: String,
    pub trade_id: String,
    pub decision_id: String,
    pub market: String,
    pub direction: Direction,
    pub quantity: Decimal,
    pub client_order_id: String,
    pub state: RiskIntentState,
    pub order_id: Option<u64>,
    pub filled_quantity: Option<Decimal>,
    pub filled_price: Option<Decimal>,
    pub filled_fee: Option<Decimal>,
    pub fencing_epoch: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default)]
    pub observation: Option<OrderObservation>,
    #[serde(default)]
    pub emergency: bool,
}

impl RiskIntent {
    pub fn deterministic_id(trade_id: &str, decision_id: &str) -> String {
        format!("{trade_id}:risk-exit:{decision_id}")
    }

    pub fn remaining_quantity(&self) -> Decimal {
        self.quantity
            .checked_sub(self.filled_quantity.unwrap_or(Decimal::ZERO))
            .filter(|value| *value > Decimal::ZERO)
            .unwrap_or(Decimal::ZERO)
    }

    pub fn is_unresolved(&self) -> bool {
        self.state.is_unresolved()
    }
}

/// Process ownership lease with a fencing epoch. The venue does not enforce
/// fencing, so the executor must validate the epoch before exchange actions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnershipLease {
    pub owner: String,
    pub fencing_epoch: u64,
    pub expires_at_ms: i64,
}

impl OwnershipLease {
    pub fn is_active(&self, now_ms: i64) -> bool {
        now_ms >= 0 && self.expires_at_ms > now_ms
    }

    pub fn authorizes(
        &self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        if !self.is_active(now_ms) {
            return Err(SafetyError("ownership lease expired".to_string()));
        }
        if self.owner != owner || self.fencing_epoch != fencing_epoch {
            return Err(SafetyError(
                "ownership lease or fencing epoch mismatch".to_string(),
            ));
        }
        Ok(())
    }
}

/// A reconciled exposure snapshot persisted with its observation time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconciliationRecord {
    pub as_of_ms: i64,
    pub snapshot: ExposureSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    pub max_heartbeat_age_ms: i64,
    pub max_reconciliation_age_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Readiness {
    ReadyForEntries,
    NotReady { reason: String },
}

impl Readiness {
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::ReadyForEntries)
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::ReadyForEntries => None,
            Self::NotReady { reason } => Some(reason),
        }
    }
}

/// Durable state covering heartbeat, lease, reconciliation and intents.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeState {
    pub last_heartbeat_ms: Option<i64>,
    pub lease: Option<OwnershipLease>,
    pub reconciliation: Option<ReconciliationRecord>,
    pub intents: BTreeMap<String, EntryIntent>,
    #[serde(default)]
    pub risk_intents: BTreeMap<String, RiskIntent>,
    pub entries_paused: bool,
    pub pause_reason: Option<String>,
}

impl RuntimeState {
    pub fn record_heartbeat(&mut self, now_ms: i64) -> Result<(), SafetyError> {
        if now_ms < 0 {
            return Err(SafetyError("invalid heartbeat timestamp".to_string()));
        }
        self.last_heartbeat_ms = Some(now_ms);
        Ok(())
    }

    pub fn set_lease(&mut self, lease: OwnershipLease) {
        self.lease = Some(lease);
    }

    pub fn record_reconciliation(
        &mut self,
        now_ms: i64,
        snapshot: ExposureSnapshot,
    ) -> Result<(), SafetyError> {
        if now_ms < 0 {
            return Err(SafetyError("invalid reconciliation timestamp".to_string()));
        }
        self.reconciliation = Some(ReconciliationRecord {
            as_of_ms: now_ms,
            snapshot,
        });
        Ok(())
    }

    pub fn set_entry_pause(&mut self, paused: bool, reason: Option<&str>) {
        self.entries_paused = paused;
        self.pause_reason = if paused {
            reason.map(str::to_string)
        } else {
            None
        };
    }

    /// Persist an intent exactly once. A conflicting retry under the same
    /// deterministic id is rejected instead of overwriting the record (S8).
    pub fn insert_intent(&mut self, intent: EntryIntent) -> Result<(), SafetyError> {
        if let Some(existing) = self.intents.get(&intent.intent_id) {
            if existing == &intent {
                return Ok(());
            }
            return Err(SafetyError(
                "durable intent id already exists with different content".to_string(),
            ));
        }
        self.intents.insert(intent.intent_id.clone(), intent);
        Ok(())
    }

    /// Save a state transition for the same prepared intent. Immutable
    /// request fields must match the durable record (S8).
    pub fn update_intent(&mut self, intent: EntryIntent) -> Result<(), SafetyError> {
        let Some(existing) = self.intents.get(&intent.intent_id) else {
            return Err(SafetyError("durable intent does not exist".to_string()));
        };
        if existing.bot_name != intent.bot_name
            || existing.network != intent.network
            || existing.market != intent.market
            || existing.mode != intent.mode
            || existing.signal_id != intent.signal_id
            || existing.trade_id != intent.trade_id
            || existing.created_at_ms != intent.created_at_ms
            || existing.approved_trade_budget != intent.approved_trade_budget
            || existing.fencing_epoch != intent.fencing_epoch
        {
            return Err(SafetyError(
                "durable intent retry changed immutable fields".to_string(),
            ));
        }
        self.intents.insert(intent.intent_id.clone(), intent);
        Ok(())
    }

    /// Persist a durable entry intent after checking the current ownership
    /// lease/fencing epoch and blocking when another action is unresolved (S1/S3/S8).
    pub fn prepare_entry_action(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        mut intent: EntryIntent,
    ) -> Result<EntryIntent, SafetyError> {
        self.authorize_action(owner, fencing_epoch, now_ms)?;
        if intent.fencing_epoch != fencing_epoch {
            return Err(SafetyError(
                "entry intent fencing epoch does not match the active lease".to_string(),
            ));
        }
        if intent.updated_at_ms > now_ms || now_ms < 0 {
            return Err(SafetyError("invalid entry intent timestamp".to_string()));
        }
        if let Some(existing) = self.intents.get(&intent.intent_id) {
            if existing.state == IntentState::Prepared
                && existing.entry_client_order_id == intent.entry_client_order_id
                && existing.fencing_epoch == intent.fencing_epoch
                && existing.approved_trade_budget == intent.approved_trade_budget
            {
                return Ok(existing.clone());
            }
            return Err(SafetyError(
                "entry intent already exists with different content".to_string(),
            ));
        }
        if self.risk_intents.values().any(RiskIntent::is_unresolved)
            || self.intents.values().any(EntryIntent::is_unresolved)
        {
            return Err(SafetyError(
                "another execution action is unresolved for this scope".to_string(),
            ));
        }
        intent.updated_at_ms = now_ms;
        self.insert_intent(intent.clone())?;
        Ok(intent)
    }

    /// Update an entry intent only while the writer still owns the lease and
    /// holds the current fencing epoch.
    pub fn update_intent_authorized(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        intent: EntryIntent,
    ) -> Result<(), SafetyError> {
        self.authorize_action(owner, fencing_epoch, now_ms)?;
        if intent.fencing_epoch != fencing_epoch {
            return Err(SafetyError(
                "entry intent fencing epoch does not match the active lease".to_string(),
            ));
        }
        self.update_intent(intent)
    }

    /// Record an authoritative entry fill only while the lease is owned.
    #[allow(clippy::too_many_arguments)]
    pub fn record_entry_fill_authorized(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        intent_id: &str,
        exchange_order_id: u64,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
    ) -> Result<(), SafetyError> {
        self.authorize_action(owner, fencing_epoch, now_ms)?;
        let mut intent = self
            .intents
            .get(intent_id)
            .cloned()
            .ok_or_else(|| SafetyError("durable intent does not exist".to_string()))?;
        if intent.fencing_epoch != fencing_epoch {
            return Err(SafetyError(
                "entry intent fencing epoch does not match the active lease".to_string(),
            ));
        }
        intent.record_authoritative_fill(exchange_order_id, quantity, price, fee, now_ms)?;
        self.update_intent(intent)?;
        Ok(())
    }

    /// Record a reduce-only risk action only while the lease is owned. Stale
    /// fencing epochs fail closed instead of mutating durable state.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_authorized_risk_action(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        trade_id: &str,
        decision_id: &str,
        market: &str,
        direction: Direction,
        quantity: Decimal,
        client_order_id: &str,
    ) -> Result<RiskIntent, SafetyError> {
        self.authorize_action(owner, fencing_epoch, now_ms)?;
        self.prepare_risk_action(
            owner,
            fencing_epoch,
            now_ms,
            trade_id,
            decision_id,
            market,
            direction,
            quantity,
            client_order_id,
        )
    }

    /// Record a risk fill/acknowledgement only while the lease is owned.
    #[allow(clippy::too_many_arguments)]
    pub fn record_risk_fill_authorized(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        intent_id: &str,
        order_id: u64,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
    ) -> Result<(), SafetyError> {
        self.authorize_action(owner, fencing_epoch, now_ms)?;
        let intent = self
            .risk_intents
            .get(intent_id)
            .ok_or_else(|| SafetyError("risk action intent does not exist".to_string()))?;
        if intent.fencing_epoch != fencing_epoch {
            return Err(SafetyError(
                "risk action fencing epoch does not match the active lease".to_string(),
            ));
        }
        self.record_risk_fill(intent_id, order_id, quantity, price, fee, now_ms)
    }

    pub fn has_unresolved_intent(&self) -> bool {
        self.intents.values().any(EntryIntent::is_unresolved)
    }

    pub fn has_unresolved_action(&self) -> bool {
        self.has_unresolved_intent() || self.risk_intents.values().any(RiskIntent::is_unresolved)
    }

    /// Persist a reduce-only risk action before submission (S1/S3/S8). A retry
    /// with the same decision returns the existing durable record; conflicting
    /// content or another pending action on the same trade is rejected.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_risk_action(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        trade_id: &str,
        decision_id: &str,
        market: &str,
        direction: Direction,
        quantity: Decimal,
        client_order_id: &str,
    ) -> Result<RiskIntent, SafetyError> {
        self.prepare_reduction(
            owner,
            fencing_epoch,
            now_ms,
            trade_id,
            decision_id,
            market,
            direction,
            quantity,
            client_order_id,
            false,
        )
    }

    /// Admit a reduce-only emergency action for a confirmed, journaled entry
    /// that still needs protection. The owner and competing intent checks are
    /// the same as for an ordinary risk reduction.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_emergency_close(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        trade_id: &str,
        decision_id: &str,
        market: &str,
        direction: Direction,
        quantity: Decimal,
        client_order_id: &str,
    ) -> Result<RiskIntent, SafetyError> {
        self.prepare_reduction(
            owner,
            fencing_epoch,
            now_ms,
            trade_id,
            decision_id,
            market,
            direction,
            quantity,
            client_order_id,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_reduction(
        &mut self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
        trade_id: &str,
        decision_id: &str,
        market: &str,
        direction: Direction,
        quantity: Decimal,
        client_order_id: &str,
        emergency: bool,
    ) -> Result<RiskIntent, SafetyError> {
        if now_ms < 0
            || trade_id.is_empty()
            || decision_id.is_empty()
            || market.is_empty()
            || client_order_id.is_empty()
            || quantity <= Decimal::ZERO
        {
            return Err(SafetyError("invalid risk action intent".to_string()));
        }
        self.authorize_action(owner, fencing_epoch, now_ms)?;
        if self.intents.values().any(|entry| {
            entry.is_unresolved()
                && !(emergency
                    && entry.trade_id == trade_id
                    && entry.direction == direction
                    && entry.journal_event_id.is_some()
                    && entry
                        .filled_quantity
                        .is_some_and(|filled| filled >= quantity))
        }) {
            return Err(SafetyError(
                "an entry intent is unresolved for this scope".to_string(),
            ));
        }
        let intent_id = RiskIntent::deterministic_id(trade_id, decision_id);
        if let Some(existing) = self.risk_intents.get(&intent_id) {
            if existing.trade_id == trade_id
                && existing.decision_id == decision_id
                && existing.market == market
                && existing.direction == direction
                && existing.quantity == quantity
                && existing.client_order_id == client_order_id
                && existing.fencing_epoch == fencing_epoch
                && existing.emergency == emergency
            {
                return Ok(existing.clone());
            }
            return Err(SafetyError(
                "risk action intent id already exists with different content".to_string(),
            ));
        }
        if self
            .risk_intents
            .values()
            .any(|intent| intent.trade_id == trade_id && intent.is_unresolved())
        {
            return Err(SafetyError(
                "another risk action is unresolved for this trade".to_string(),
            ));
        }
        let intent = RiskIntent {
            intent_id: intent_id.clone(),
            trade_id: trade_id.to_string(),
            decision_id: decision_id.to_string(),
            market: market.to_string(),
            direction,
            quantity,
            client_order_id: client_order_id.to_string(),
            state: RiskIntentState::Prepared,
            order_id: None,
            filled_quantity: None,
            filled_price: None,
            filled_fee: None,
            fencing_epoch,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            observation: None,
            emergency,
        };
        self.risk_intents.insert(intent_id, intent.clone());
        Ok(intent)
    }

    pub fn mark_risk_submission_unknown(
        &mut self,
        intent_id: &str,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        let intent = self
            .risk_intents
            .get_mut(intent_id)
            .ok_or_else(|| SafetyError("risk action intent does not exist".to_string()))?;
        if intent.state == RiskIntentState::Filled {
            return Err(SafetyError(
                "cannot mark an already filled risk action ambiguous".to_string(),
            ));
        }
        intent.state = RiskIntentState::SubmissionUnknown;
        intent.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn mark_risk_reconciliation_required(
        &mut self,
        intent_id: &str,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        let intent = self
            .risk_intents
            .get_mut(intent_id)
            .ok_or_else(|| SafetyError("risk action intent does not exist".to_string()))?;
        if intent.state == RiskIntentState::Filled {
            return Err(SafetyError(
                "cannot require reconciliation for a filled risk action".to_string(),
            ));
        }
        intent.state = RiskIntentState::ReconciliationRequired;
        intent.updated_at_ms = now_ms;
        Ok(())
    }

    /// Resolve a pending risk action after authoritative venue evidence proves
    /// no fill exists. An already filled intent cannot be cleared.
    pub fn reconcile_risk_no_fill(
        &mut self,
        intent_id: &str,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        let intent = self
            .risk_intents
            .get_mut(intent_id)
            .ok_or_else(|| SafetyError("risk action intent does not exist".to_string()))?;
        if intent.state == RiskIntentState::Filled {
            return Err(SafetyError(
                "cannot resolve a filled risk action as no fill".to_string(),
            ));
        }
        intent.state = RiskIntentState::ResolvedNoFill;
        intent.updated_at_ms = now_ms;
        Ok(())
    }

    /// Record an authoritative risk fill with its fee. Repeated identical
    /// reconciliations are idempotent; conflicting fill data is rejected.
    #[allow(clippy::too_many_arguments)]
    pub fn record_risk_fill(
        &mut self,
        intent_id: &str,
        order_id: u64,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        let intent = self
            .risk_intents
            .get_mut(intent_id)
            .ok_or_else(|| SafetyError("risk action intent does not exist".to_string()))?;
        if quantity <= Decimal::ZERO
            || quantity > intent.quantity
            || price <= Decimal::ZERO
            || fee < Decimal::ZERO
            || now_ms < 0
        {
            return Err(SafetyError("invalid risk action fill".to_string()));
        }
        if intent.state == RiskIntentState::Filled
            && intent.order_id == Some(order_id)
            && intent.filled_quantity == Some(quantity)
            && intent.filled_price == Some(price)
            && intent.filled_fee == Some(fee)
        {
            return Ok(());
        }
        if intent.state == RiskIntentState::Filled {
            return Err(SafetyError(
                "conflicting fill for an already filled risk action".to_string(),
            ));
        }
        intent.order_id = Some(order_id);
        intent.filled_quantity = Some(quantity);
        intent.filled_price = Some(price);
        intent.filled_fee = Some(fee);
        intent.state = RiskIntentState::Filled;
        intent.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn is_online(&self, now_ms: i64, config: &RuntimeConfig) -> bool {
        if now_ms < 0 || config.max_heartbeat_age_ms <= 0 {
            return false;
        }
        let heartbeat_fresh = self
            .last_heartbeat_ms
            .is_some_and(|last| last <= now_ms && now_ms - last <= config.max_heartbeat_age_ms);
        let lease_active = self
            .lease
            .as_ref()
            .is_some_and(|lease| lease.is_active(now_ms));
        heartbeat_fresh && lease_active
    }

    pub fn readiness(&self, now_ms: i64, config: &RuntimeConfig) -> Readiness {
        let not_ready = |reason: &str| Readiness::NotReady {
            reason: reason.to_string(),
        };
        if now_ms < 0 || config.max_heartbeat_age_ms <= 0 || config.max_reconciliation_age_ms <= 0 {
            return not_ready("runtime_state_invalid");
        }
        let heartbeat_fresh = self
            .last_heartbeat_ms
            .is_some_and(|last| last <= now_ms && now_ms - last <= config.max_heartbeat_age_ms);
        if !heartbeat_fresh {
            return not_ready("offline");
        }
        let Some(lease) = &self.lease else {
            return not_ready("lease_missing");
        };
        if !lease.is_active(now_ms) {
            return not_ready("lease_expired");
        }
        if self.entries_paused {
            return not_ready(self.pause_reason.as_deref().unwrap_or("entries_paused"));
        }
        let Some(reconciliation) = &self.reconciliation else {
            return not_ready("reconciliation_missing");
        };
        if reconciliation.as_of_ms < 0
            || reconciliation.as_of_ms > now_ms
            || now_ms - reconciliation.as_of_ms > config.max_reconciliation_age_ms
        {
            return not_ready("venue_reconciliation_stale");
        }
        if let Some(reason) = reconciliation.snapshot.entry_block_reason() {
            return not_ready(reason);
        }
        if self.has_unresolved_action() {
            return not_ready("unresolved_intent");
        }
        Readiness::ReadyForEntries
    }

    pub fn authorize_action(
        &self,
        owner: &str,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<(), SafetyError> {
        let lease = self
            .lease
            .as_ref()
            .ok_or_else(|| SafetyError("ownership lease missing".to_string()))?;
        lease.authorizes(owner, fencing_epoch, now_ms)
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
    use crate::{ExposureSnapshot, ExposureStatus, Protection};

    fn flat_snapshot() -> ExposureSnapshot {
        ExposureSnapshot {
            status: ExposureStatus::Flat,
            venue_size: Some(0.0),
            journal_size: Some(0.0),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified: true,
            residual_orders: false,
            detail: "flat".to_string(),
        }
    }

    fn config() -> RuntimeConfig {
        RuntimeConfig {
            max_heartbeat_age_ms: 15_000,
            max_reconciliation_age_ms: 30_000,
        }
    }

    fn lease(expires_at_ms: i64) -> OwnershipLease {
        OwnershipLease {
            owner: "bot-a".into(),
            fencing_epoch: 2,
            expires_at_ms,
        }
    }

    fn intent(now_ms: i64) -> EntryIntent {
        EntryIntent::prepare(
            "bot",
            "testnet",
            "BTC",
            Mode::Paper,
            "signal-1",
            "trade-1",
            Direction::Long,
            Decimal::ONE,
            Decimal::from(100),
            Decimal::from(90),
            Some(Decimal::from(110)),
            5,
            Decimal::from(10),
            "entry",
            "stop",
            Some("target"),
            2,
            now_ms,
        )
        .unwrap()
    }

    #[test]
    fn stale_record_with_expired_lease_is_offline_and_rejects_play() {
        let mut state = RuntimeState::default();
        state.record_heartbeat(1_000).unwrap();
        state.set_lease(lease(1_500));
        state.record_reconciliation(1_000, flat_snapshot()).unwrap();
        let now = 20_000;
        assert!(!state.is_online(now, &config()));
        let readiness = state.readiness(now, &config());
        assert!(!readiness.is_ready());
        assert_eq!(readiness.reason(), Some("offline"));
        // Fresh heartbeat with an expired lease still rejects Play.
        state.record_heartbeat(now).unwrap();
        assert_eq!(
            state.readiness(now, &config()).reason(),
            Some("lease_expired")
        );
        // Restart publishes a fresh heartbeat, lease and verified exposure.
        state.set_lease(lease(now + 15_000));
        state.record_reconciliation(now, flat_snapshot()).unwrap();
        assert!(state.readiness(now, &config()).is_ready());
    }

    #[test]
    fn fresh_heartbeat_with_stale_venue_reconciliation_is_not_ready() {
        let mut state = RuntimeState::default();
        let now = 100_000;
        state.record_heartbeat(now).unwrap();
        state.set_lease(lease(now + 15_000));
        state
            .record_reconciliation(now - 31_000, flat_snapshot())
            .unwrap();
        assert!(state.is_online(now, &config()));
        let readiness = state.readiness(now, &config());
        assert!(!readiness.is_ready());
        assert_eq!(readiness.reason(), Some("venue_reconciliation_stale"));
    }

    #[test]
    fn intent_persists_budget_fee_and_blocks_entries_while_unresolved() {
        let mut state = RuntimeState::default();
        let now = 2_000;
        state.record_heartbeat(now).unwrap();
        state.set_lease(lease(now + 15_000));
        state.record_reconciliation(now, flat_snapshot()).unwrap();
        let mut entry = intent(now);
        assert_eq!(
            entry.intent_id,
            EntryIntent::deterministic_id("bot", "testnet", "BTC", Mode::Paper, "signal-1")
        );
        assert_eq!(entry.approved_trade_budget, Decimal::from(10));
        state.insert_intent(entry.clone()).unwrap();
        assert_eq!(
            state.readiness(now, &config()).reason(),
            Some("unresolved_intent")
        );
        entry
            .record_authoritative_fill(
                7,
                Decimal::ONE,
                Decimal::from(101),
                Decimal::new(4545, 5),
                now,
            )
            .unwrap();
        entry.mark_protection_pending(now);
        entry.mark_protected(now);
        state.update_intent(entry).unwrap();
        assert_eq!(
            state.intents.values().next().unwrap().filled_fee,
            Some(Decimal::new(4545, 5))
        );
        assert!(state.readiness(now, &config()).is_ready());

        let encoded = serde_json::to_string(&state).unwrap();
        let restored: RuntimeState = serde_json::from_str(&encoded).unwrap();
        assert_eq!(restored, state);
        assert_eq!(
            restored
                .intents
                .values()
                .next()
                .unwrap()
                .approved_trade_budget,
            Decimal::from(10)
        );
    }

    #[test]
    fn risk_action_intent_is_durable_and_reconciles_without_duplicates() {
        let mut state = RuntimeState::default();
        let now = 2_000;
        state.record_heartbeat(now).unwrap();
        state.set_lease(lease(now + 15_000));
        state.record_reconciliation(now, flat_snapshot()).unwrap();
        let prepared = state
            .prepare_risk_action(
                "bot-a",
                2,
                now,
                "trade-1",
                "funding-cycle",
                "BTC",
                Direction::Long,
                Decimal::ONE,
                "risk-cloid",
            )
            .unwrap();
        assert_eq!(
            prepared.intent_id,
            RiskIntent::deterministic_id("trade-1", "funding-cycle")
        );
        assert_eq!(
            state.prepare_risk_action(
                "bot-a",
                2,
                now,
                "trade-1",
                "funding-cycle",
                "BTC",
                Direction::Long,
                Decimal::ONE,
                "risk-cloid",
            ),
            Ok(prepared.clone())
        );
        assert!(state
            .prepare_risk_action(
                "bot-a",
                2,
                now,
                "trade-1",
                "second-decision",
                "BTC",
                Direction::Long,
                Decimal::ONE,
                "risk-cloid-2",
            )
            .is_err());
        assert_eq!(
            state.readiness(now, &config()).reason(),
            Some("unresolved_intent")
        );
        state
            .mark_risk_submission_unknown(&prepared.intent_id, now)
            .unwrap();
        assert_eq!(
            state.risk_intents[&prepared.intent_id].state,
            RiskIntentState::SubmissionUnknown
        );
        state
            .mark_risk_reconciliation_required(&prepared.intent_id, now)
            .unwrap();
        state
            .reconcile_risk_no_fill(&prepared.intent_id, now)
            .unwrap();
        assert!(!state.has_unresolved_action());
        let replacement = state
            .prepare_risk_action(
                "bot-a",
                2,
                now,
                "trade-1",
                "second-decision",
                "BTC",
                Direction::Long,
                Decimal::ONE,
                "risk-cloid-2",
            )
            .unwrap();
        state
            .record_risk_fill(
                &replacement.intent_id,
                9,
                Decimal::new(25, 2),
                Decimal::from(100),
                Decimal::new(1125, 5),
                now,
            )
            .unwrap();
        let filled = &state.risk_intents[&replacement.intent_id];
        assert_eq!(filled.state, RiskIntentState::Filled);
        assert_eq!(filled.remaining_quantity(), Decimal::new(75, 2));
        assert_eq!(filled.filled_fee, Some(Decimal::new(1125, 5)));
        assert_eq!(
            state.record_risk_fill(
                &replacement.intent_id,
                9,
                Decimal::new(25, 2),
                Decimal::from(100),
                Decimal::new(1125, 5),
                now,
            ),
            Ok(())
        );
        assert!(state
            .record_risk_fill(
                &replacement.intent_id,
                9,
                Decimal::new(25, 2),
                Decimal::from(100),
                Decimal::new(999, 5),
                now,
            )
            .is_err());
        assert!(!state.has_unresolved_action());
        assert!(!state
            .reconcile_risk_no_fill(&replacement.intent_id, now)
            .is_ok());
    }

    #[test]
    fn authorized_mutations_fail_closed_on_stale_epoch_or_unresolved_action() {
        let mut state = RuntimeState::default();
        let now = 2_000;
        state.record_heartbeat(now).unwrap();
        state.set_lease(lease(now + 15_000));
        state.record_reconciliation(now, flat_snapshot()).unwrap();
        let mut entry = intent(now);
        entry.set_policy_version("perpetual-bot-risk/v1");
        assert!(state
            .prepare_entry_action("bot-a", 1, now, entry.clone())
            .is_err());
        let prepared = state
            .prepare_entry_action("bot-a", 2, now, entry.clone())
            .unwrap();
        assert_eq!(prepared.policy_version, "perpetual-bot-risk/v1");
        // A second entry or risk action cannot start while this one is unresolved.
        let mut second = intent(now);
        second.intent_id = "other-entry".into();
        second.signal_id = "signal-2".into();
        assert!(state.prepare_entry_action("bot-a", 2, now, second).is_err());
        assert!(state
            .prepare_authorized_risk_action(
                "bot-a",
                2,
                now,
                "trade-1",
                "decision",
                "BTC",
                Direction::Long,
                Decimal::ONE,
                "cloid",
            )
            .is_err());
        // A stale epoch cannot record the fill or update the intent.
        assert!(state
            .record_entry_fill_authorized(
                "bot-a",
                1,
                now,
                &prepared.intent_id,
                9,
                Decimal::ONE,
                Decimal::from(100),
                Decimal::ZERO,
            )
            .is_err());
        let mut updated = prepared.clone();
        updated.link_journal_event("trade-1:OPEN", now).unwrap();
        assert!(state
            .update_intent_authorized("bot-a", 1, now, updated.clone())
            .is_err());
        state
            .update_intent_authorized("bot-a", 2, now, updated)
            .unwrap();
        state
            .record_entry_fill_authorized(
                "bot-a",
                2,
                now,
                &prepared.intent_id,
                9,
                Decimal::ONE,
                Decimal::from(100),
                Decimal::ZERO,
            )
            .unwrap();
        assert_eq!(
            state.intents[&prepared.intent_id]
                .journal_event_id
                .as_deref(),
            Some("trade-1:OPEN")
        );
    }

    #[test]
    fn ownership_lease_fencing_blocks_stale_epoch() {
        let lease = lease(10_000);
        assert!(lease.authorizes("bot-a", 2, 9_000).is_ok());
        assert!(lease.authorizes("bot-a", 1, 9_000).is_err());
        assert!(lease.authorizes("bot-b", 2, 9_000).is_err());
        assert!(lease.authorizes("bot-a", 2, 10_000).is_err());
    }
}
