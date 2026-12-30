//! Typed audit records and the common envelope.
//!
//! The wire format is deterministic JSON with snake_case field names and
//! decimal strings. Every record carries a stable `record_id`, a progressive
//! `seq`, the bot/account scope, event and recording timestamps, the fencing
//! epoch and optional correlation identifiers.

use core::fmt;

use domain::strategy::{Decision, StepInput, StrategyActivation, StrategyAnchor};
use domain::trace::{AccountSource, ErrorClass, ErrorShape, Mode, ReconState};
use domain::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SCHEMA_VERSION: &str = "audit/v1";
pub const MAX_RECORD_BYTES: usize = 256 * 1024;
const MAX_ID_BYTES: usize = 256;
const MAX_MESSAGE_BYTES: usize = 1024;
const MAX_SHORT_BYTES: usize = 256;
const MAX_CAUSE_CHAIN: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditError(pub String);

impl AuditError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for AuditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AuditError {}

fn invalid(message: impl Into<String>) -> AuditError {
    AuditError::new(message)
}

fn valid_bounded(value: &str, limit: usize, field: &str) -> Result<(), AuditError> {
    if value.is_empty() || value.len() > limit || value.chars().any(char::is_control) {
        return Err(invalid(format!("invalid {field}")));
    }
    Ok(())
}

fn valid_optional(value: &Option<String>, limit: usize, field: &str) -> Result<(), AuditError> {
    if let Some(value) = value {
        valid_bounded(value, limit, field)?;
    }
    Ok(())
}

/// Opaque, validated identity of one bot scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditScope {
    pub bot: String,
    /// Opaque account reference (for example a hash), never a raw address or key.
    pub account_ref: String,
    pub network: String,
    pub mode: Mode,
    pub market: String,
}

impl AuditScope {
    pub fn validate(&self) -> Result<(), AuditError> {
        for (value, field) in [
            (&self.bot, "bot"),
            (&self.account_ref, "account_ref"),
            (&self.network, "network"),
            (&self.market, "market"),
        ] {
            valid_bounded(value, 128, field)?;
        }
        if !self
            .bot
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(invalid("invalid bot identifier"));
        }
        if !self
            .account_ref
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
        {
            return Err(invalid("invalid opaque account reference"));
        }
        if self.network != "mainnet" && self.network != "testnet" && self.network != "historical" {
            return Err(invalid("invalid network"));
        }
        if !self.market.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'/' | b'@')
        }) {
            return Err(invalid("invalid market identifier"));
        }
        Ok(())
    }
}

/// Common envelope fields carried by every record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditEnvelope {
    pub schema_version: String,
    pub record_id: String,
    pub scope: AuditScope,
    pub seq: u64,
    pub recorded_at_ms: i64,
    pub observed_at_ms: i64,
    pub fencing_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
}

impl AuditEnvelope {
    pub fn validate(&self) -> Result<(), AuditError> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(invalid("unsupported audit schema version"));
        }
        valid_bounded(&self.record_id, MAX_ID_BYTES, "record_id")?;
        self.scope.validate()?;
        if self.seq == 0 {
            return Err(invalid("audit sequence starts at 1"));
        }
        if self.recorded_at_ms < 0 || self.observed_at_ms < 0 {
            return Err(invalid("negative audit timestamp"));
        }
        for (value, field) in [
            (&self.signal_id, "signal_id"),
            (&self.intent_id, "intent_id"),
            (&self.trade_id, "trade_id"),
            (&self.client_order_id, "client_order_id"),
        ] {
            valid_optional(value, MAX_ID_BYTES, field)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationKind {
    Warmup,
    Recovery,
    Operational,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartupRecord {
    pub binary_version: String,
    pub config_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyEvaluatedRecord {
    pub activation: StrategyActivation,
    pub candle_id: domain::trace::CursorId,
    pub engine_version: String,
    pub strategy_content_hash: String,
    pub parameter_hash: String,
    pub descriptor_hash: String,
    pub parameters: Value,
    pub anchor: StrategyAnchor,
    /// Inline anchor independent of the rotating operational checkpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_state_before: Option<String>,
    pub state_hash_before: String,
    pub state_hash_after: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_reference: Option<String>,
    pub evaluation_kind: EvaluationKind,
    pub step_input: StepInput,
    pub decision: Decision,
}

/// A replayable paper strategy-exit evaluation. `input` contains the exact
/// bounded candle window, rule parameters, position and observation time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyExitEvaluatedRecord {
    pub engine_version: String,
    pub input: Value,
    pub decision: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryReviewedRecord {
    pub input: Value,
    pub assessment: Value,
    pub policy_version: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortfolioReviewedRecord {
    pub snapshot: Value,
    pub reservations: Value,
    pub limits: Value,
    pub decision: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExitReviewedRecord {
    pub input: Value,
    pub decision: Value,
    pub policy_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderSubmittedRecord {
    pub client_order_id: String,
    /// `buy` or `sell`.
    pub side: String,
    #[serde(with = "rust_decimal::serde::str")]
    pub quantity: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub limit_price: Decimal,
    pub reduce_only: bool,
    pub submitted_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderOutcomeKind {
    Filled,
    PartiallyFilled,
    Rejected,
    Unfilled,
    Cancelled,
    Ambiguous,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderOutcomeRecord {
    pub client_order_id: String,
    pub outcome: OrderOutcomeKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_order_id: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub filled_quantity: Option<Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub filled_price: Option<Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub fee: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<ErrorClass>,
    pub settled_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProtectionChangedRecord {
    pub trade_id: String,
    pub generation: u32,
    #[serde(with = "rust_decimal::serde::str")]
    pub stop_trigger: Decimal,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub target_trigger: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::str")]
    pub covered_quantity: Decimal,
    pub venue_verified: bool,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentTransitionRecord {
    pub intent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub occurred_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconStateChangedRecord {
    pub state: ReconState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub position_size: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_protective_orders: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<AccountSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadinessChangedRecord {
    pub ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub entries_paused: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorClassifiedRecord {
    pub shape: ErrorShape,
    pub classification: ErrorClass,
    pub operation: String,
    pub message: String,
    #[serde(default)]
    pub cause_chain: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorCommandRecord {
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigChange {
    pub field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigChangedRecord {
    pub config_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_hash: Option<String>,
    #[serde(default)]
    pub changes: Vec<ConfigChange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditGapRecord {
    pub from_ms: i64,
    pub to_ms: i64,
    pub reason: String,
    #[serde(default)]
    pub dropped_records: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_confirmed_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_confirmed_record_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AuditEvent {
    Startup(StartupRecord),
    CandleObserved(domain::trace::CandleSnapshot),
    /// Counts since the preceding sample in this adapter session.
    ConnectionObserved {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot: Option<Box<domain::model::ConnectionSnapshot>>,
        reconnects: u64,
        http_fallbacks: u64,
        skew_ms: Option<i64>,
        max_clock_skew_ms: i64,
        skew_alarms: u64,
    },
    StrategyEvaluated(Box<StrategyEvaluatedRecord>),
    StrategyExitEvaluated(Box<StrategyExitEvaluatedRecord>),
    EntryReviewed(EntryReviewedRecord),
    PortfolioReviewed(PortfolioReviewedRecord),
    ExitReviewed(ExitReviewedRecord),
    /// Counts for reduced logging. Retained reviews have separate ExitReviewed rows.
    HoldSummary {
        from_ms: i64,
        to_ms: i64,
        total: u64,
        retained: u64,
    },
    OrderSubmitted(OrderSubmittedRecord),
    OrderOutcome(OrderOutcomeRecord),
    ProtectionChanged(ProtectionChangedRecord),
    IntentTransition(IntentTransitionRecord),
    ReconStateChanged(ReconStateChangedRecord),
    ReadinessChanged(ReadinessChangedRecord),
    ErrorClassified(ErrorClassifiedRecord),
    OperatorCommand(OperatorCommandRecord),
    ConfigChanged(ConfigChangedRecord),
    AuditGap(AuditGapRecord),
}

impl AuditEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Startup(_) => "startup",
            Self::CandleObserved(_) => "candle_observed",
            Self::ConnectionObserved { .. } => "connection_observed",
            Self::StrategyEvaluated(_) => "strategy_evaluated",
            Self::StrategyExitEvaluated(_) => "strategy_exit_evaluated",
            Self::EntryReviewed(_) => "entry_reviewed",
            Self::PortfolioReviewed(_) => "portfolio_reviewed",
            Self::ExitReviewed(_) => "exit_reviewed",
            Self::HoldSummary { .. } => "hold_summary",
            Self::OrderSubmitted(_) => "order_submitted",
            Self::OrderOutcome(_) => "order_outcome",
            Self::ProtectionChanged(_) => "protection_changed",
            Self::IntentTransition(_) => "intent_transition",
            Self::ReconStateChanged(_) => "recon_state_changed",
            Self::ReadinessChanged(_) => "readiness_changed",
            Self::ErrorClassified(_) => "error_classified",
            Self::OperatorCommand(_) => "operator_command",
            Self::ConfigChanged(_) => "config_changed",
            Self::AuditGap(_) => "audit_gap",
        }
    }

    fn validate(&self) -> Result<(), AuditError> {
        match self {
            Self::Startup(record) => {
                valid_bounded(&record.binary_version, MAX_SHORT_BYTES, "binary_version")?;
                valid_bounded(&record.config_hash, MAX_ID_BYTES, "config_hash")?;
                valid_optional(&record.policy_version, MAX_ID_BYTES, "policy_version")
            }
            Self::ConnectionObserved {
                max_clock_skew_ms, ..
            } => {
                if *max_clock_skew_ms < 0 {
                    return Err(invalid("negative skew limit"));
                }
                Ok(())
            }
            Self::CandleObserved(c) => {
                valid_bounded(&c.market.0, MAX_SHORT_BYTES, "market")?;
                valid_bounded(&c.source.0, 40, "source")?;
                valid_bounded(&c.timeframe.0, 40, "timeframe")?;
                if c.open_time.0 >= c.close_time.0
                    || c.close_time.0 > c.observed_at.0
                    || c.low <= Decimal::ZERO
                    || c.low > c.open.min(c.close)
                    || c.high < c.open.max(c.close)
                    || c.volume < Decimal::ZERO
                {
                    return Err(invalid("invalid closed candle"));
                }
                Ok(())
            }
            Self::StrategyEvaluated(record) => {
                valid_bounded(&record.candle_id.0, MAX_ID_BYTES, "candle_id")?;
                for (value, field) in [
                    (&record.engine_version, "engine_version"),
                    (&record.strategy_content_hash, "strategy_content_hash"),
                    (&record.parameter_hash, "parameter_hash"),
                    (&record.descriptor_hash, "descriptor_hash"),
                    (&record.state_hash_before, "state_hash_before"),
                    (&record.state_hash_after, "state_hash_after"),
                ] {
                    valid_bounded(value, MAX_ID_BYTES, field)?;
                }
                valid_optional(&record.state_reference, MAX_ID_BYTES, "state_reference")
            }
            Self::StrategyExitEvaluated(record) => {
                valid_bounded(&record.engine_version, MAX_SHORT_BYTES, "engine_version")?;
                object_size_guard(&record.input, "input")?;
                object_size_guard(&record.decision, "decision")
            }
            Self::EntryReviewed(record) => {
                valid_bounded(&record.policy_version, MAX_ID_BYTES, "policy_version")?;
                object_size_guard(&record.input, "input")?;
                object_size_guard(&record.assessment, "assessment")
            }
            Self::PortfolioReviewed(record) => {
                object_size_guard(&record.snapshot, "snapshot")?;
                object_size_guard(&record.reservations, "reservations")?;
                object_size_guard(&record.limits, "limits")?;
                object_size_guard(&record.decision, "decision")
            }
            Self::HoldSummary {
                from_ms,
                to_ms,
                total,
                retained,
            } => {
                if *from_ms < 0 || from_ms >= to_ms || *total == 0 || retained >= total {
                    return Err(invalid("invalid omitted Hold interval"));
                }
                Ok(())
            }
            Self::ExitReviewed(record) => {
                valid_bounded(&record.policy_version, MAX_ID_BYTES, "policy_version")?;
                object_size_guard(&record.input, "input")?;
                object_size_guard(&record.decision, "decision")
            }
            Self::OrderSubmitted(record) => {
                valid_bounded(&record.client_order_id, MAX_ID_BYTES, "client_order_id")?;
                if record.side != "buy" && record.side != "sell" {
                    return Err(invalid("invalid order side"));
                }
                if record.quantity <= Decimal::ZERO || record.limit_price <= Decimal::ZERO {
                    return Err(invalid("order quantity and price must be positive"));
                }
                if record.submitted_at_ms < 0 {
                    return Err(invalid("negative order timestamp"));
                }
                Ok(())
            }
            Self::OrderOutcome(record) => {
                valid_bounded(&record.client_order_id, MAX_ID_BYTES, "client_order_id")?;
                if record.settled_at_ms < 0 {
                    return Err(invalid("negative outcome timestamp"));
                }
                if record
                    .filled_quantity
                    .is_some_and(|value| value < Decimal::ZERO)
                    || record
                        .filled_price
                        .is_some_and(|value| value < Decimal::ZERO)
                    || record.fee.is_some_and(|value| value < Decimal::ZERO)
                {
                    return Err(invalid("negative fill or fee"));
                }
                Ok(())
            }
            Self::ProtectionChanged(record) => {
                valid_bounded(&record.trade_id, MAX_ID_BYTES, "trade_id")?;
                if record.stop_trigger <= Decimal::ZERO
                    || record.covered_quantity <= Decimal::ZERO
                    || record
                        .target_trigger
                        .is_some_and(|target| target <= Decimal::ZERO)
                {
                    return Err(invalid("invalid protection price or quantity"));
                }
                if record.observed_at_ms < 0 {
                    return Err(invalid("negative protection timestamp"));
                }
                Ok(())
            }
            Self::IntentTransition(record) => {
                valid_bounded(&record.intent_id, MAX_ID_BYTES, "intent_id")?;
                valid_bounded(&record.to, MAX_SHORT_BYTES, "to")?;
                if let Some(from) = &record.from {
                    valid_bounded(from, MAX_SHORT_BYTES, "from")?;
                }
                valid_optional(&record.reason, MAX_MESSAGE_BYTES, "reason")?;
                if record.occurred_at_ms < 0 {
                    return Err(invalid("negative transition timestamp"));
                }
                Ok(())
            }
            Self::ReconStateChanged(record) => {
                valid_optional(&record.reason, MAX_MESSAGE_BYTES, "reason")
            }
            Self::ReadinessChanged(record) => {
                valid_optional(&record.reason, MAX_MESSAGE_BYTES, "reason")
            }
            Self::ErrorClassified(record) => {
                valid_bounded(&record.operation, MAX_SHORT_BYTES, "operation")?;
                valid_bounded(&record.message, MAX_MESSAGE_BYTES, "message")?;
                if record.cause_chain.len() > MAX_CAUSE_CHAIN {
                    return Err(invalid("cause chain is too long"));
                }
                for cause in &record.cause_chain {
                    if cause.len() > MAX_SHORT_BYTES || cause.chars().any(char::is_control) {
                        return Err(invalid("invalid cause chain entry"));
                    }
                }
                Ok(())
            }
            Self::OperatorCommand(record) => {
                valid_bounded(&record.command, MAX_SHORT_BYTES, "command")?;
                valid_optional(&record.actor, MAX_SHORT_BYTES, "actor")?;
                valid_optional(&record.reason, MAX_MESSAGE_BYTES, "reason")
            }
            Self::ConfigChanged(record) => {
                valid_bounded(&record.config_hash, MAX_ID_BYTES, "config_hash")?;
                valid_optional(&record.previous_hash, MAX_ID_BYTES, "previous_hash")?;
                if record.changes.len() > 64 {
                    return Err(invalid("too many configuration changes"));
                }
                for change in &record.changes {
                    valid_bounded(&change.field, MAX_SHORT_BYTES, "change field")?;
                    valid_optional(&change.before, MAX_MESSAGE_BYTES, "before value")?;
                    valid_optional(&change.after, MAX_MESSAGE_BYTES, "after value")?;
                }
                Ok(())
            }
            Self::AuditGap(record) => {
                if record.from_ms < 0 || record.to_ms < record.from_ms {
                    return Err(invalid("invalid audit gap interval"));
                }
                valid_bounded(&record.reason, MAX_SHORT_BYTES, "gap reason")?;
                valid_optional(
                    &record.last_confirmed_record_id,
                    MAX_ID_BYTES,
                    "last_confirmed_record_id",
                )
            }
        }
    }
}

fn object_size_guard(value: &Value, field: &str) -> Result<(), AuditError> {
    let encoded = serde_json::to_vec(value).map_err(|_| invalid(format!("invalid {field}")))?;
    if encoded.len() > MAX_RECORD_BYTES {
        return Err(invalid(format!("{field} is too large")));
    }
    Ok(())
}

/// One complete audit record: envelope plus typed event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditRecord {
    #[serde(flatten)]
    pub envelope: AuditEnvelope,
    pub event: AuditEvent,
}

impl AuditRecord {
    pub fn new(
        scope: AuditScope,
        seq: u64,
        recorded_at_ms: i64,
        observed_at_ms: i64,
        fencing_epoch: u64,
        event: AuditEvent,
    ) -> Self {
        let record_id = format!(
            "{}:{}:{}:{}:{}",
            scope.bot,
            scope.network,
            mode_name(scope.mode),
            scope.market,
            seq
        );
        Self {
            envelope: AuditEnvelope {
                schema_version: SCHEMA_VERSION.to_string(),
                record_id,
                scope,
                seq,
                recorded_at_ms,
                observed_at_ms,
                fencing_epoch,
                signal_id: None,
                intent_id: None,
                trade_id: None,
                client_order_id: None,
            },
            event,
        }
    }

    pub fn with_record_id(mut self, record_id: impl Into<String>) -> Self {
        self.envelope.record_id = record_id.into();
        self
    }

    pub fn correlate(
        mut self,
        signal_id: Option<&str>,
        intent_id: Option<&str>,
        trade_id: Option<&str>,
        client_order_id: Option<&str>,
    ) -> Self {
        self.envelope.signal_id = signal_id.map(str::to_string);
        self.envelope.intent_id = intent_id.map(str::to_string);
        self.envelope.trade_id = trade_id.map(str::to_string);
        self.envelope.client_order_id = client_order_id.map(str::to_string);
        self
    }

    pub fn validate(&self) -> Result<(), AuditError> {
        self.envelope.validate()?;
        self.event.validate()?;
        let encoded = serde_json::to_vec(self)
            .map_err(|_| invalid("audit record cannot be encoded as JSON"))?;
        if encoded.len() > MAX_RECORD_BYTES {
            return Err(invalid("audit record exceeds the maximum encoded size"));
        }
        Ok(())
    }

    /// Serialize one NDJSON line with the trailing newline.
    pub fn to_json_line(&self) -> Result<String, AuditError> {
        self.validate()?;
        let mut encoded = serde_json::to_vec(self)
            .map_err(|_| invalid("audit record cannot be encoded as JSON"))?;
        encoded.push(b'\n');
        String::from_utf8(encoded).map_err(|_| invalid("audit record is not valid UTF-8"))
    }

    /// Parse and validate one NDJSON line, rejecting truncated or oversized input.
    pub fn from_json_line(line: &str) -> Result<Self, AuditError> {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() || trimmed.len() > MAX_RECORD_BYTES {
            return Err(invalid("invalid or oversized audit record line"));
        }
        let record: Self =
            serde_json::from_str(trimmed).map_err(|_| invalid("malformed audit record JSON"))?;
        record.validate()?;
        Ok(record)
    }

    /// Canonical JSON bytes used by the spool and later persistence layers.
    pub fn to_json_value(&self) -> Result<Value, AuditError> {
        self.validate()?;
        serde_json::to_value(self).map_err(|_| invalid("audit record cannot be encoded as JSON"))
    }
}

fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Paper => "paper",
        Mode::Exchange => "exchange",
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

    fn scope() -> AuditScope {
        AuditScope {
            bot: "bot".into(),
            account_ref: "acct-ref".into(),
            network: "testnet".into(),
            mode: Mode::Paper,
            market: "BTC".into(),
        }
    }

    fn startup() -> AuditEvent {
        AuditEvent::Startup(StartupRecord {
            binary_version: "0.1.0".into(),
            config_hash: "abc".into(),
            policy_version: Some("perpetual-bot-risk/v1".into()),
        })
    }

    #[test]
    fn record_round_trips_through_one_ndjson_line() {
        let record = AuditRecord::new(scope(), 1, 1000, 900, 2, startup()).correlate(
            None,
            Some("intent"),
            Some("trade"),
            None,
        );
        let line = record.to_json_line().unwrap();
        assert!(line.ends_with('\n'));
        let parsed = AuditRecord::from_json_line(&line).unwrap();
        assert_eq!(parsed, record);
        assert_eq!(parsed.event.kind(), "startup");
        assert_eq!(parsed.envelope.scope.mode, Mode::Paper);
    }

    #[test]
    fn hostile_lines_return_errors() {
        assert!(AuditRecord::from_json_line("{\"schema_version\":").is_err());
        let mut huge = String::from("{\"schema_version\":\"audit/v1\",\"record_id\":\"");
        huge.push_str(&"a".repeat(MAX_RECORD_BYTES + 10));
        assert!(AuditRecord::from_json_line(&huge).is_err());
        let mut record = AuditRecord::new(scope(), 1, 1, 1, 1, startup());
        record.envelope.record_id = "a".repeat(MAX_ID_BYTES + 1);
        assert!(record.validate().is_err());
    }
}
