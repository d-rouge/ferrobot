//! Data exchanged with a strategy at the close of its primary candle.
//!
//! Prices and indicator values use finite binary64 numbers for strategy math.
//! Quantities remain exact decimals in base units. The runtime validates
//! actions and rounds prices to the instrument tick at the risk boundary.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::trace::{CursorId, Direction, StrategyId, Timeframe};
use crate::{Decimal, Timestamp};

/// Market data and execution feedback available for one evaluation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepInput {
    pub candle: StrategyCandle,
    /// Newly closed candles, oldest first per timeframe, through the primary
    /// close. The first step also includes each secondary anchor candle.
    pub secondary: BTreeMap<Timeframe, Vec<StrategyCandle>>,
    pub trade: Option<TradeContext>,
    pub pending_entry: Option<PendingEntryContext>,
    pub recent: RecentTradeSummary,
    /// Actions rejected on the previous primary candle.
    pub rejections: Vec<ActionRejection>,
}

/// Closed OHLCV data for strategy calculations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyCandle {
    pub id: CursorId,
    pub open_time: Timestamp,
    pub close_time: Timestamp,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    /// Volume in base units.
    pub volume: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradeContext {
    pub trade_id: String,
    pub direction: Direction,
    pub origin_module: Option<String>,
    pub entry_price: f64,
    #[serde(with = "rust_decimal::serde::str")]
    pub initial_quantity: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub remaining_quantity: Decimal,
    pub current_stop: f64,
    pub current_target: Option<f64>,
    /// Initial risk per unit, expressed as a price distance.
    pub initial_risk: f64,
    pub favorable_extreme: f64,
    pub adverse_extreme: f64,
    pub partial_exits: Vec<PartialExit>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartialExit {
    pub candle_id: CursorId,
    pub price: f64,
    #[serde(with = "rust_decimal::serde::str")]
    pub quantity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingEntryContext {
    pub price: f64,
    pub age_candles: u32,
    #[serde(with = "rust_decimal::serde::str")]
    pub remaining_quantity: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecentTradeSummary {
    pub last_exit: Option<RecentExit>,
    pub trades_opened_today_utc: u32,
    pub consecutive_losses: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecentExit {
    pub candle_id: CursorId,
    pub direction: Direction,
    pub outcome: ExitOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitOutcome {
    Stop,
    Target,
    Strategy,
    Risk,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionRejection {
    pub action: ActionKind,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionKind {
    Enter,
    UpdateProtection,
    Reduce,
    Exit,
    CancelEntry,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    /// Empty for a no-op. The runtime checks combinations and precedence.
    pub actions: Vec<Action>,
    pub diagnostics: Diagnostics,
    pub readiness: Readiness,
}

/// Selected diagnostics for a single step.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Diagnostics {
    pub regime: Option<String>,
    pub module: Option<String>,
    pub reason_codes: Vec<String>,
    pub indicators: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Readiness {
    Ready,
    NotReady { reason: String },
}

/// A request for the runtime to evaluate through risk and safety.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Action {
    Enter {
        direction: Direction,
        signal_id: String,
        stop: StopSpec,
        target_policy: Option<TargetSpec>,
        execution: EntryExecution,
        reason: String,
    },
    UpdateProtection {
        /// An omitted field leaves the current protection in force.
        stop: Option<StopSpec>,
        target: Option<TargetSpec>,
        trailing_policy: Option<TrailingPolicy>,
    },
    Reduce {
        size: ReduceSize,
        reason: String,
    },
    Exit {
        reason: String,
    },
    CancelEntry {
        reason: String,
    },
}

impl Action {
    /// Stable identifier for precedence, rejection feedback and idempotency.
    pub fn kind(&self) -> ActionKind {
        match self {
            Self::Enter { .. } => ActionKind::Enter,
            Self::UpdateProtection { .. } => ActionKind::UpdateProtection,
            Self::Reduce { .. } => ActionKind::Reduce,
            Self::Exit { .. } => ActionKind::Exit,
            Self::CancelEntry { .. } => ActionKind::CancelEntry,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum StopSpec {
    Price(f64),
    Distance(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum TargetSpec {
    Price(f64),
    RiskMultiple(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EntryExecution {
    ProtectedIoc,
    PostOnlyLimit { price: f64, ttl_candles: u32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ReduceSize {
    /// Fraction of the remaining position.
    Fraction(f64),
    Quantity(#[serde(with = "rust_decimal::serde::str")] Decimal),
}

/// Trailing distance from the favorable extreme, expressed in price units.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TrailingPolicy {
    pub distance: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyCapabilities {
    pub data: DataRequirements,
    pub exec: ExecutionCapabilities,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataRequirements {
    pub volume: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionCapabilities {
    pub protection_update: bool,
    pub trailing: bool,
    pub partial_exit: bool,
    pub post_only_limit: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyDescriptor {
    pub strategy_id: StrategyId,
    pub primary: Timeframe,
    pub secondary: Vec<Timeframe>,
    pub history_bars: u32,
    pub max_lookback: u32,
    /// Indicator and primitive names mapped to their semantic versions.
    pub indicators: BTreeMap<String, String>,
    pub primitives: BTreeMap<String, String>,
    pub capabilities: StrategyCapabilities,
    /// Parameter schema, constraints, defaults and units for the controller.
    pub parameters: serde_json::Value,
    pub regime_change_policy: Option<RegimeChangePolicy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegimeChangePolicy {
    EntryBound,
    CurrentRegime,
}

/// Identifies the inputs that pin a strategy activation to a specific build.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyIdentity {
    pub strategy_id: StrategyId,
    pub content_hash: String,
    pub parameter_hash: String,
    pub descriptor_hash: String,
    pub engine_version: String,
    pub anchor: StrategyAnchor,
}

/// First candle of the activation's history on each timeframe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyAnchor {
    pub primary: CursorId,
    pub secondary: BTreeMap<Timeframe, CursorId>,
}

/// Durable activation settings. An activation ID pins the package, parameters
/// and starting candle across restarts, including engine upgrades.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyActivation {
    pub activation_id: String,
    pub activation_open: Timestamp,
    pub identity: StrategyIdentity,
    /// Earliest retained candles used to seed a window before the anchor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmup_start: Option<StrategyAnchor>,
}

/// State immediately after processing one primary candle. Keep the canonical
/// JSON as text so transport and database encoders preserve its exact bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyCheckpoint {
    pub candle_id: CursorId,
    pub candle_open: Timestamp,
    pub engine_version: String,
    pub state_hash: String,
    pub canonical_state: String,
}

pub const STRATEGY_CHECKPOINT_RETENTION: usize = 3;
