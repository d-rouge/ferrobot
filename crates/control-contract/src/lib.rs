#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! Closed, versioned messages for the read-only control channel.
//!
//! These types do not implement transport, authentication or runtime access.
//! No field accepts a path, account identifier, raw venue data or free-form error.

use schemars::JsonSchema;
use serde::{de, Deserialize, Deserializer, Serialize};

/// IDs are opaque and bounded so they cannot be interpreted as filesystem paths.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, JsonSchema)]
#[serde(transparent)]
pub struct OpaqueId(#[schemars(length(min = 1, max = 128), pattern(r"^[A-Za-z0-9_-]+$"))] String);

impl OpaqueId {
    pub fn new(value: impl Into<String>) -> Result<Self, &'static str> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 128
            || !value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        {
            return Err("invalid opaque identifier");
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for OpaqueId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(de::Error::custom)
    }
}

/// Internal IPC protocol version, independent of the public application schema.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
pub enum ChannelVersion {
    #[serde(rename = "ferrobot.ipc/v1")]
    V1,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
pub enum ApplicationSchema {
    #[serde(rename = "ferrobot.control/v1")]
    V1,
}

/// Only implemented read operations may be added here; never dispatch arbitrary URLs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadRequest {
    BotLive { instance_id: OpaqueId },
    BotHealth { instance_id: OpaqueId },
    PortfolioGet { instance_id: OpaqueId },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: ChannelVersion,
    pub request_id: OpaqueId,
    pub request: ReadRequest,
}

/// Unknown is distinct from a verified negative observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    Yes,
    No,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DataSource {
    SyntheticRuntime,
    SyntheticHistoricalSnapshot,
    Runtime,
    HistoricalSnapshot,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub instance_id: OpaqueId,
    pub generation: OpaqueId,
    pub revision: OpaqueId,
    pub source: DataSource,
    pub observed_at_ms: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum InstanceMode {
    Paper,
    Exchange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Provider {
    Offline,
    Hyperliquid,
    Lighter,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Network {
    Mainnet,
    Testnet,
}

/// Registry values are configured, and unknown runtime details remain null.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InstanceInfo {
    pub instance_id: OpaqueId,
    pub generation: OpaqueId,
    pub mode: Option<InstanceMode>,
    pub provider: Option<Provider>,
    pub network: Option<Network>,
    pub market: Option<OpaqueId>,
    pub runtime_available: Observation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityName {
    InstancesList,
    CapabilitiesGet,
    BotLive,
    BotHealth,
    PortfolioGet,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityAvailability {
    Available,
    Conditional,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityReason {
    RuntimeNotVerified,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Capability {
    pub name: CapabilityName,
    pub availability: CapabilityAvailability,
    pub reason: Option<CapabilityReason>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RiskContractView {
    pub id: String,
    pub instrument: String,
    pub trading_day_timezone: String,
    pub entry_risk: String,
    pub daily_pnl: String,
    pub strategy_evaluation: String,
    pub open_risk_evaluation: String,
    pub intervention: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PortfolioReason {
    NotEvaluated,
    RiskIntervention,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadData {
    RiskContract {
        contract: RiskContractView,
    },
    InstancesList {
        instances: Vec<InstanceInfo>,
    },
    Capabilities {
        instance_id: OpaqueId,
        generation: OpaqueId,
        tools: Vec<Capability>,
    },
    BotLive {
        provenance: Provenance,
        process_live: bool,
        online: Observation,
    },
    BotHealth {
        provenance: Provenance,
        ready: Observation,
        entries_allowed: Observation,
        operator_paused: Observation,
    },
    Portfolio {
        provenance: Provenance,
        allowed: Observation,
        reason: PortfolioReason,
        fresh: Observation,
        exposure_known: Observation,
        protection_known: Observation,
    },
}

/// Error codes intentionally carry no original driver, venue or filesystem message.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidInput,
    Forbidden,
    Unsupported,
    NotReady,
    Unavailable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    Succeeded { data: ReadData },
    Failed { error: ErrorCode, retryable: bool },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(extend("unevaluatedProperties" = false))]
pub struct Response {
    pub schema: ApplicationSchema,
    pub request_id: OpaqueId,
    pub as_of_ms: i64,
    #[serde(flatten)]
    pub outcome: Outcome,
}
