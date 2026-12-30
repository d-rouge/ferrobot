//! Explicitly configured synthetic read-only profile. Not a production policy.
use std::sync::atomic::{AtomicU64, Ordering};

use control_contract::{
    ApplicationSchema, Capability, CapabilityAvailability, CapabilityName, CapabilityReason,
    ChannelVersion, ErrorCode, InstanceInfo, Observation, OpaqueId, Outcome, ReadData, ReadRequest,
    Request, Response, RiskContractView,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ListToolsResult,
        PaginatedRequestParams, Tool, ToolAnnotations,
    },
    ErrorData,
};
use roboperp_mcp::runtime::{RuntimeClient, RuntimeError};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

static REQUEST_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Target {
    instance_id: OpaqueId,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Empty {}

fn next_request_id() -> Result<OpaqueId, ErrorData> {
    let mut next = REQUEST_SEQUENCE.load(Ordering::Relaxed);
    loop {
        let following = next
            .checked_add(1)
            .ok_or_else(|| ErrorData::internal_error("request capacity exhausted", None))?;
        match REQUEST_SEQUENCE.compare_exchange_weak(
            next,
            following,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(current) => next = current,
        }
    }
    OpaqueId::new(format!("req-{next}"))
        .map_err(|_| ErrorData::internal_error("request identifier unavailable", None))
}

fn tool<T: JsonSchema>(name: &'static str, description: &'static str) -> Result<Tool, ErrorData> {
    let schema = serde_json::to_value(schemars::schema_for!(T))
        .map_err(|_| ErrorData::internal_error("schema unavailable", None))?;
    let schema = schema
        .as_object()
        .cloned()
        .ok_or_else(|| ErrorData::internal_error("schema unavailable", None))?;
    let mut tool = Tool::new(name, description, schema).with_annotations(
        ToolAnnotations::new()
            .read_only(true)
            .destructive(false)
            .idempotent(true)
            .open_world(false),
    );
    let output = serde_json::to_value(schemars::schema_for!(Response))
        .map_err(|_| ErrorData::internal_error("schema unavailable", None))?;
    tool.output_schema = Some(std::sync::Arc::new(
        output
            .as_object()
            .cloned()
            .ok_or_else(|| ErrorData::internal_error("schema unavailable", None))?,
    ));
    Ok(tool)
}

pub fn list(
    runtime: Option<&RuntimeClient>,
    research: bool,
    params: Option<PaginatedRequestParams>,
) -> Result<ListToolsResult, ErrorData> {
    if params.and_then(|params| params.cursor).is_some() {
        return Err(ErrorData::invalid_params("invalid cursor", None));
    }
    let mut tools = if runtime.is_some() {
        vec![
            tool::<Empty>("instances_list", "List the configured synthetic instance")?,
            tool::<Target>(
                "capabilities_get",
                "Describe configured synthetic read capabilities",
            )?,
            tool::<Target>(
                "bot_live",
                "Read synthetic instance liveness and verified owner status",
            )?,
            tool::<Target>(
                "bot_health",
                "Read synthetic instance readiness and entry admission",
            )?,
        ]
    } else {
        Vec::new()
    };
    if research {
        tools.push(tool::<Empty>(
            "risk_contract",
            "Read the compiled offline risk contract",
        )?);
    }
    Ok(ListToolsResult {
        tools,
        ..Default::default()
    })
}

fn result(response: Response) -> Result<CallToolResponse, ErrorData> {
    let failed = matches!(response.outcome, Outcome::Failed { .. });
    let value = serde_json::to_value(response)
        .map_err(|_| ErrorData::internal_error("response unavailable", None))?;
    Ok(if failed {
        CallToolResult::structured_error(value)
    } else {
        CallToolResult::structured(value)
    }
    .into())
}

fn success(request_id: OpaqueId, data: ReadData) -> Response {
    Response {
        schema: ApplicationSchema::V1,
        request_id,
        as_of_ms: chrono::Utc::now().timestamp_millis(),
        outcome: Outcome::Succeeded { data },
    }
}

fn failure(request_id: OpaqueId, error: ErrorCode, retryable: bool) -> Response {
    Response {
        schema: ApplicationSchema::V1,
        request_id,
        as_of_ms: chrono::Utc::now().timestamp_millis(),
        outcome: Outcome::Failed { error, retryable },
    }
}

pub async fn call(
    runtime: Option<&RuntimeClient>,
    research: bool,
    capacity: &tokio::sync::Semaphore,
    params: CallToolRequestParams,
) -> Result<CallToolResponse, ErrorData> {
    if params.name == "risk_contract" && research {
        let request_id = next_request_id()?;
        let arguments = Value::Object(params.arguments.unwrap_or_default());
        if serde_json::from_value::<Empty>(arguments).is_err() {
            return result(failure(request_id, ErrorCode::InvalidInput, false));
        }
        let contract = domain::model::PERPETUAL_BOT_RISK;
        return result(success(
            request_id,
            ReadData::RiskContract {
                contract: RiskContractView {
                    id: contract.id.to_owned(),
                    instrument: contract.instrument.to_owned(),
                    trading_day_timezone: contract.trading_day_timezone.to_owned(),
                    entry_risk: contract.entry_risk.to_owned(),
                    daily_pnl: contract.daily_pnl.to_owned(),
                    strategy_evaluation: contract.strategy_evaluation.to_owned(),
                    open_risk_evaluation: contract.open_risk_evaluation.to_owned(),
                    intervention: contract.intervention.to_owned(),
                },
            },
        ));
    }
    let Some(runtime) = runtime else {
        return Err(ErrorData::invalid_params("unknown tool", None));
    };
    if !matches!(
        params.name.as_ref(),
        "instances_list" | "capabilities_get" | "bot_live" | "bot_health"
    ) {
        return Err(ErrorData::invalid_params("unknown tool", None));
    }
    let request_id = next_request_id()?;
    let arguments = Value::Object(params.arguments.unwrap_or_default());
    if params.name == "instances_list" {
        if serde_json::from_value::<Empty>(arguments).is_err() {
            return result(failure(request_id, ErrorCode::InvalidInput, false));
        }
        let instance = InstanceInfo {
            instance_id: runtime.instance_id().clone(),
            generation: runtime.generation().clone(),
            mode: None,
            provider: None,
            network: None,
            market: None,
            runtime_available: Observation::Unknown,
        };
        return result(success(
            request_id,
            ReadData::InstancesList {
                instances: vec![instance],
            },
        ));
    }
    let target: Target = match serde_json::from_value(arguments) {
        Ok(target) => target,
        Err(_) => return result(failure(request_id, ErrorCode::InvalidInput, false)),
    };
    if &target.instance_id != runtime.instance_id() {
        return result(failure(request_id, ErrorCode::Forbidden, false));
    }
    if params.name == "capabilities_get" {
        let tools = [
            (
                CapabilityName::InstancesList,
                CapabilityAvailability::Available,
                None,
            ),
            (
                CapabilityName::CapabilitiesGet,
                CapabilityAvailability::Available,
                None,
            ),
            (
                CapabilityName::BotLive,
                CapabilityAvailability::Conditional,
                Some(CapabilityReason::RuntimeNotVerified),
            ),
            (
                CapabilityName::BotHealth,
                CapabilityAvailability::Conditional,
                Some(CapabilityReason::RuntimeNotVerified),
            ),
        ]
        .into_iter()
        .map(|(name, availability, reason)| Capability {
            name,
            availability,
            reason,
        })
        .collect();
        return result(success(
            request_id,
            ReadData::Capabilities {
                instance_id: runtime.instance_id().clone(),
                generation: runtime.generation().clone(),
                tools,
            },
        ));
    }
    let request = match params.name.as_ref() {
        "bot_live" => ReadRequest::BotLive {
            instance_id: target.instance_id,
        },
        "bot_health" => ReadRequest::BotHealth {
            instance_id: target.instance_id,
        },
        _ => return Err(ErrorData::invalid_params("unknown tool", None)),
    };
    let Ok(_permit) = capacity.try_acquire() else {
        return result(failure(request_id, ErrorCode::Unavailable, true));
    };
    let response = match runtime
        .read(Request {
            version: ChannelVersion::V1,
            request_id: request_id.clone(),
            request,
        })
        .await
    {
        Ok(response) => response,
        Err(RuntimeError::ScopeMismatch) => failure(request_id, ErrorCode::Forbidden, false),
        Err(RuntimeError::InvalidResponse | RuntimeError::Unavailable) => {
            failure(request_id, ErrorCode::Unavailable, true)
        }
    };
    result(response)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn saturated_read_capacity_returns_retryable_unavailable() {
        let runtime = RuntimeClient::new(
            "/nonexistent".into(),
            OpaqueId::new("demo").unwrap(),
            OpaqueId::new("generation").unwrap(),
        );
        let mut arguments = serde_json::Map::new();
        arguments.insert("instance_id".into(), Value::String("demo".into()));
        let params = CallToolRequestParams::new("bot_health").with_arguments(arguments);
        let response = call(
            Some(&runtime),
            false,
            &tokio::sync::Semaphore::new(0),
            params,
        )
        .await
        .unwrap();
        let CallToolResponse::Complete(response) = response else {
            panic!("expected a completed result");
        };
        let output = serde_json::to_value(response).unwrap();
        assert_eq!(output["isError"], true);
        assert_eq!(output["structuredContent"]["error"], "unavailable");
        assert_eq!(output["structuredContent"]["retryable"], true);
    }
}
