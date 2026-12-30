//! Effective runtime state publication for the controller contract.
//!
//! Builds the `/health`-style readiness plus verified exposure, day baseline,
//! remaining risk budget, pause reason and last portfolio decision. Exchange
//! provided values are read-only; publication writes only the `runtime` field
//! and never overwrites the operator's editable settings.

use domain::Decimal;
use risk_engine::PerpetualRisk;
use safety::{RuntimeConfig, RuntimeState};
use telemetry::MongoStore;

use crate::risk_runtime::RiskRuntime;

pub(crate) const EXCHANGE_FRESHNESS: RuntimeConfig = RuntimeConfig {
    max_heartbeat_age_ms: 15_000,
    max_reconciliation_age_ms: 30_000,
};

#[derive(Clone)]
pub struct RuntimeStatusInput<'a> {
    pub runtime: &'a RiskRuntime,
    pub safety: &'a RuntimeState,
    pub now_ms: i64,
    pub safety_config: &'a RuntimeConfig,
    pub equity: Option<Decimal>,
    pub portfolio_decision: Option<serde_json::Value>,
}

fn decimal_string(value: Decimal) -> String {
    value.to_string()
}

/// Build the effective controller-visible runtime state. Readiness is tied to
/// fresh heartbeat, reconciliation, ownership lease and resolved actions.
pub fn build_effective_state(input: &RuntimeStatusInput<'_>) -> Result<serde_json::Value, String> {
    let policy_version = {
        let persisted = input.runtime.persisted_state();
        if persisted.policy_version.is_empty() {
            PerpetualRisk::CONTRACT.id.to_string()
        } else {
            persisted.policy_version.clone()
        }
    };
    let readiness = input.safety.readiness(input.now_ms, input.safety_config);
    let day = input.runtime.day().cloned();
    let daily_latched = day.as_ref().is_some_and(|day| day.daily_loss_latched());
    let pause_reason = if let Some(reason) = input.safety.pause_reason.as_deref() {
        Some(reason.to_string())
    } else if daily_latched {
        Some("daily_loss_limit".to_string())
    } else if input.safety.entries_paused {
        Some("entries_paused".to_string())
    } else {
        None
    };
    let day_json = match &day {
        Some(day) => {
            let daily_limit = Decimal::try_from(input.runtime.risk_config().max_daily_loss)
                .ok()
                .and_then(|fraction| day.operating_capital().checked_mul(fraction));
            let daily_pnl = input
                .equity
                .and_then(|equity| input.runtime.daily_pnl(input.now_ms, equity).ok());
            let remaining = match (daily_limit, daily_pnl) {
                (Some(limit), Some(pnl)) => limit
                    .checked_add(pnl)
                    .map(|remaining| remaining.max(Decimal::ZERO)),
                _ => None,
            };
            serde_json::json!({
                "calendarDayUtc": day.calendar_day_utc(),
                "openingEquity": decimal_string(day.opening_equity()),
                "operatingCapital": decimal_string(day.operating_capital()),
                "allocationCeiling": decimal_string(day.allocation_ceiling()),
                "surplusAtOpen": decimal_string(day.surplus_at_open()),
                "dailyLossLatched": day.daily_loss_latched(),
                "dailyLossLimit": daily_limit.map(decimal_string),
                "remainingRiskBudget": remaining.map(decimal_string),
            })
        }
        None => serde_json::Value::Null,
    };
    let exposure = input.safety.reconciliation.as_ref().map(|record| {
        serde_json::json!({
            "asOf": record.as_of_ms,
            "snapshot": record.snapshot,
        })
    });
    let readiness = if readiness.is_ready() && daily_latched {
        safety::Readiness::NotReady {
            reason: "daily_loss_limit".into(),
        }
    } else {
        readiness
    };
    let entries_allowed = readiness.is_ready();
    let reason = readiness.reason();
    let readiness_json = serde_json::to_value(&readiness)
        .map_err(|error| format!("serialize readiness: {error}"))?;
    Ok(serde_json::json!({
        "policyVersion": policy_version,
        "scope": {
            "scopeId": input.runtime.scope_id(),
            "botName": input.runtime.bot_name(),
            "account": input.runtime.account(),
            "mode": input.runtime.persisted_state().scope.as_ref().map(|scope| scope.mode),
        },
        "asOf": input.now_ms,
        "readiness": readiness_json,
        "health": {
            "ready": entries_allowed,
            "state": if entries_allowed { "READY" } else { "NOT_READY" },
            "reason": reason,
            "online": input.safety.is_online(input.now_ms, input.safety_config),
            "entriesPaused": pause_reason.is_some() || input.safety.entries_paused,
            "pauseReason": pause_reason,
            "verifiedExposure": exposure,
        },
        "live": {
            "online": input.safety.is_online(input.now_ms, input.safety_config),
            "lastHeartbeatMs": input.safety.last_heartbeat_ms,
            "lease": input.safety.lease,
        },
        "dayBaseline": day_json,
        "pauseReason": pause_reason,
        "entriesAllowed": entries_allowed,
        "lastPortfolioDecision": input.portfolio_decision,
    }))
}

/// Publish effective state while preserving operator settings.
pub async fn publish_effective_state(
    store: &MongoStore,
    input: &RuntimeStatusInput<'_>,
    now_ms: i64,
) -> Result<serde_json::Value, String> {
    let payload = build_effective_state(input)?;
    store
        .publish_runtime_state(input.runtime.bot_name(), &payload, now_ms)
        .await
        .map_err(|error| error.to_string())?;
    Ok(payload)
}
