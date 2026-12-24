//! Testnet qualification of the shared exchange risk path.
//!
//! Reads `secrets/testnet.key`, acquires a scoped lease in local MongoDB,
//! opens a minimum-size protected BTC position, runs the shared risk policy,
//! executes a durable reduce-only risk action, verifies residual protection,
//! cleans up only this run's identifiers/exposure and publishes the outcome.
//!
//! Testnet only. Never prints the private key. The mockable core lives in
//! `roboperp_bot::qualification`; its report distinguishes simulated outcomes
//! from a verified testnet run.

use std::time::{SystemTime, UNIX_EPOCH};

use exchange_port::Provider;
use hyperliquid::HyperliquidAdapter;
use roboperp_bot::qualification::{
    cleanup_run, qualify_with_parameters, Clock, QualificationParameters, QualificationScope,
    RunTracker, LEASE_TTL_MS,
};
use secrecy::SecretString;
use telemetry::MongoStore;

#[path = "support/risk_lifecycle.rs"]
mod risk_lifecycle;

struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account, secret) = read_secrets()?;
    let adapter = HyperliquidAdapter::new(account.clone(), SecretString::new(secret), true, "BTC")?
        .with_slippage_bps(100.0)?;
    let uri = std::env::var("MONGODB_URI")
        .unwrap_or_else(|_| "mongodb://127.0.0.1:27017/roboperp_risk_test".to_string());
    let store = MongoStore::connect(&uri).await?;
    store.install_account_reservation_ttl().await?;
    if let Some(scenario) = std::env::args().nth(1) {
        return risk_lifecycle::run(&scenario, &adapter, &store, &account).await;
    }
    let bot = "roboperp-testnet-risk";
    let owner = format!("qualification-{}", std::process::id());
    let scope = QualificationScope {
        audit: None,
        bot,
        account: &account,
        network: "testnet",
        market: "BTC",
        owner: &owner,
        epoch: 0,
    };
    let lease_id = scope.scope_id();
    let now = SystemClock.now_ms();
    let acquired = store
        .acquire_lease(&lease_id, scope.owner, LEASE_TTL_MS, now)
        .await?;
    let scope = QualificationScope {
        epoch: acquired.epoch,
        ..scope
    };
    let clock = SystemClock;
    let fees = <HyperliquidAdapter as Provider>::fees(&adapter).await?;
    let parameters = QualificationParameters {
        fee_bps: fees.taker.as_f64() * 10_000.0,
        slippage_bps: std::env::var("QUALIFY_SLIPPAGE_BPS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(2.0),
        risk_per_trade: std::env::var("QUALIFY_RISK_PER_TRADE")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0.005),
        max_daily_loss: 0.05,
        entry_quote_band_bps: 100.0,
        review_slippage_bps: std::env::var("QUALIFY_REVIEW_SLIPPAGE_BPS")
            .ok()
            .map(|value| value.parse::<f64>())
            .transpose()?,
        ..QualificationParameters::default()
    };
    let mut tracker = RunTracker::default();
    let outcome = qualify_with_parameters(
        &adapter,
        &store,
        &clock,
        &scope,
        None,
        &mut tracker,
        &parameters,
    )
    .await;
    // Cleanup is scoped to this run and runs while the lease is still held.
    let cleanup = cleanup_run(&adapter, &store, &clock, &scope, &mut tracker).await;
    let release = store
        .release_lease(&lease_id, scope.owner, acquired.epoch, SystemClock.now_ms())
        .await;

    let summary = match (outcome, cleanup, release) {
        (Ok(report), Ok(cleanup), Ok(())) => {
            println!("{report}");
            serde_json::json!({
                "kind": report.kind.as_str(),
                "decision": format!("{:?}", report.decision),
                "approvedBudget": report.approved_budget.map(|value| value.to_string()),
                "entryQuantity": report.entry_quantity.to_string(),
                "entryPrice": report.entry_price.to_string(),
                "riskQuantity": report.risk_quantity.to_string(),
                "remainingQuantity": report.remaining_quantity.to_string(),
                "residualStopCovered": report.residual_stop_covered,
                "protection": report.protection_detail,
                "reviewSlippageBps": parameters.review_slippage_bps.unwrap_or(parameters.slippage_bps),
                "cleanup": {
                    "performed": cleanup.performed,
                    "closedQuantity": cleanup.closed_quantity.to_string(),
                    "remainingPosition": cleanup.remaining_position.to_string(),
                    "remainingOwnedOrders": cleanup.remaining_owned_orders,
                },
            })
        }
        (Err(error), Ok(cleanup), Ok(())) => {
            return Err(format!(
                "risk path failed: {error}; cleanup performed={} closed={}",
                cleanup.performed, cleanup.closed_quantity
            )
            .into())
        }
        (Ok(report), Err(cleanup), Ok(())) => {
            return Err(format!("{report}; cleanup failed: {cleanup}").into())
        }
        (Err(error), Err(cleanup), Ok(())) => {
            return Err(format!("risk path failed: {error}; cleanup failed: {cleanup}").into())
        }
        (_, _, Err(release)) => return Err(format!("lease release failed: {release}").into()),
    };
    let payload = serde_json::json!({
        "state": "report",
        "entriesAllowed": false,
        "asOf": SystemClock.now_ms(),
        "qualification": summary,
    });
    let description = serde_json::to_value(telemetry::bot_description(
        telemetry::Network::Testnet,
        telemetry::OperationContext::Perpetual,
        "BTC",
        telemetry::ExecutionMode::Exchange,
    ))?;
    store
        .publish_bot_state(
            bot,
            "testnet",
            "exchange",
            "BTC",
            &description,
            &payload,
            SystemClock.now_ms(),
        )
        .await?;
    println!("{payload}");
    Ok(())
}

fn read_secrets() -> Result<(String, String), Box<dyn std::error::Error>> {
    let path = std::env::current_dir()?.join("secrets/testnet.key");
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    let mut address = None;
    let mut secret = None;
    for line in text.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            continue;
        };
        match key.trim() {
            "TESTNET_ACCOUNT_ADDRESS" => address = Some(value.trim().to_string()),
            "TESTNET_SECRET" => secret = Some(value.trim().to_string()),
            _ => {}
        }
    }
    let address = address.ok_or("TESTNET_ACCOUNT_ADDRESS missing")?;
    let secret = secret.ok_or("TESTNET_SECRET missing")?;
    Ok((address, secret))
}
