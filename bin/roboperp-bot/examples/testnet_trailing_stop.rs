//! Testnet qualification of the optional trailing-stop / break-even policy
//! with exchange-verified stop modification.
//!
//! Reads `secrets/testnet.key`, acquires a scoped lease in local PostgreSQL,
//! opens a tiny protected BTC position, tightens the stop via the trailing /
//! break-even policy, verifies the replacement stop is resting at the venue,
//! cleans up only this run's identifiers/exposure and reports the outcome.
//!
//! Testnet only. Never prints the private key.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use domain::model::{
    ClientOrderId, Direction, ProtectionLeg, ProtectionRequest, Symbol, Timestamp,
};
use domain::quantity::quantize_quantity;
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient};
use hyperliquid::HyperliquidAdapter;
use roboperp_bot::protection_policy::{
    modify_protective_stop, tightened_stop, ProtectionVenue, StopModificationRequest,
    TrailingBreakEvenConfig,
};
use safety::{OwnershipLease, RuntimeState};
use secrecy::SecretString;
use telemetry::PgStore;

const BOT: &str = "roboperp-testnet-trailing";
const LEASE_TTL_MS: i64 = 120_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

async fn venue_open_orders(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<Vec<domain::model::OpenOrderSnapshot>, ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::open_orders(adapter, symbol).await
}

async fn venue_position_size(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<Decimal, ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::position_size(adapter, symbol).await
}

async fn venue_cancel_ids(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    ids: &[ClientOrderId],
) -> Result<(), ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::cancel_by_client_order_ids(adapter, symbol, ids).await
}

async fn venue_place_protection(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    direction: Direction,
    quantity: Decimal,
    request: ProtectionRequest,
    size_decimals: u8,
    trade_id: &str,
) -> Result<domain::model::ProtectionOrderIds, exchange_port::WriteError> {
    <HyperliquidAdapter as ExecutionClient>::place_protection_orders(
        adapter,
        symbol,
        direction,
        quantity,
        request,
        size_decimals,
        trade_id,
    )
    .await
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

#[derive(Debug, Default)]
struct CleanupSummary {
    cancelled: usize,
    closed_quantity: Decimal,
    remaining_position: Decimal,
    remaining_owned_orders: usize,
}

async fn resolve_fill(
    adapter: &HyperliquidAdapter,
    cloid: &ClientOrderId,
) -> Result<domain::model::ClientOrderFill, String> {
    for _ in 0..20 {
        match adapter.find_order_fills(cloid.clone(), Timestamp(0)).await {
            Ok(Some(fill)) => return Ok(fill),
            Ok(None) => {}
            Err(error) => return Err(format!("fill lookup failed: {error}")),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err("fills were not indexed for client order id".into())
}

async fn cleanup_run(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    protection_cloids: &[ClientOrderId],
    safety: &RuntimeState,
    owner: &str,
    epoch: u64,
) -> Result<CleanupSummary, String> {
    let now = now_ms();
    safety
        .authorize_action(owner, epoch, now)
        .map_err(|error| format!("cleanup lease authorization failed: {error}"))?;
    let mut summary = CleanupSummary::default();
    if !protection_cloids.is_empty() {
        let before = venue_open_orders(adapter, symbol)
            .await
            .map_err(|error| format!("cleanup order lookup failed: {error}"))?;
        summary.cancelled = before
            .iter()
            .filter(|order| protection_cloids.contains(&order.client_order_id))
            .count();
        venue_cancel_ids(adapter, symbol, protection_cloids)
            .await
            .map_err(|error| format!("cleanup cancel failed: {error}"))?;
    }
    let position = venue_position_size(adapter, symbol)
        .await
        .map_err(|error| format!("cleanup position lookup failed: {error}"))?;
    if position != Decimal::ZERO {
        let (quote, _) = adapter
            .top_of_book_quote(500.0)
            .await
            .map_err(|error| format!("cleanup quote failed: {error}"))?;
        let direction = if position > Decimal::ZERO {
            Direction::Short
        } else {
            Direction::Long
        };
        let cleanup_cloid = ClientOrderId::new(hyperliquid::client_order_id(&format!(
            "trailing-cleanup:{owner}:{now}"
        )));
        safety
            .authorize_action(owner, epoch, now_ms())
            .map_err(|error| format!("cleanup close lease authorization failed: {error}"))?;
        adapter
            .execute_ioc(
                symbol,
                direction,
                &quote,
                position.abs(),
                true,
                cleanup_cloid.clone(),
            )
            .await
            .map_err(|error| format!("cleanup close residual failed: {error}"))?;
        let fill = resolve_fill(adapter, &cleanup_cloid).await?;
        summary.closed_quantity = fill.quantity;
    }
    let remaining_position = venue_position_size(adapter, symbol)
        .await
        .map_err(|error| format!("final cleanup position failed: {error}"))?;
    let remaining_orders = venue_open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("final cleanup orders failed: {error}"))?;
    summary.remaining_owned_orders = remaining_orders
        .iter()
        .filter(|order| protection_cloids.contains(&order.client_order_id))
        .count();
    summary.remaining_position = remaining_position;
    if remaining_position != Decimal::ZERO || summary.remaining_owned_orders > 0 {
        return Err(format!(
            "unresolved exposure after cleanup: position={remaining_position}, owned_orders={}",
            summary.remaining_owned_orders
        ));
    }
    Ok(summary)
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account, secret) = read_secrets()?;
    let adapter = HyperliquidAdapter::new(account.clone(), SecretString::new(secret), true, "BTC")?
        .with_slippage_bps(100.0)?;
    let symbol = Symbol::from("BTC");
    let uri = std::env::var("ROBOPER_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://127.0.0.1:5432/roboperp_risk_test".to_string());
    let store = PgStore::connect(&uri).await?;
    let owner = format!("trailing-{}", std::process::id());
    let scope_id = format!("{BOT}:testnet:BTC:exchange:{account}");
    let started = now_ms();
    let acquired = store
        .acquire_lease(&scope_id, &owner, LEASE_TTL_MS, started)
        .await?;
    let mut safety = RuntimeState::default();
    safety.record_heartbeat(started)?;
    safety.set_lease(OwnershipLease {
        owner: owner.clone(),
        fencing_epoch: acquired.epoch,
        expires_at_ms: started + LEASE_TTL_MS,
    });
    store
        .save_safety_state(&scope_id, &serde_json::to_value(&safety)?, started)
        .await?;
    let mut protection_cloids: Vec<ClientOrderId> = Vec::new();
    let mut preflight_verified = false;
    let outcome = run_body(
        &adapter,
        &symbol,
        &account,
        &store,
        &scope_id,
        &mut safety,
        &owner,
        acquired.epoch,
        &mut protection_cloids,
        &mut preflight_verified,
    )
    .await;
    let cleanup = if preflight_verified {
        cleanup_run(
            &adapter,
            &symbol,
            &protection_cloids,
            &safety,
            &owner,
            acquired.epoch,
        )
        .await
    } else {
        Ok(CleanupSummary::default())
    };
    // Provide a fresh lease for cleanup authorization by extending before the
    // check above; the test duration is far below the TTL.
    let release = store
        .release_lease(&scope_id, &owner, acquired.epoch, now_ms())
        .await;
    match (outcome, cleanup, release) {
        (Ok(report), Ok(cleanup), Ok(())) => {
            let summary = serde_json::json!({
                "state": "report",
                "entriesAllowed": false,
                "asOf": now_ms(),
                "qualification": {
                    "kind": "verified_testnet",
                    "scenario": "trailing_stop_exchange_verified_modification",
                    "entryQuantity": report.entry_quantity.to_string(),
                    "entryPrice": report.entry_price.to_string(),
                    "oldStop": report.old_stop,
                    "newStopRequested": report.new_stop_requested.to_string(),
                    "newStopVerifiedTrigger": report.new_stop_verified.to_string(),
                    "modificationVerified": true,
                    "cleanup": {
                        "performed": true,
                        "cancelledOrders": cleanup.cancelled,
                        "closedQuantity": cleanup.closed_quantity.to_string(),
                        "remainingPosition": cleanup.remaining_position.to_string(),
                        "remainingOwnedOrders": cleanup.remaining_owned_orders,
                    },
                }
            });
            store.publish_runtime_state(BOT, &summary, now_ms()).await?;
            println!(
                "verified_testnet trailing stop complete: entry_qty={} entry_price={} old_stop={} new_stop={} verified_trigger={} cleanup_closed={} remaining={}",
                report.entry_quantity,
                report.entry_price,
                report.old_stop,
                report.new_stop_requested,
                report.new_stop_verified,
                cleanup.closed_quantity,
                cleanup.remaining_position
            );
            println!("{summary}");
            Ok(())
        }
        (Err(error), Ok(cleanup), _) => Err(format!(
            "trailing stop path failed: {error}; cleanup closed={} remaining={} owned_orders={}",
            cleanup.closed_quantity, cleanup.remaining_position, cleanup.remaining_owned_orders
        )
        .into()),
        (Ok(report), Err(cleanup), _) => Err(format!(
            "trailing stop complete (new_stop={}) but cleanup failed: {cleanup}",
            report.new_stop_verified
        )
        .into()),
        (Err(error), Err(cleanup), _) => {
            Err(format!("trailing stop failed: {error}; cleanup failed: {cleanup}").into())
        }
        (_, _, Err(release)) => Err(format!("lease release failed: {release}").into()),
    }
}

struct TrailingReport {
    entry_quantity: Decimal,
    entry_price: Decimal,
    old_stop: String,
    new_stop_requested: Decimal,
    new_stop_verified: Decimal,
}

#[allow(clippy::too_many_arguments)]
async fn run_body(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    account: &str,
    store: &PgStore,
    scope_id: &str,
    safety: &mut RuntimeState,
    owner: &str,
    epoch: u64,
    protection_cloids: &mut Vec<ClientOrderId>,
    preflight_verified: &mut bool,
) -> Result<TrailingReport, String> {
    let _ = account;
    // Verified preflight: never mutate a non-flat market.
    let position = venue_position_size(adapter, symbol)
        .await
        .map_err(|error| format!("preflight position lookup failed: {error}"))?;
    let orders = venue_open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("preflight order lookup failed: {error}"))?;
    if position != Decimal::ZERO || !orders.is_empty() {
        return Err(
            "testnet BTC already has a position or open orders; aborting before writes".into(),
        );
    }
    *preflight_verified = true;
    let (quote, _) = adapter
        .top_of_book_quote(100.0)
        .await
        .map_err(|error| format!("quote lookup failed: {error}"))?;
    let size_decimals = adapter
        .prepare_market(symbol, Decimal::ONE)
        .await
        .map_err(|error| format!("prepare market failed: {error}"))?;
    let instrument = adapter
        .get_instrument_info(symbol)
        .await
        .map_err(|error| format!("instrument lookup failed: {error}"))?;
    let available = adapter
        .available_usd()
        .await
        .map_err(|error| format!("available margin lookup failed: {error}"))?;
    let min_qty = instrument
        .min_order_value_usd
        .checked_div(quote.ask)
        .ok_or("invalid minimum quantity")?;
    let mut desired = Decimal::new(1, 3).max(min_qty);
    desired = quantize_quantity(desired.as_f64(), size_decimals)
        .map_err(|error| error.0)
        .and_then(|qty| {
            Decimal::try_from(qty).map_err(|_| "invalid quantity precision".to_string())
        })?;
    if desired <= Decimal::ZERO
        || desired
            .checked_mul(quote.ask)
            .is_none_or(|notional| notional < instrument.min_order_value_usd)
    {
        return Err("minimum testnet quantity unavailable".into());
    }
    if desired
        .checked_mul(quote.ask)
        .is_none_or(|notional| notional > available)
    {
        return Err("insufficient testnet margin for trailing-stop scenario".into());
    }
    let run_tag = now_ms();
    let trade_id = format!("trailing-stop-qualification:{run_tag}");
    let cloid = |suffix: &str| {
        ClientOrderId::new(hyperliquid::client_order_id(&format!(
            "{trade_id}:{suffix}:{run_tag}"
        )))
    };
    let entry_cloid = cloid("entry");
    let entry_fill = adapter
        .execute_ioc(
            symbol,
            Direction::Long,
            &quote,
            desired,
            false,
            entry_cloid.clone(),
        )
        .await
        .map_err(|error| format!("entry IOC failed: {error}"))?;
    let entry_totals = resolve_fill(adapter, &entry_cloid).await?;
    let entry_price = if entry_totals.price > Decimal::ZERO {
        entry_totals.price
    } else {
        entry_fill.price
    };
    let quantity = entry_totals.quantity.max(entry_fill.quantity);
    if entry_price <= Decimal::ZERO || quantity <= Decimal::ZERO {
        return Err("entry fill is empty".into());
    }
    let initial_stop = entry_price
        .checked_mul(Decimal::new(992, 3))
        .ok_or("stop overflow")?;
    let target = entry_price
        .checked_mul(Decimal::new(1016, 3))
        .ok_or("target overflow")?;
    let old_stop = cloid("stop-v1");
    let target_cloid = cloid("target");
    protection_cloids.push(old_stop.clone());
    protection_cloids.push(target_cloid.clone());
    safety
        .authorize_action(owner, epoch, now_ms())
        .map_err(|error| format!("protect lease authorization failed: {error}"))?;
    venue_place_protection(
        adapter,
        symbol,
        Direction::Long,
        quantity,
        ProtectionRequest {
            stop: ProtectionLeg {
                price: initial_stop,
                client_order_id: Some(old_stop.clone()),
            },
            target: Some(ProtectionLeg {
                price: target,
                client_order_id: Some(target_cloid.clone()),
            }),
        },
        size_decimals,
        &trade_id,
    )
    .await
    .map_err(|error| format!("initial protection failed: {error}"))?;
    let current_orders = venue_open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("open orders lookup failed: {error}"))?;
    if !current_orders
        .iter()
        .any(|order| order.client_order_id == old_stop && order.reduce_only && order.is_trigger)
    {
        return Err("initial stop coverage is unverified".into());
    }
    let (current_quote, _) = adapter
        .top_of_book_quote(100.0)
        .await
        .map_err(|error| format!("current quote lookup failed: {error}"))?;
    let favorable_extreme = entry_price.max(current_quote.bid);
    let policy = TrailingBreakEvenConfig {
        break_even_favorable_fraction: 0.001,
        trail_distance_fraction: 0.004,
        min_step_fraction: 0.0005,
    };
    let new_stop_price = tightened_stop(
        Direction::Long,
        entry_price,
        initial_stop,
        favorable_extreme,
        current_quote.bid,
        &policy,
    )
    .map_err(|error| format!("trailing policy rejected: {error}"))?
    .ok_or("trailing policy produced no tightening step")?;
    let new_stop = cloid("stop-v2");
    protection_cloids.push(new_stop.clone());
    let modification = modify_protective_stop(
        adapter as &dyn ProtectionVenue,
        safety,
        &StopModificationRequest {
            symbol,
            direction: Direction::Long,
            quantity,
            size_decimals,
            trade_id: &trade_id,
            old_stop: &old_stop,
            new_stop: &new_stop,
            target: Some(&target_cloid),
            new_stop_price,
            owner,
            fencing_epoch: epoch,
            now_ms: now_ms(),
        },
    )
    .await?;
    let verified_orders = venue_open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("post-modification order lookup failed: {error}"))?;
    if !verified_orders
        .iter()
        .any(|order| order.client_order_id == target_cloid && order.reduce_only && order.is_trigger)
    {
        return Err("target leg missing after stop modification".into());
    }
    let now = now_ms();
    safety
        .record_heartbeat(now)
        .map_err(|error| error.to_string())?;
    store
        .save_safety_state(
            scope_id,
            &serde_json::to_value(&*safety).map_err(|e| e.to_string())?,
            now,
        )
        .await
        .map_err(|error| format!("persist safety state failed: {error}"))?;
    Ok(TrailingReport {
        entry_quantity: quantity,
        entry_price,
        old_stop: old_stop.0.clone(),
        new_stop_requested: new_stop_price,
        new_stop_verified: modification.verified_stop_trigger,
    })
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
