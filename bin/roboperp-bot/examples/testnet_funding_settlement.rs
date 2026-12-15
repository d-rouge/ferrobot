//! Testnet qualification of an actual hourly funding settlement while a
//! protected position is open.
//!
//! Opens a tiny protected BTC position, keeps the lease renewed across the
//! next hourly settlement boundary, reads the venue funding history for the
//! settled payment, then cleans up only this run's exposure/orders.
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
use safety::{OwnershipLease, RuntimeState};
use secrecy::SecretString;
use telemetry::MongoStore;

const BOT: &str = "roboperp-testnet-funding";
const LEASE_TTL_MS: i64 = 2_400_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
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

async fn open_orders(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<Vec<domain::model::OpenOrderSnapshot>, ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::open_orders(adapter, symbol).await
}

async fn position_size(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<Decimal, ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::position_size(adapter, symbol).await
}

async fn cancel_ids(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    ids: &[ClientOrderId],
) -> Result<(), ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::cancel_by_client_order_ids(adapter, symbol, ids).await
}

#[allow(clippy::too_many_arguments)]
async fn place_protection(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    quantity: Decimal,
    stop: Decimal,
    target: Decimal,
    size_decimals: u8,
    trade_id: &str,
    stop_id: ClientOrderId,
    target_id: ClientOrderId,
) -> Result<(), String> {
    <HyperliquidAdapter as ExecutionClient>::place_protection_orders(
        adapter,
        symbol,
        Direction::Long,
        quantity,
        ProtectionRequest {
            stop: ProtectionLeg {
                price: stop,
                client_order_id: Some(stop_id),
            },
            target: Some(ProtectionLeg {
                price: target,
                client_order_id: Some(target_id),
            }),
        },
        size_decimals,
        trade_id,
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

struct Cleanup {
    closed_quantity: Decimal,
    remaining_position: Decimal,
    remaining_owned_orders: usize,
}

async fn cleanup(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    protection_ids: &[ClientOrderId],
    safety: &RuntimeState,
    owner: &str,
    epoch: u64,
) -> Result<Cleanup, String> {
    safety
        .authorize_action(owner, epoch, now_ms())
        .map_err(|error| format!("cleanup lease auth failed: {error}"))?;
    if !protection_ids.is_empty() {
        cancel_ids(adapter, symbol, protection_ids)
            .await
            .map_err(|error| format!("cleanup cancel failed: {error}"))?;
    }
    let position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("cleanup position failed: {error}"))?;
    let mut closed_quantity = Decimal::ZERO;
    if position != Decimal::ZERO {
        let (quote, _) = adapter
            .top_of_book_quote(500.0)
            .await
            .map_err(|error| format!("cleanup quote failed: {error}"))?;
        let side = if position > Decimal::ZERO {
            Direction::Short
        } else {
            Direction::Long
        };
        safety
            .authorize_action(owner, epoch, now_ms())
            .map_err(|error| format!("cleanup close lease auth failed: {error}"))?;
        let cloid = ClientOrderId::new(hyperliquid::client_order_id(&format!(
            "funding-cleanup:{owner}:{}",
            now_ms()
        )));
        adapter
            .execute_ioc(symbol, side, &quote, position.abs(), true, cloid.clone())
            .await
            .map_err(|error| format!("cleanup close failed: {error}"))?;
        closed_quantity = resolve_fill(adapter, &cloid).await?.quantity;
    }
    let remaining_position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("final position failed: {error}"))?;
    let remaining_orders = open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("final orders failed: {error}"))?;
    let remaining_owned_orders = remaining_orders
        .iter()
        .filter(|order| protection_ids.contains(&order.client_order_id))
        .count();
    if remaining_position != Decimal::ZERO || remaining_owned_orders > 0 {
        return Err(format!(
            "unresolved cleanup position={remaining_position} owned_orders={remaining_owned_orders}"
        ));
    }
    Ok(Cleanup {
        closed_quantity,
        remaining_position,
        remaining_owned_orders,
    })
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account, secret) = read_secrets()?;
    let adapter = HyperliquidAdapter::new(account.clone(), SecretString::new(secret), true, "BTC")?
        .with_slippage_bps(100.0)?;
    let symbol = Symbol::from("BTC");
    let uri = std::env::var("MONGODB_URI")
        .unwrap_or_else(|_| "mongodb://127.0.0.1:27017/roboperp_risk_test".to_string());
    let store = MongoStore::connect(&uri).await?;
    let owner = format!("funding-{}", std::process::id());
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
    let mut protection_ids: Vec<ClientOrderId> = Vec::new();
    let mut preflight_verified = false;
    let outcome = run_body(
        &adapter,
        &symbol,
        &store,
        &scope_id,
        &owner,
        acquired.epoch,
        &mut safety,
        &mut protection_ids,
        &mut preflight_verified,
    )
    .await;
    let cleanup_result = if preflight_verified {
        cleanup(
            &adapter,
            &symbol,
            &protection_ids,
            &safety,
            &owner,
            acquired.epoch,
        )
        .await
    } else {
        Ok(Cleanup {
            closed_quantity: Decimal::ZERO,
            remaining_position: Decimal::ZERO,
            remaining_owned_orders: 0,
        })
    };
    let _ = store
        .release_lease(&scope_id, &owner, acquired.epoch, now_ms())
        .await;
    match (outcome, cleanup_result) {
        (Ok(report), Ok(cleanup)) => {
            let payload = serde_json::json!({
                "state": "report",
                "entriesAllowed": false,
                "asOf": now_ms(),
                "qualification": {
                    "kind": "verified_testnet",
                    "scenario": "funding_settlement_open_position",
                    "entryQuantity": report.entry_quantity.to_string(),
                    "entryPrice": report.entry_price.to_string(),
                    "settlementBoundary": report.boundary_ms,
                    "fundingPayments": report.payments.iter().map(|(time, amount)| {
                        serde_json::json!({"chargeTime": time, "amount": amount.to_string()})
                    }).collect::<Vec<_>>(),
                    "totalFundingAmount": report.total_amount.to_string(),
                    "positionStillOpen": report.position_still_open.to_string(),
                    "cleanup": {
                        "performed": true,
                        "closedQuantity": cleanup.closed_quantity.to_string(),
                        "remainingPosition": cleanup.remaining_position.to_string(),
                        "remainingOwnedOrders": cleanup.remaining_owned_orders,
                    }
                }
            });
            store.publish_runtime_state(BOT, &payload, now_ms()).await?;
            println!(
                "verified_testnet funding settlement complete: boundary={} payments={} total_amount={} position_open={} cleanup_closed={} remaining={}",
                report.boundary_ms,
                report.payments.len(),
                report.total_amount,
                report.position_still_open,
                cleanup.closed_quantity,
                cleanup.remaining_position
            );
            println!("{payload}");
            Ok(())
        }
        (Err(error), Ok(_)) => Err(format!("funding settlement path failed: {error}").into()),
        (Ok(_), Err(error)) => Err(format!("cleanup failed: {error}").into()),
        (Err(error), Err(cleanup)) => {
            Err(format!("funding failed: {error}; cleanup failed: {cleanup}").into())
        }
    }
}

struct FundingReport {
    entry_quantity: Decimal,
    entry_price: Decimal,
    boundary_ms: i64,
    payments: Vec<(i64, Decimal)>,
    total_amount: Decimal,
    position_still_open: Decimal,
}

#[allow(clippy::too_many_arguments)]
async fn run_body(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    store: &MongoStore,
    scope_id: &str,
    owner: &str,
    epoch: u64,
    safety: &mut RuntimeState,
    protection_ids: &mut Vec<ClientOrderId>,
    preflight_verified: &mut bool,
) -> Result<FundingReport, String> {
    let position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("preflight position failed: {error}"))?;
    let orders = open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("preflight orders failed: {error}"))?;
    if position != Decimal::ZERO || !orders.is_empty() {
        return Err(
            "testnet BTC already has a position or open orders; aborting before writes".into(),
        );
    }
    *preflight_verified = true;
    let (quote, quote_ts) = adapter
        .top_of_book_quote(100.0)
        .await
        .map_err(|error| format!("quote failed: {error}"))?;
    let size_decimals = adapter
        .prepare_market(symbol, Decimal::ONE)
        .await
        .map_err(|error| format!("prepare market failed: {error}"))?;
    let instrument = adapter
        .get_instrument_info(symbol)
        .await
        .map_err(|error| format!("instrument failed: {error}"))?;
    let available = adapter
        .available_usd()
        .await
        .map_err(|error| format!("available failed: {error}"))?;
    let min_qty = instrument
        .min_order_value_usd
        .checked_div(quote.ask)
        .ok_or("invalid min qty")?;
    let desired = quantize_quantity(Decimal::new(5, 4).max(min_qty).as_f64(), size_decimals)
        .map_err(|error| error.0)
        .and_then(|qty| Decimal::try_from(qty).map_err(|_| "invalid qty".to_string()))?;
    if desired <= Decimal::ZERO
        || desired.checked_mul(quote.ask).is_none_or(|notional| {
            notional < instrument.min_order_value_usd || notional > available
        })
    {
        return Err("unusable testnet quantity/margin".into());
    }
    let run_tag = now_ms();
    let trade_id = format!("funding-qualification:{run_tag}");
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
        .map_err(|error| format!("entry failed: {error}"))?;
    let entry = resolve_fill(adapter, &entry_cloid).await?;
    let entry_price = if entry.price > Decimal::ZERO {
        entry.price
    } else {
        entry_fill.price
    };
    let quantity = entry.quantity.max(entry_fill.quantity);
    let stop = entry_price
        .checked_mul(Decimal::new(95, 2))
        .ok_or("stop overflow")?;
    let target = entry_price
        .checked_mul(Decimal::new(110, 2))
        .ok_or("target overflow")?;
    let stop_id = cloid("stop");
    let target_id = cloid("target");
    protection_ids.push(stop_id.clone());
    protection_ids.push(target_id.clone());
    safety
        .authorize_action(owner, epoch, now_ms())
        .map_err(|error| format!("protect lease auth failed: {error}"))?;
    place_protection(
        adapter,
        symbol,
        quantity,
        stop,
        target,
        size_decimals,
        &trade_id,
        stop_id,
        target_id,
    )
    .await?;
    let open = open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("orders failed: {error}"))?;
    let stop_id = protection_ids
        .first()
        .cloned()
        .ok_or("missing tracked stop id")?;
    if !open
        .iter()
        .any(|order| order.client_order_id == stop_id && order.reduce_only)
    {
        return Err("initial stop not verified".into());
    }
    let start_ts = i64::try_from(quote_ts.0).unwrap_or(run_tag);
    let calendar_base = now_ms();
    let boundary_ms = (calendar_base / 3_600_000 + 1) * 3_600_000;
    let wait_until = boundary_ms + 75_000;
    eprintln!(
        "waiting for hourly funding settlement at {boundary_ms} (now {})",
        now_ms()
    );
    while now_ms() < wait_until {
        let now = now_ms();
        let remaining = wait_until.saturating_sub(now);
        let sleep = remaining.clamp(1, 30_000) as u64;
        tokio::time::sleep(Duration::from_millis(sleep)).await;
        let renewed_at = now_ms();
        let renewed = store
            .renew_lease(scope_id, owner, epoch, LEASE_TTL_MS, renewed_at)
            .await;
        if !matches!(renewed, Ok(true)) {
            return Err("lost the ownership lease while waiting for funding".into());
        }
        if let Some(lease) = safety.lease.as_mut() {
            lease.expires_at_ms = renewed_at + LEASE_TTL_MS;
        }
        let _ = safety.record_heartbeat(renewed_at);
        eprintln!("funding wait: {}s remaining", remaining / 1000);
    }
    let end = now_ms();
    let payments = adapter
        .funding_charges(
            symbol,
            Timestamp(start_ts.max(0) as u64),
            Timestamp(end.max(0) as u64),
        )
        .await
        .map_err(|error| format!("funding history lookup failed: {error}"))?;
    let mut total_amount = Decimal::ZERO;
    let mut rows = Vec::new();
    for payment in &payments {
        let charge_time = i64::try_from(payment.charge_time.0).unwrap_or(0);
        if charge_time >= start_ts && charge_time <= end {
            total_amount = total_amount
                .checked_add(payment.amount)
                .ok_or("funding amount overflow")?;
            rows.push((charge_time, payment.amount));
        }
    }
    if rows.is_empty() {
        return Err("no funding settlement recorded across the hourly boundary".into());
    }
    let position_still_open = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("position check failed: {error}"))?;
    if position_still_open == Decimal::ZERO {
        return Err("position closed before funding settlement verification".into());
    }
    Ok(FundingReport {
        entry_quantity: quantity,
        entry_price,
        boundary_ms,
        payments: rows,
        total_amount,
        position_still_open,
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
