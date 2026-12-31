//! Testnet qualification of a real protective stop or target trigger/fill.
//!
//! Select the leg with `PROTECTIVE_LEG=stop` (default) or `target`. Opens a
//! tiny protected BTC position with the selected trigger close to the current
//! mark so normal testnet price movement triggers it, waits for the
//! authoritative protective fill, verifies the venue position and cleans up
//! only this run's identifiers/exposure.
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
use telemetry::PgStore;

const BOT: &str = "roboperp-testnet-protective";
const LEASE_TTL_MS: i64 = 420_000;
const WAIT_TIMEOUT_MS: i64 = 300_000;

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
            "protective-cleanup:{owner}:{}",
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

struct ProtectiveReport {
    leg: String,
    entry_quantity: Decimal,
    entry_price: Decimal,
    trigger_price: Decimal,
    fill_order_id: u64,
    fill_time_ms: i64,
    fill_price: Decimal,
    fill_size: Decimal,
    fill_fee: Decimal,
    fill_closed_pnl: Decimal,
    position_after: Decimal,
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let leg = std::env::var("PROTECTIVE_LEG").unwrap_or_else(|_| "stop".to_string());
    if leg != "stop" && leg != "target" {
        return Err("PROTECTIVE_LEG must be `stop` or `target`".into());
    }
    let (account, secret) = read_secrets()?;
    let adapter = HyperliquidAdapter::new(account.clone(), SecretString::new(secret), true, "BTC")?
        .with_slippage_bps(100.0)?;
    let symbol = Symbol::from("BTC");
    let uri = std::env::var("ROBOPER_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://127.0.0.1:5432/roboperp_risk_test".to_string());
    let store = PgStore::connect(&uri).await?;
    let owner = format!("protective-{}-{leg}", std::process::id());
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
        &owner,
        acquired.epoch,
        &leg,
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
                    "scenario": format!("protective_{leg}_trigger_fill"),
                    "leg": report.leg,
                    "entryQuantity": report.entry_quantity.to_string(),
                    "entryPrice": report.entry_price.to_string(),
                    "configuredTrigger": report.trigger_price.to_string(),
                    "fillOrderId": report.fill_order_id,
                    "fillTime": report.fill_time_ms,
                    "fillPrice": report.fill_price.to_string(),
                    "fillSize": report.fill_size.to_string(),
                    "fillFee": report.fill_fee.to_string(),
                    "fillClosedPnl": report.fill_closed_pnl.to_string(),
                    "positionAfterFill": report.position_after.to_string(),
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
                "verified_testnet protective {leg} fill complete: order={} trigger={} fill_price={} size={} fee={} pnl={} position_after={} cleanup_remaining={}",
                report.fill_order_id,
                report.trigger_price,
                report.fill_price,
                report.fill_size,
                report.fill_fee,
                report.fill_closed_pnl,
                report.position_after,
                cleanup.remaining_position
            );
            println!("{payload}");
            Ok(())
        }
        (Err(error), Ok(_)) => Err(format!("protective fill path failed: {error}").into()),
        (Ok(_), Err(error)) => Err(format!("cleanup failed: {error}").into()),
        (Err(error), Err(cleanup)) => {
            Err(format!("protective failed: {error}; cleanup failed: {cleanup}").into())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_body(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    owner: &str,
    epoch: u64,
    leg: &str,
    safety: &mut RuntimeState,
    protection_ids: &mut Vec<ClientOrderId>,
    preflight_verified: &mut bool,
) -> Result<ProtectiveReport, String> {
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
    let desired = quantize_quantity(Decimal::new(1, 3).max(min_qty).as_f64(), size_decimals)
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
    let trade_id = format!("protective-{leg}-qualification:{run_tag}");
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
    let mid = quote
        .bid
        .checked_add(quote.ask)
        .and_then(|sum| sum.checked_div(Decimal::from(2)))
        .ok_or("invalid mid")?;
    let spread = quote.ask.checked_sub(quote.bid).ok_or("invalid spread")?;
    let offset = Decimal::from(5).max(
        spread
            .checked_mul(Decimal::new(2, 1))
            .ok_or("offset overflow")?,
    );
    let (stop, target, selected_trigger) = if leg == "stop" {
        let stop = mid.checked_sub(offset).ok_or("stop overflow")?;
        let target = entry_price
            .checked_mul(Decimal::new(105, 2))
            .ok_or("target overflow")?;
        (stop, target, stop)
    } else {
        let stop = entry_price
            .checked_mul(Decimal::new(95, 2))
            .ok_or("stop overflow")?;
        let above_mark = mid.checked_add(offset).ok_or("target overflow")?;
        let above_entry = entry_price.checked_add(offset).ok_or("target overflow")?;
        let target = above_mark.max(above_entry);
        (stop, target, target)
    };
    if stop <= Decimal::ZERO || target <= stop {
        return Err("invalid protective levels".into());
    }
    let stop_id = cloid("stop");
    let target_id = cloid("target");
    protection_ids.push(stop_id.clone());
    protection_ids.push(target_id.clone());
    safety
        .authorize_action(owner, epoch, now_ms())
        .map_err(|error| format!("protect lease auth failed: {error}"))?;
    <HyperliquidAdapter as ExecutionClient>::place_protection_orders(
        adapter,
        symbol,
        Direction::Long,
        quantity,
        ProtectionRequest {
            stop: ProtectionLeg {
                price: stop,
                client_order_id: Some(stop_id.clone()),
            },
            target: Some(ProtectionLeg {
                price: target,
                client_order_id: Some(target_id.clone()),
            }),
        },
        size_decimals,
        &trade_id,
    )
    .await
    .map_err(|error| format!("protection failed: {error}"))?;
    let wait_start = Timestamp(quote_ts.0.min(now_ms().max(0) as u64));
    let deadline = now_ms() + WAIT_TIMEOUT_MS;
    let cloids = [stop_id.clone(), target_id.clone()];
    eprintln!("waiting for protective {leg} trigger at {selected_trigger} (entry {entry_price})");
    let mut found = None;
    while now_ms() < deadline {
        let fills = adapter
            .protective_fills(symbol, wait_start, &cloids)
            .await
            .map_err(|error| format!("protective fill lookup failed: {error}"))?;
        if let Some(fill) = fills.into_iter().next() {
            found = Some(fill);
            break;
        }
        tokio::time::sleep(Duration::from_millis(1_000)).await;
    }
    let fill = found.ok_or("protective trigger did not fill before timeout")?;
    let position_after = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("post-fill position failed: {error}"))?;
    Ok(ProtectiveReport {
        leg: leg.to_string(),
        entry_quantity: quantity,
        entry_price,
        trigger_price: selected_trigger,
        fill_order_id: fill.order_id,
        fill_time_ms: i64::try_from(fill.time.0).unwrap_or(0),
        fill_price: fill.price,
        fill_size: fill.size,
        fill_fee: fill.fee,
        fill_closed_pnl: fill.closed_pnl,
        position_after,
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
