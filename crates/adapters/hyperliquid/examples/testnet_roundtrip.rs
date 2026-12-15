//! Testnet order roundtrip, mirroring `npm run testnet:roundtrip -- --confirm`.
//!
//! Places one minimum-size protected IOC entry, reads the fills, verifies the
//! position, installs stop/target protection, then closes reduce-only and
//! verifies the account is flat. Run only on testnet.
//!
//! ```text
//! cargo run -p hyperliquid --example testnet_roundtrip
//! ```

use secrecy::SecretString;

use domain::model::{ClientOrderId, Direction, Symbol};
use domain::Decimal;
use exchange_port::ExecutionClient;
use hyperliquid::HyperliquidAdapter;

const PROBE_NOTIONAL_USD: f64 = 12.0;
const STOP_DISTANCE: f64 = 0.005;
const TARGET_DISTANCE: f64 = 0.005;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account_address, secret) = read_secrets()?;
    let adapter =
        HyperliquidAdapter::new(account_address, secret, true, "BTC")?.with_slippage_bps(100.0)?;
    let symbol = Symbol::from("BTC");

    let outcome = roundtrip(&adapter, &symbol).await;
    let cleanup = cleanup(&adapter, &symbol).await;

    match (outcome, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(format!("roundtrip failed: {error}; cleanup also failed: {cleanup}").into())
        }
    }
}

async fn roundtrip(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<(), Box<dyn std::error::Error>> {
    let symbol = symbol.clone();
    let trade_id = format!("probe:{}", now_ms());
    let cloid = |suffix: &str| hyperliquid::client_order_id(&format!("{trade_id}:{suffix}"));

    let quote = adapter.top_of_book(2.0).await?;
    let ask = quote.ask.as_f64();
    let bid = quote.bid.as_f64();
    println!("quote bid={bid} ask={ask}");

    // Close any leftover position from a prior run.
    let existing = adapter.position_size(&symbol).await?;
    if existing.as_f64() != 0.0 {
        let close_dir = if existing.as_f64() > 0.0 {
            Direction::Short
        } else {
            Direction::Long
        };
        adapter
            .execute_ioc(
                &symbol,
                close_dir,
                &quote,
                Decimal::try_from(existing.as_f64().abs()).unwrap_or_default(),
                true,
                ClientOrderId::new(cloid("pre-cleanup")),
            )
            .await?;
        println!("closed leftover position {existing}");
    }

    let size_decimals = adapter.prepare_market(&symbol, Decimal::from(1)).await?;
    let step = 10f64.powi(-(size_decimals as i32));
    let quantity = (PROBE_NOTIONAL_USD / ask / step).ceil() * step;
    println!("size_decimals={size_decimals} quantity={quantity}");

    let entry_cloid = ClientOrderId::new(cloid("entry"));
    let entry = adapter
        .execute_ioc(
            &symbol,
            Direction::Long,
            &quote,
            Decimal::try_from(quantity).unwrap_or_default(),
            false,
            entry_cloid.clone(),
        )
        .await?;
    println!(
        "entry order={} price={} quantity={}",
        entry.order_id, entry.price, entry.quantity
    );

    let fills = read_order_fills(adapter, entry.order_id, entry_cloid.clone()).await?;
    println!(
        "fills price={} quantity={} fee={}",
        fills.price, fills.quantity, fills.fee
    );

    let position = adapter.position_size(&symbol).await?;
    println!("position size={position}");
    if (position.as_f64() - entry.quantity.as_f64()).abs() > step / 2.0 {
        return Err(format!(
            "exchange position {position} does not match filled quantity {}",
            entry.quantity
        )
        .into());
    }

    let stop = entry.price.as_f64() * (1.0 - STOP_DISTANCE);
    let target = entry.price.as_f64() * (1.0 + TARGET_DISTANCE);
    let protection = adapter
        .place_protection(
            &symbol,
            Direction::Long,
            entry.quantity,
            Decimal::try_from(stop).unwrap_or_default(),
            Decimal::try_from(target).unwrap_or_default(),
            size_decimals,
            &trade_id,
            None,
        )
        .await?;
    println!("protection ids={:?}", protection.client_order_ids);

    // Cleanup: close reduce-only and cancel the protection.
    let remaining = adapter.position_size(&symbol).await?;
    if remaining.as_f64() > 0.0 {
        let exit_quote = adapter.top_of_book(2.0).await?;
        let exit_cloid = ClientOrderId::new(cloid("exit"));
        let close = adapter
            .execute_ioc(
                &symbol,
                Direction::Short,
                &exit_quote,
                remaining,
                true,
                exit_cloid,
            )
            .await?;
        println!(
            "cleanup close order={} price={} quantity={}",
            close.order_id, close.price, close.quantity
        );
    }

    let _ = adapter
        .cancel_by_client_order_ids(&symbol, &protection.client_order_ids)
        .await;

    let flat = adapter.position_size(&symbol).await?;
    println!("final position size={flat}");
    if flat.as_f64() != 0.0 {
        return Err(format!("account is not flat after cleanup: {flat}").into());
    }
    println!("success: testnet roundtrip complete, account flat");
    Ok(())
}

async fn cleanup(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<(), Box<dyn std::error::Error>> {
    adapter.cancel_all_orders(Some(symbol)).await?;
    let position = adapter.position_size(symbol).await?;
    if position != Decimal::ZERO {
        let quote = adapter.top_of_book(500.0).await?;
        let direction = if position > Decimal::ZERO {
            Direction::Short
        } else {
            Direction::Long
        };
        let cloid = ClientOrderId::new(hyperliquid::client_order_id(&format!(
            "cleanup:{}",
            now_ms()
        )));
        adapter
            .execute_ioc(symbol, direction, &quote, position.abs(), true, cloid)
            .await?;
    }
    let remaining = adapter.position_size(symbol).await?;
    let open = adapter.open_orders(symbol).await?;
    if remaining != Decimal::ZERO || !open.is_empty() {
        return Err(format!(
            "testnet cleanup left position={remaining} open_orders={}",
            open.len()
        )
        .into());
    }
    println!("cleanup: account flat and no open orders");
    Ok(())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Read fills with a bounded retry: the venue indexes fills asynchronously.
async fn read_order_fills(
    adapter: &HyperliquidAdapter,
    order_id: u64,
    client_order_id: ClientOrderId,
) -> Result<domain::model::FillTotals, Box<dyn std::error::Error>> {
    let mut last: Option<exchange_port::ExchangeError> = None;
    let start = domain::model::Timestamp(now_ms() - 120_000);
    for _ in 0..10 {
        match adapter
            .order_fills(order_id, client_order_id.clone(), start)
            .await
        {
            Ok(fills) => return Ok(fills),
            Err(error) => last = Some(error),
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    Err(last
        .map(|error| error.to_string())
        .unwrap_or_else(|| "fills unavailable".to_string())
        .into())
}

fn read_secrets() -> Result<(String, SecretString), Box<dyn std::error::Error>> {
    let path = std::env::current_dir()?.join("secrets/testnet.key");
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    let mut address = None;
    let mut secret = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .ok_or_else(|| "secrets file must use KEY=value lines".to_string())?;
        match key.trim() {
            "TESTNET_ACCOUNT_ADDRESS" => address = Some(value.trim().to_string()),
            "TESTNET_SECRET" => secret = Some(SecretString::new(value.trim().to_string())),
            _ => {}
        }
    }
    let address =
        address.ok_or_else(|| "TESTNET_ACCOUNT_ADDRESS missing from secrets file".to_string())?;
    let secret = secret.ok_or_else(|| "TESTNET_SECRET missing from secrets file".to_string())?;
    Ok((address, secret))
}
