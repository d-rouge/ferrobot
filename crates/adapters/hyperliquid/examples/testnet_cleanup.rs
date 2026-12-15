//! Testnet cleanup: cancel every resting order and flatten any position.
//!
//! Reads the testnet credentials from `secrets/testnet.key`, cancels all open
//! orders for the market, and closes any remaining position with a reduce-only
//! IOC. It never prints the private key. Testnet only.
//!
//! ```text
//! cargo run -p hyperliquid --example testnet_cleanup
//! ```

use domain::model::{ClientOrderId, Direction, Symbol};
use domain::Decimal;
use exchange_port::ExecutionClient;
use hyperliquid::HyperliquidAdapter;
use secrecy::SecretString;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account_address, secret) = read_secrets()?;
    let adapter = HyperliquidAdapter::new(account_address, secret, true, "BTC")?;
    let symbol = Symbol::from("BTC");

    let open = adapter.open_orders(&symbol).await?;
    println!("open orders     : {}", open.len());
    adapter.cancel_all_orders(Some(&symbol)).await?;
    let remaining_orders = adapter.open_orders(&symbol).await?;
    if !remaining_orders.is_empty() {
        return Err(format!(
            "cancellation left {} open orders on {}",
            remaining_orders.len(),
            symbol.market
        )
        .into());
    }

    let position = adapter.position_size(&symbol).await?;
    println!("position size   : {position}");
    if position != Decimal::ZERO {
        let quote = adapter.top_of_book(500.0).await?;
        let direction = if position > Decimal::ZERO {
            Direction::Short
        } else {
            Direction::Long
        };
        let client_order_id = ClientOrderId::new(hyperliquid::client_order_id("testnet-cleanup"));
        let fill = adapter
            .execute_ioc(
                &symbol,
                direction,
                &quote,
                position.abs(),
                true,
                client_order_id,
            )
            .await?;
        println!(
            "cleanup fill    : order={} price={} quantity={}",
            fill.order_id, fill.price, fill.quantity
        );
    }

    let remaining = adapter.position_size(&symbol).await?;
    let remaining_orders = adapter.open_orders(&symbol).await?;
    println!(
        "final state     : position={remaining} open_orders={}",
        remaining_orders.len()
    );
    if remaining != Decimal::ZERO || !remaining_orders.is_empty() {
        return Err(format!(
            "testnet account is not flat and clean: position={remaining}, open_orders={}",
            remaining_orders.len()
        )
        .into());
    }
    println!("success: testnet account flat with no open orders");
    Ok(())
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
