//! Live testnet WebSocket check for the `hypersdk` transport.
//!
//! Connects the WebSocket-first transport, reads the clearinghouse state over
//! the socket (not HTTP), subscribes to the best-bid-offer channel and prints
//! the first update. It never prints the private key and places no orders.
//!
//! ```text
//! cargo run -p hyperliquid --example testnet_ws
//! ```

use std::time::Duration;

use hyperliquid::{ConnectionConfig, Endpoints, HyperliquidConnection};
use hypersdk::hypercore::types::{Incoming, Subscription};
use hypersdk::hypercore::Chain;
use hypersdk::Address;
use secrecy::SecretString;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account_address, secret) = read_secrets()?;
    let account: Address = account_address.parse()?;

    let connection = HyperliquidConnection::new(
        Chain::Testnet,
        account,
        &secret,
        Endpoints::for_chain(Chain::Testnet),
        ConnectionConfig::default(),
    )?;

    if !connection.wait_connected(Duration::from_secs(10)).await {
        return Err("websocket did not connect within 10s".into());
    }
    println!(
        "websocket       : connected (agent {})",
        connection.agent_address().ok_or("missing agent")?
    );

    let state = connection.clearinghouse_state(account).await?;
    println!(
        "account value   : {} (read over the websocket)",
        state.margin_summary.account_value
    );

    let (lease, mut incoming) = connection.subscribe(Subscription::Bbo {
        coin: "BTC".to_string(),
    })?;
    println!("subscription    : bbo BTC");

    let updated = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(message) = incoming.recv().await {
            match message {
                Incoming::Bbo(bbo) => {
                    println!(
                        "bbo             : {} bid={:?} ask={:?}",
                        bbo.coin,
                        bbo.bid().map(|level| level.px),
                        bbo.ask().map(|level| level.px)
                    );
                    return true;
                }
                Incoming::Error(error) => {
                    println!("subscription error: {error}");
                    return false;
                }
                _ => {}
            }
        }
        false
    })
    .await?;
    drop(lease);

    let health = connection.health();
    println!(
        "health          : state={} connects={} reconnects={} requests={} fallbacks={}",
        health.state,
        health.connects,
        health.reconnects,
        health.requests_sent,
        health.http_fallbacks
    );

    if updated {
        println!("success: live websocket data received");
        Ok(())
    } else {
        Err("no market data update received".into())
    }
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
