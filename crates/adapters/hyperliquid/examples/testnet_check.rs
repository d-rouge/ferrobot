//! Testnet connectivity check, mirroring the reference `npm run testnet:check`.
//!
//! Reads `secrets/testnet.key` (`TESTNET_ACCOUNT_ADDRESS` + `TESTNET_SECRET`),
//! reads the account clearinghouse state through the `hypersdk` HTTP client, and
//! submits one signed `noop` action to verify the EIP-712 signing end-to-end.
//! It never prints the private key.
//!
//! ```text
//! cargo run -p hyperliquid --example testnet_check
//! ```

use hypersdk::hypercore::{self, NonceHandler, PrivateKeySigner};
use hypersdk::Address;
use secrecy::{ExposeSecret, SecretString};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account_address, expected_agent, secret) = read_secrets()?;

    let signer: PrivateKeySigner = secret.expose_secret().parse()?;
    let account: Address = account_address.parse()?;
    println!("account address : {account_address}");
    println!(
        "agent address   : {} (derived from TESTNET_SECRET)",
        signer.address()
    );
    if let Some(expected) = expected_agent {
        let expected: Address = expected.parse()?;
        if expected != signer.address() {
            return Err(format!(
                "TESTNET_SECRET derives {} but TESTNET_AGENT_ADDRESS is {}",
                signer.address(),
                expected
            )
            .into());
        }
        println!("agent address   : matches TESTNET_AGENT_ADDRESS");
    }

    // The API wallet signs, but state is always queried for the owning account.
    let client = hypercore::testnet();
    let state = client.clearinghouse_state(account, None).await?;
    println!("account value   : {}", state.margin_summary.account_value);
    println!("clearinghouse state: ok");

    // A `noop` places no order but consumes a nonce and proves the key signs
    // accepted actions on testnet.
    client
        .noop(&signer, NonceHandler::default().next(), None, None)
        .await?;
    println!("noop response   : accepted");
    println!("success: signed noop accepted");
    Ok(())
}

fn read_secrets() -> Result<(String, Option<String>, SecretString), Box<dyn std::error::Error>> {
    let path = std::env::current_dir()?.join("secrets/testnet.key");
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    let mut address = None;
    let mut agent = None;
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
            "TESTNET_AGENT_ADDRESS" => agent = Some(value.trim().to_string()),
            "TESTNET_SECRET" => secret = Some(SecretString::new(value.trim().to_string())),
            _ => {}
        }
    }
    let address =
        address.ok_or_else(|| "TESTNET_ACCOUNT_ADDRESS missing from secrets file".to_string())?;
    let secret = secret.ok_or_else(|| "TESTNET_SECRET missing from secrets file".to_string())?;
    Ok((address, agent, secret))
}
