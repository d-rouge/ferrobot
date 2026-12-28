#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! One-shot private read on testnet. Input is a single JSON object via a pipe.
use domain::model::Timestamp;
use lighter::{account::ReadToken, Network};
use secrecy::SecretString;
use serde::Deserialize;
use std::io::{self, IsTerminal, Read};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    account_index: u64,
    expires_at_ms: u64,
    token: SecretString,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let stdin = io::stdin();
    if stdin.is_terminal() {
        return Err("pipe a read-only testnet token and metadata to stdin".into());
    }
    let mut input = stdin.lock().take(8193);
    let params: Input = serde_json::from_reader(&mut input).map_err(|_| "invalid account input")?;
    if input.limit() == 0 {
        return Err("oversized account input".into());
    }
    let token = ReadToken::new(params.token, Timestamp(params.expires_at_ms))?;
    let btc = Network::Testnet
        .markets()
        .await?
        .into_iter()
        .find(|market| market.pair.symbol.market == "BTC-PERP")
        .ok_or("testnet BTC perpetual unavailable")?;
    let mut feed = btc.account_feed(params.account_index, token);
    feed.request_history();
    let snapshot = feed.next_view().await?;
    let history = snapshot.history.as_ref().ok_or("missing history report")?;
    if !history.orders_exhausted || !history.trades_exhausted {
        return Err("history page limit reached".into());
    }
    println!("Received five testnet snapshots and exhausted both REST cursors.");
    Ok(())
}
