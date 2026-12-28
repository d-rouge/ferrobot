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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let network = match std::env::args().nth(1).as_deref() {
        Some("mainnet") => lighter::Network::Mainnet,
        Some("testnet") => lighter::Network::Testnet,
        _ => return Err("usage: quotes <mainnet|testnet> [BTC-PERP]".into()),
    };
    let markets = network.markets().await?;
    if let Some(symbol) = std::env::args().nth(2) {
        let market = markets
            .iter()
            .find(|m| m.pair.symbol.market == symbol)
            .ok_or("unknown perpetual")?;
        let mut quotes = market.quotes();
        for _ in 0..3 {
            let (q, ts) = quotes.next_quote().await?;
            println!("{} {symbol} bid={} ask={}", ts.0, q.bid, q.ask);
        }
    } else {
        for m in markets {
            println!(
                "{} {} tick={} step={}",
                m.market_id(),
                m.pair.symbol.market,
                m.info.tick_size,
                m.info.step_size
            )
        }
    }
    Ok(())
}
