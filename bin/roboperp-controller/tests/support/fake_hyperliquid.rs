//! Runs the stand-in for Hyperliquid testnet as a program, to try the whole
//! system by hand without keys or money:
//! `cargo run -p roboperp-controller --example fake-hyperliquid 8091`
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    dead_code
)]

mod venue;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let port = std::env::args().nth(1).unwrap_or_else(|| "8091".into());
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await;
    let listener = listener.unwrap();
    println!("http://{}", listener.local_addr().unwrap());
    venue::Venue::new().serve(listener).await;
}
