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

//! Public perpetual markets, paper execution and read-only account streams.
pub mod account;
#[cfg(feature = "testnet-signing")]
pub mod execution;
mod history;
mod provider;
#[cfg(feature = "testnet-signing")]
pub mod signing;
mod stream;
pub use history::{interval_ms, MAX_SETTLEMENTS};
pub use provider::LighterPaper;
pub use stream::Quotes;

use domain::{
    model::{InstrumentInfo, Symbol},
    Decimal,
};
use exchange_port::{ExchangeError as Error, Fees, Pair};
use serde::Deserialize;
use std::{collections::HashSet, time::Duration};

const USER_AGENT: &str = concat!("roboperp-lighter/", env!("CARGO_PKG_VERSION"));

#[derive(Clone, Copy, Debug)]
pub enum Network {
    Mainnet,
    Testnet,
}

fn http_client() -> Result<reqwest::Client, Error> {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| transport("HTTP initialization failed"))
}

async fn read_body(mut response: reqwest::Response) -> Result<Vec<u8>, Error> {
    let status = response.status();
    if !status.is_success() {
        let message = format!("Lighter HTTP {status}");
        return Err(match status.as_u16() {
            429 => Error::RateLimit { message },
            500..=599 => Error::VenueServer { message },
            400..=499 => Error::Http4xx { message },
            _ => Error::Protocol { message },
        });
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| transport("REST read failed"))?
    {
        if body.len() + chunk.len() > 8 * 1024 * 1024 {
            return Err(protocol("oversized REST response"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

impl Network {
    fn host(self) -> &'static str {
        match self {
            Self::Mainnet => "mainnet.zklighter.elliot.ai",
            Self::Testnet => "api.testnet.lighter.xyz",
        }
    }

    pub(crate) fn rest_base(self) -> String {
        format!("https://{}/api/v1/", self.host())
    }

    pub(crate) fn stream_url(self) -> String {
        format!("wss://{}/stream", self.host())
    }

    pub async fn markets(self) -> Result<Vec<Perpetual>, Error> {
        let body = self.get("orderBookDetails").await?;
        self.decode_catalog(&body)
    }

    async fn get(self, path: &str) -> Result<Vec<u8>, Error> {
        Self::get_at(&self.rest_base(), path).await
    }

    pub(crate) async fn get_at(base: &str, path: &str) -> Result<Vec<u8>, Error> {
        let client = http_client()?;
        let response = client
            .get(format!("{base}{path}"))
            .send()
            .await
            .map_err(|_| transport("REST request failed"))?;
        read_body(response).await
    }

    pub fn decode_catalog(self, body: &[u8]) -> Result<Vec<Perpetual>, Error> {
        let catalog: Catalog =
            serde_json::from_slice(body).map_err(|_| protocol("invalid catalog"))?;
        if catalog.code != 200 {
            return Err(protocol("catalog request rejected"));
        }
        let network = match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
        };
        let mut ids = HashSet::new();
        let mut symbols = HashSet::new();
        let mut markets = Vec::new();
        for row in catalog.order_book_details {
            if row.market_type != "perp" || row.status != "active" || row.is_frozen {
                continue;
            }
            if row.symbol.trim().is_empty()
                || !ids.insert(row.market_id)
                || !symbols.insert(row.symbol.clone())
            {
                return Err(protocol("ambiguous market identity"));
            }
            // Initial margin is in basis points. Pair exposes whole leverage only.
            let leverage = 10_000_u64
                .checked_div(row.min_initial_margin_fraction)
                .filter(|v| *v > 0)
                .ok_or_else(|| protocol("invalid initial margin"))?;
            let size_decimals = row.supported_size_decimals;
            markets.push(Perpetual {
                network: self,
                market_id: row.market_id,
                fees: Fees {
                    maker: fee(&row.maker_fee, row.is_maker_fee_enabled)?,
                    taker: fee(&row.taker_fee, row.is_taker_fee_enabled)?,
                },
                pair: Pair {
                    symbol: Symbol::new(format!("{}-PERP", row.symbol), network, "perp"),
                    base: row.symbol,
                    quote: "USDC".into(),
                    max_leverage: leverage,
                    native_protection: false,
                },
                info: InstrumentInfo {
                    tick_size: quantum(row.supported_price_decimals)?,
                    step_size: quantum(size_decimals)?,
                    size_decimals,
                    min_order_size: positive(&row.min_base_amount)?,
                    min_order_value_usd: positive(&row.min_quote_amount)?,
                    max_leverage: Decimal::from(leverage),
                },
            });
        }
        Ok(markets)
    }
}

#[derive(Debug, Clone)]
pub struct Perpetual {
    pub fees: Fees,
    network: Network,
    market_id: u32,
    pub pair: Pair,
    pub info: InstrumentInfo,
}

impl Perpetual {
    pub fn market_id(&self) -> u32 {
        self.market_id
    }
    pub fn quotes(&self) -> Quotes {
        Quotes::new(self.network, self.market_id)
    }
    #[cfg(feature = "testnet-signing")]
    pub(crate) fn rest_base(&self) -> String {
        self.network.rest_base()
    }
    #[cfg(feature = "testnet-signing")]
    pub(crate) fn stream_url(&self) -> String {
        self.network.stream_url()
    }
}

#[derive(Deserialize)]
struct Catalog {
    code: u32,
    order_book_details: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    maker_fee: String,
    taker_fee: String,
    is_maker_fee_enabled: bool,
    is_taker_fee_enabled: bool,
    market_id: u32,
    symbol: String,
    market_type: String,
    status: String,
    is_frozen: bool,
    min_initial_margin_fraction: u64,
    supported_size_decimals: u8,
    supported_price_decimals: u8,
    min_base_amount: String,
    min_quote_amount: String,
}

fn quantum(scale: u8) -> Result<Decimal, Error> {
    Decimal::try_new(1, scale.into()).map_err(|_| protocol("invalid precision"))
}
fn positive(raw: &str) -> Result<Decimal, Error> {
    Decimal::from_str_exact(raw)
        .ok()
        .filter(|v| *v > Decimal::ZERO)
        .ok_or_else(|| protocol("invalid positive decimal"))
}
fn protocol(message: &str) -> Error {
    Error::Protocol {
        message: message.into(),
    }
}
fn transport(message: &str) -> Error {
    Error::Transport {
        message: message.into(),
    }
}

fn fee(raw: &str, enabled: bool) -> Result<Decimal, Error> {
    let percent = Decimal::from_str_exact(raw).map_err(|_| protocol("invalid fee"))?;
    if percent.abs() >= Decimal::ONE_HUNDRED {
        return Err(protocol("invalid fee"));
    }
    Ok(if enabled {
        percent / Decimal::ONE_HUNDRED
    } else {
        Decimal::ZERO
    })
}

fn invalid(message: &str) -> Error {
    Error::MalformedInput {
        message: message.into(),
    }
}
