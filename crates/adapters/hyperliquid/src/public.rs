//! Keyless reads over HTTP for a process that supervises bots. They open no
//! WebSocket, which Hyperliquid limits per address.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use domain::Decimal;
use exchange_port::ExchangeError;
use hypersdk::hypercore::{PrivateKeySigner, UserRole};
use hypersdk::Address;
use secrecy::{ExposeSecret, SecretString};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use crate::adapter::{active_perps, PerpMeta, Rates};
use crate::transport::{info_weight, lock, Endpoints, TokenBucket};

const TIMEOUT: Duration = Duration::from_secs(5);
/// The catalogue of every perpetual is far below this.
const MAX_RESPONSE_BYTES: usize = 4 << 20;

/// A listed perpetual of the main DEX.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerpListing {
    pub coin: String,
    pub max_leverage: u64,
}

/// What an address may do on the venue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddressRole {
    /// An API wallet approved by this account, as a lowercase address.
    ApiWalletOf(String),
    /// Anything else, including an address the venue has never seen.
    Other,
}

/// A lowercase account address, or `None` if the text is not one.
pub fn normalized_address(text: &str) -> Option<String> {
    let address: Address = text.trim().parse().ok()?;
    Some(lowercase(address))
}

fn lowercase(address: Address) -> String {
    address.to_string().to_ascii_lowercase()
}

/// The address that a private key signs for. The error never repeats the key.
pub fn signer_address(secret: &SecretString) -> Result<String, ExchangeError> {
    let signer: PrivateKeySigner =
        secret
            .expose_secret()
            .parse()
            .map_err(|_| ExchangeError::MalformedInput {
                message: "invalid Hyperliquid agent key".into(),
            })?;
    Ok(lowercase(signer.address()))
}

/// Public `/info` reads.
#[derive(Clone)]
pub struct PublicApi {
    url: url::Url,
    http: reqwest::Client,
    budget: Arc<Mutex<TokenBucket>>,
}

impl PublicApi {
    /// `budget` is the file where the bots of this host count their requests.
    pub fn new(endpoints: &Endpoints, budget: &Path) -> Result<Self, ExchangeError> {
        let transport = |message: String| ExchangeError::Transport { message };
        Ok(Self {
            url: endpoints
                .base
                .join("info")
                .map_err(|error| transport(error.to_string()))?,
            http: reqwest::Client::builder()
                .timeout(TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|error| transport(error.to_string()))?,
            budget: Arc::new(Mutex::new(TokenBucket::of_host(budget).map_err(
                |error| transport(format!("unable to open the shared request budget: {error}")),
            )?)),
        })
    }

    async fn read<T: DeserializeOwned>(&self, request: Value) -> Result<T, ExchangeError> {
        let transport = |error: reqwest::Error| ExchangeError::Transport {
            message: error.without_url().to_string(),
        };
        let asked = Instant::now();
        while !lock(&self.budget).spend(info_weight(&request)) {
            if asked.elapsed() > TIMEOUT {
                return Err(ExchangeError::Transport {
                    message: "too many requests to Hyperliquid, try again in a minute".into(),
                });
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let mut response = self
            .http
            .post(self.url.clone())
            .json(&request)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(transport)?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(ExchangeError::Protocol {
                    message: "Hyperliquid info response is too large".into(),
                });
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| ExchangeError::Protocol {
            message: "malformed Hyperliquid info response".into(),
        })
    }

    pub async fn perps(&self) -> Result<Vec<PerpListing>, ExchangeError> {
        let meta: PerpMeta = self.read(json!({"type": "meta"})).await?;
        Ok(active_perps(meta)?
            .into_iter()
            .map(|(coin, max_leverage)| PerpListing { coin, max_leverage })
            .collect())
    }

    pub async fn role(&self, address: &str) -> Result<AddressRole, ExchangeError> {
        let role = self
            .read(json!({"type": "userRole", "user": address}))
            .await?;
        Ok(match role {
            UserRole::Agent { user } => AddressRole::ApiWalletOf(lowercase(user)),
            _ => AddressRole::Other,
        })
    }

    /// Perpetual taker fee of an account, as a fraction.
    pub async fn taker_fee(&self, account: &str) -> Result<Decimal, ExchangeError> {
        let rates: Rates = self
            .read(json!({"type": "userFees", "user": account}))
            .await?;
        Ok(rates.user_cross_rate)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn addresses_and_keys_are_read_without_repeating_the_key() {
        let mixed = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";
        assert_eq!(normalized_address(mixed), Some(mixed.to_ascii_lowercase()));
        for wrong in ["", "0x12", "f39", "not an address"] {
            assert_eq!(normalized_address(wrong), None, "{wrong}");
        }
        // Public Hardhat key.
        let key = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let address = signer_address(&SecretString::new(key.into())).unwrap();
        assert_eq!(address, mixed.to_ascii_lowercase());
        let error = signer_address(&SecretString::new(format!("{key}00"))).unwrap_err();
        assert!(!error.to_string().contains("ac0974"), "{error}");
    }
}
