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

//! PostgreSQL and HTTP controller contract.
//!
//! Ported from `sampleBot/src/bots` and `sampleBot/src/observability`. The
//! deterministic contract — the code-defined bot description, the `bots`/
//! `bot_events` document shapes, and the pagination envelope — is reproduced
//! here so the controller-facing surface matches the reference
//! (`ARCHITECTURE.md` §9). The PostgreSQL store and HTTP server are the adapter
//! layer.

use core::fmt;

use domain::model::{RiskContract, PERPETUAL_BOT_RISK};
use serde::{Deserialize, Serialize};

mod store;
pub use store::{
    migrate, AccountDailyBaseline, AccountReservationRecord, AccountRiskLock, AuditAppend,
    AuditDocuments, AuditStore, BotExecutionScope, ExchangeCheckpoint, LeaseRecord, PgStore,
    StoreError,
};

/// Network label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Network {
    Mainnet,
    Testnet,
}

impl Network {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
        }
    }
}

/// Operation context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationContext {
    Spot,
    Perpetual,
}

impl OperationContext {
    /// Read-only contract for controllers inspecting the configured product.
    pub fn risk_contract(self) -> Option<RiskContract> {
        match self {
            Self::Perpetual => Some(PERPETUAL_BOT_RISK),
            Self::Spot => None,
        }
    }
}

/// The code-defined bot description shown by the controller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDescription {
    pub market: String,
    pub venue: String,
    pub network: String,
    pub execution: String,
    pub summary: String,
    pub details: String,
}

/// The API wallet metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotApiWallet {
    pub account_address: String,
    pub agent_address: String,
    #[serde(rename = "status")]
    pub status: WalletStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalletStatus {
    Configured,
    MissingKey,
}

/// The strategy parameters persisted in `settings.strategyParameters`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyParameters {
    pub fast_period: u32,
    pub slow_period: u32,
    pub signal_period: u32,
    pub atr_period: u32,
    #[serde(rename = "trendTimeframe")]
    pub trend_timeframe: String,
    #[serde(rename = "entryTimeframe")]
    pub entry_timeframe: String,
}

/// The bot settings document the controller reads and edits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BotSettings {
    pub market: String,
    pub operation_context: OperationContext,
    pub strategy_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy_parameters: Option<StrategyParameters>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy_descriptor_hash: Option<String>,
    pub paper_capital_usd: f64,
    pub leverage: u32,
    pub market_monitor_enabled: bool,
    pub market_monitor_interval_ms: u64,
    pub strategy: LegacyStrategyMirror,
    pub risk: RiskSettings,
    pub execution: ExecutionSettings,
}

/// The legacy four-field strategy mirror.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LegacyStrategyMirror {
    pub trend_fast_ema: u32,
    pub trend_slow_ema: u32,
    pub signal_ema: u32,
    pub atr_period: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RiskSettings {
    pub risk_per_trade: f64,
    pub max_daily_loss: f64,
    pub max_daily_trades: u32,
    pub cooldown_candles: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ExecutionSettings {
    pub mode: ExecutionMode,
    pub stop_atr_multiplier: f64,
    pub target_r_multiplier: f64,
    pub fee_bps: f64,
    pub slippage_bps: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Paper,
    Exchange,
}

/// An operational `bot_events` entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BotLogEntry {
    #[serde(rename = "botName")]
    pub bot_name: String,
    pub network: Network,
    pub mode: ExecutionMode,
    pub timestamp: u64,
    #[serde(rename = "level")]
    pub level: LogLevel,
    pub event: String,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

/// The resolved spot base for a market/network pair (mirrors `spotBase`).
pub fn spot_base(market: &str, network: Network) -> String {
    let base = market.strip_suffix("/USDC").unwrap_or(market);
    if base == "BTC" && network == Network::Mainnet {
        "UBTC".to_string()
    } else {
        base.to_string()
    }
}

/// The code-defined bot description (mirrors `botDescription`).
///
/// The description reflects the effective execution mode. A paper bot never
/// claims it submits exchange orders or signs through an API agent.
pub fn bot_description(
    network: Network,
    operation_context: OperationContext,
    market: &str,
    mode: ExecutionMode,
) -> BotDescription {
    let venue = "Hyperliquid".to_string();
    let network_label = if network == Network::Testnet {
        "Testnet"
    } else {
        "Mainnet"
    }
    .to_string();
    if operation_context == OperationContext::Spot {
        let pair = if market.starts_with('@') {
            market.to_string()
        } else {
            format!("{}/USDC", spot_base(market, network))
        };
        BotDescription {
            market: format!("{pair} spot"),
            venue,
            network: network_label,
            execution: "Spot market observation only".to_string(),
            summary: format!(
                "Reads {pair} spot market and account data; spot order execution is not implemented."
            ),
            details: "This operation context reads Hyperliquid spot market and account data. The strategy cannot be started in spot mode. No orders are placed. The controller refreshes displayed market data while this bot is online and its configuration page is open.".to_string(),
        }
    } else {
        match mode {
            ExecutionMode::Paper => BotDescription {
                market: format!("{market} perpetual"),
                venue,
                network: network_label,
                execution: if network == Network::Testnet {
                    "Hyperliquid testnet paper simulation".to_string()
                } else {
                    "Hyperliquid paper simulation".to_string()
                },
                summary: format!(
                    "Tracks the {market} trend on 15-minute candles and simulates protected IOC orders from 5-minute signals in paper mode."
                ),
                details: format!(
                    "This bot simulates trading the native USDC {market} perpetual market on Hyperliquid {} in paper mode. It reads closed candles and the order book, records protected IOC entries in the paper journal, and simulates stop-loss and take-profit exits. No orders are sent to the exchange and no API agent signs orders.\n\nThe strategy uses EMAs to determine the trend on 15-minute candles and looks for entries on 5-minute candles using EMA and ATR. Per-trade risk, daily losses, the number of trades, and the cooldown between trades are limited. The configuration page refreshes market and account data while open.",
                    network.as_str()
                ),
            },
            ExecutionMode::Exchange => BotDescription {
                market: format!("{market} perpetual"),
                venue,
                network: network_label,
                execution: if network == Network::Testnet {
                    "Hyperliquid testnet orders".to_string()
                } else {
                    "Hyperliquid orders".to_string()
                },
                summary: format!(
                    "Tracks the {market} trend on 15-minute candles and submits protected IOC orders from 5-minute signals."
                ),
                details: format!(
                    "This bot trades the native USDC {market} perpetual market on Hyperliquid {}. It reads closed candles and the order book, enters with protected IOC orders, and attaches exchange-native stop-loss and take-profit orders. The configured API agent signs exchange orders for the selected network.\n\nThe strategy uses EMAs to determine the trend on 15-minute candles and looks for entries on 5-minute candles using EMA and ATR. Per-trade risk, daily losses, the number of trades, and the cooldown between trades are limited. The configuration page refreshes market and account data while open.",
                    network.as_str()
                ),
            },
        }
    }
}

/// A pagination failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageError(pub String);

impl fmt::Display for PageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PageError {}

/// A parsed pagination request (mirrors `parsePage`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageRequest {
    pub limit: usize,
    pub before: Option<String>,
}

/// Parse `limit`/`before` query parameters (mirrors `parsePage`).
pub fn parse_page(limit: Option<&str>, before: Option<&str>) -> Result<PageRequest, PageError> {
    let parsed_limit = match limit {
        None => 50,
        Some(value) => {
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(PageError(
                    "limit must be an integer between 1 and 100".to_string(),
                ));
            }
            match value.parse::<usize>() {
                Ok(number) => number,
                Err(_) => {
                    return Err(PageError(
                        "limit must be an integer between 1 and 100".to_string(),
                    ))
                }
            }
        }
    };
    if !(1..=100).contains(&parsed_limit) {
        return Err(PageError(
            "limit must be an integer between 1 and 100".to_string(),
        ));
    }
    if let Some(before) = before {
        if before.len() != 24 || !before.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(PageError("before must be a valid ObjectId".to_string()));
        }
    }
    Ok(PageRequest {
        limit: parsed_limit,
        before: before.map(str::to_string),
    })
}

/// A paged response (mirrors `Page<T>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

/// Construct a page from documents + a limit (mirrors `pageDocuments`).
pub fn page_documents<T: Clone, Id>(documents: &[T], limit: usize, id_of: Id) -> Page<T>
where
    Id: Fn(&T) -> String,
{
    let items: Vec<T> = documents.iter().take(limit).cloned().collect();
    let next_cursor = if documents.len() > limit {
        items.last().map(&id_of)
    } else {
        None
    };
    Page { items, next_cursor }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn bot_description_perpetual_testnet() {
        let description = bot_description(
            Network::Testnet,
            OperationContext::Perpetual,
            "BTC",
            ExecutionMode::Exchange,
        );
        assert_eq!(description.market, "BTC perpetual");
        assert_eq!(description.venue, "Hyperliquid");
        assert_eq!(description.network, "Testnet");
        assert_eq!(description.execution, "Hyperliquid testnet orders");
        assert!(description
            .summary
            .contains("BTC trend on 15-minute candles"));
        assert!(description.details.starts_with(
            "This bot trades the native USDC BTC perpetual market on Hyperliquid testnet."
        ));
    }

    #[test]
    fn bot_description_perpetual_paper_reports_simulation() {
        for network in [Network::Mainnet, Network::Testnet] {
            let description = bot_description(
                network,
                OperationContext::Perpetual,
                "BTC",
                ExecutionMode::Paper,
            );
            assert_eq!(description.market, "BTC perpetual");
            assert_eq!(description.venue, "Hyperliquid");
            assert_eq!(
                description.network,
                if network == Network::Testnet {
                    "Testnet"
                } else {
                    "Mainnet"
                }
            );
            assert!(description.execution.contains("paper"));
            assert!(!description.execution.contains("orders"));
            assert!(description.summary.contains("paper mode"));
            assert!(description.details.contains("in paper mode"));
            assert!(description.details.contains("No orders are sent"));
            assert!(!description.details.contains("signs exchange orders"));
            assert!(!description
                .details
                .contains("enters with protected IOC orders"));
        }
    }

    #[test]
    fn bot_description_spot_mainnet_uses_ubtc() {
        for mode in [ExecutionMode::Paper, ExecutionMode::Exchange] {
            let description =
                bot_description(Network::Mainnet, OperationContext::Spot, "BTC", mode);
            assert_eq!(description.market, "UBTC/USDC spot");
            assert_eq!(description.venue, "Hyperliquid");
            assert_eq!(description.network, "Mainnet");
            assert_eq!(description.execution, "Spot market observation only");
            assert!(description.details.contains("No orders are placed"));
        }
    }

    #[test]
    fn publishes_the_perpetual_contract_for_the_configured_product() {
        assert_eq!(
            OperationContext::Perpetual.risk_contract(),
            Some(PERPETUAL_BOT_RISK)
        );
        assert!(OperationContext::Spot.risk_contract().is_none());
    }

    #[test]
    fn spot_base_rewrites_btc_on_mainnet_only() {
        assert_eq!(spot_base("BTC", Network::Mainnet), "UBTC");
        assert_eq!(spot_base("BTC", Network::Testnet), "BTC");
        assert_eq!(spot_base("BTC/USDC", Network::Mainnet), "UBTC");
        assert_eq!(spot_base("ETH", Network::Mainnet), "ETH");
    }

    #[test]
    fn parse_page_enforces_the_contract() {
        assert_eq!(parse_page(None, None).unwrap().limit, 50);
        assert_eq!(parse_page(Some("20"), None).unwrap().limit, 20);
        assert!(parse_page(Some("0"), None).is_err());
        assert!(parse_page(Some("101"), None).is_err());
        assert!(parse_page(Some("abc"), None).is_err());
        assert!(parse_page(Some("10"), Some("zzz")).is_err());
        assert!(parse_page(Some("10"), Some("507f1f77bcf86cd799439011")).is_ok());
    }

    #[test]
    fn page_documents_returns_items_and_next_cursor() {
        let documents: Vec<String> = (0..6).map(|index| format!("id-{index}")).collect();
        let page = page_documents(&documents, 5, |doc| doc.clone());
        assert_eq!(page.items.len(), 5);
        assert_eq!(page.next_cursor.as_deref(), Some("id-4"));
        let short = page_documents(&documents, 10, |doc| doc.clone());
        assert_eq!(short.items.len(), 6);
        assert_eq!(short.next_cursor, None);
    }
}
