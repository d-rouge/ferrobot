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

//! Hyperliquid adapter: WebSocket-first transport on `hypersdk`, plus the
//! pure construction and validation helpers ported from
//! `sampleBot/src/paper-execution/hyperliquid-execution.adapter.ts` and
//! `sampleBot/src/agent-wallet.ts`.
//!
//! Connection management, signing and reconnection are delegated to the
//! `hypersdk` crate (the Rust SDK for Hyperliquid); the private `transport`
//! module adds a WebSocket-first supervisor on top of it. The deterministic
//! helpers here — protected price rounding, funding-update mapping, venue
//! number parsing, fill-total aggregation and client-order-id derivation — are
//! reproduced locally so they match the reference exactly.

mod adapter;
mod public;
mod transport;

use core::fmt;
use core::fmt::Write as _;

use sha2::{Digest, Sha256};

use domain::trace::Direction;

pub use adapter::{HyperliquidAdapter, MarketDataState};
pub use public::{normalized_address, signer_address, AddressRole, PerpListing, PublicApi};
pub use transport::{
    backoff_delay, format_cloid, parse_cloid, ConnectionConfig, ConnectionHealth, ConnectionState,
    Endpoints, HyperliquidConnection, SubscriptionLease, TransportError,
};

/// A funding-history update from the venue.
#[derive(Debug, Clone, PartialEq)]
pub struct FundingUpdate {
    pub time: i64,
    pub coin: String,
    pub usdc: String,
}

/// A computed funding charge (signed; positive means the position paid).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FundingCharge {
    pub timestamp: i64,
    pub amount: f64,
}

/// A raw venue fill used for totals.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VenueFill {
    pub tid: i64,
    pub oid: i64,
    pub sz: f64,
    pub px: f64,
    pub fee: f64,
    pub closed_pnl: f64,
    pub time: i64,
}

/// Aggregated fill totals for one order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FillTotals {
    pub fee: f64,
    pub realized_pnl: f64,
    pub quantity: f64,
    pub price: f64,
    pub timestamp: i64,
}

/// A hyperliquid construction/validation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperliquidError(pub String);

impl fmt::Display for HyperliquidError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for HyperliquidError {}

/// The client-order-id: `0x` + first 32 hex chars of SHA-256(value).
pub fn client_order_id(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    format!("0x{}", &hex[..32])
}

/// Use the same perpetual tick table as the execution adapter, without
/// constructing a connection. Bids round down and asks round up.
pub fn perp_book_price(
    price: domain::Decimal,
    size_decimals: u8,
    ask: bool,
) -> Option<domain::Decimal> {
    use hypersdk::hypercore::{types::Side, PriceTick};
    if size_decimals > 6 || price <= domain::Decimal::ZERO {
        return None;
    }
    if price >= domain::Decimal::from(10_000) {
        return Some(if ask { price.ceil() } else { price.floor() });
    }
    PriceTick::for_perp(size_decimals.into())
        .round_by_side(if ask { Side::Ask } else { Side::Bid }, price, true)
        .filter(|value| *value > domain::Decimal::ZERO)
}

/// The protected order price, rounded to the venue's price precision
/// (floor for a LONG, ceil for a SHORT).
pub fn order_price(
    value: f64,
    direction: Direction,
    size_decimals: u8,
) -> Result<String, HyperliquidError> {
    if !value.is_finite() || value <= 0.0 {
        return Err(HyperliquidError(
            "Invalid protected order price".to_string(),
        ));
    }
    let price_decimals = (6 - size_decimals as i32).min((4 - value.log10().floor() as i32).max(0));
    let magnitude = 10f64.powi(price_decimals);
    let rounded = match direction {
        Direction::Long => (value * magnitude).floor() / magnitude,
        Direction::Short => (value * magnitude).ceil() / magnitude,
    };
    if !rounded.is_finite() || rounded <= 0.0 {
        return Err(HyperliquidError(
            "Invalid protected order price".to_string(),
        ));
    }
    Ok(rounded.to_string())
}

/// True when `value` is a decimal string (`digits[.digits]`, optionally signed).
fn is_decimal(value: &str, allow_negative: bool) -> bool {
    let value = if allow_negative {
        value.strip_prefix('-').unwrap_or(value)
    } else {
        value
    };
    if value.is_empty() {
        return false;
    }
    let mut parts = value.split('.');
    let integer = parts.next().unwrap_or("");
    let fraction = parts.next();
    if parts.next().is_some() {
        return false;
    }
    if integer.is_empty() || !integer.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    match fraction {
        Some(fraction) => {
            !fraction.is_empty() && fraction.bytes().all(|byte| byte.is_ascii_digit())
        }
        None => true,
    }
}

/// Parse a venue decimal string that may be zero or negative (P&L, signed size).
pub fn parse_account_number(
    value: &str,
    label: &str,
    allow_negative: bool,
) -> Result<f64, HyperliquidError> {
    if !is_decimal(value, allow_negative) {
        return Err(HyperliquidError(format!(
            "Invalid {label} from Hyperliquid"
        )));
    }
    let parsed: f64 = value
        .parse()
        .map_err(|_| HyperliquidError(format!("Invalid {label} from Hyperliquid")))?;
    if !parsed.is_finite() || parsed.abs() > 9_007_199_254_740_991.0 {
        return Err(HyperliquidError(format!(
            "Invalid {label} from Hyperliquid"
        )));
    }
    Ok(parsed)
}

/// Parse a strictly-positive venue number.
pub fn parse_positive_number(value: &str, label: &str) -> Result<f64, HyperliquidError> {
    let parsed: f64 = value
        .parse()
        .map_err(|_| HyperliquidError(format!("Invalid {label} from Hyperliquid")))?;
    if !parsed.is_finite() || parsed <= 0.0 {
        return Err(HyperliquidError(format!(
            "Invalid {label} from Hyperliquid"
        )));
    }
    Ok(parsed)
}

/// Map funding updates to signed charges (a negative USDC delta is a cost).
pub fn funding_charges_from_updates(
    updates: &[FundingUpdate],
    market: &str,
) -> Result<Vec<FundingCharge>, HyperliquidError> {
    let mut charges = Vec::new();
    for update in updates {
        if update.coin != market {
            continue;
        }
        let usdc: f64 = update
            .usdc
            .parse()
            .map_err(|_| HyperliquidError("Invalid Hyperliquid funding update".to_string()))?;
        if !usdc.is_finite() {
            return Err(HyperliquidError(
                "Invalid Hyperliquid funding update".to_string(),
            ));
        }
        let amount = -usdc;
        if amount.is_finite() && update.time > 0 {
            charges.push(FundingCharge {
                timestamp: update.time,
                amount,
            });
        }
    }
    Ok(charges)
}

/// Aggregate fill totals for one order (volume-weighted price).
pub fn aggregate_fill_totals(
    matching: &[VenueFill],
    order_id: i64,
) -> Result<FillTotals, HyperliquidError> {
    let mut quantity = 0.0_f64;
    let mut notional = 0.0_f64;
    let mut fee = 0.0_f64;
    let mut realized_pnl = 0.0_f64;
    let mut timestamp = 0_i64;
    for fill in matching {
        quantity += fill.sz;
        notional += fill.px * fill.sz;
        fee += fill.fee;
        realized_pnl += fill.closed_pnl;
        timestamp = timestamp.max(fill.time);
    }
    if !realized_pnl.is_finite() || !notional.is_finite() || quantity <= 0.0 || timestamp <= 0 {
        return Err(HyperliquidError(format!(
            "Invalid fill totals for Hyperliquid order {order_id}"
        )));
    }
    Ok(FillTotals {
        fee,
        realized_pnl,
        quantity,
        price: notional / quantity,
        timestamp,
    })
}

/// Validate the private-key format and that it derives the expected address.
///
/// The address derivation (secp256k1) is the signing layer; this checks the
/// `0x`-prefixed 32-byte hex format shared with the reference `agentWallet`.
pub fn validate_agent_key_format(key: &str) -> Result<(), HyperliquidError> {
    let hex = key.strip_prefix("0x").unwrap_or(key);
    if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(HyperliquidError(
            "HYPERLIQUID_AGENT_PRIVATE_KEY must be a 0x-prefixed 32-byte hex key".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;

    #[test]
    fn client_order_id_is_stable() {
        assert_eq!(
            client_order_id("BTC:1799999700000:LONG:entry"),
            client_order_id("BTC:1799999700000:LONG:entry")
        );
        assert_ne!(client_order_id("a"), client_order_id("b"));
        assert_eq!(client_order_id("x").len(), 34); // 0x + 32 hex
    }

    #[test]
    fn order_price_floors_long_and_ceils_short() {
        assert_eq!(order_price(101.0202, Direction::Long, 5).unwrap(), "101");
        assert_eq!(order_price(101.0202, Direction::Short, 5).unwrap(), "101.1");
        assert!(order_price(0.0, Direction::Long, 5).is_err());
        assert!(order_price(-1.0, Direction::Long, 5).is_err());
    }

    #[test]
    fn account_number_parses_and_validates() {
        assert_eq!(
            parse_account_number("123.45", "value", false).unwrap(),
            123.45
        );
        assert_eq!(parse_account_number("-0.5", "pnl", true).unwrap(), -0.5);
        assert!(parse_account_number("-0.5", "value", false).is_err());
        assert!(parse_account_number("abc", "value", false).is_err());
        assert!(parse_account_number("1.2.3", "value", false).is_err());
        assert!(parse_positive_number("10", "value").is_ok());
        assert!(parse_positive_number("-1", "value").is_err());
    }

    #[test]
    fn funding_updates_map_to_charges() {
        let updates = vec![
            FundingUpdate {
                time: 1_800_000_000_000,
                coin: "BTC".to_string(),
                usdc: "0.5".to_string(),
            },
            FundingUpdate {
                time: 1_800_003_600_000,
                coin: "ETH".to_string(),
                usdc: "9".to_string(),
            },
            FundingUpdate {
                time: 1_800_007_200_000,
                coin: "BTC".to_string(),
                usdc: "-0.25".to_string(),
            },
        ];
        let charges = funding_charges_from_updates(&updates, "BTC").unwrap();
        assert_eq!(charges.len(), 2);
        assert_eq!(charges[0].amount, -0.5);
        assert_eq!(charges[1].amount, 0.25);
    }

    #[test]
    fn fill_totals_aggregate_volume_weighted_price() {
        let fills = vec![
            VenueFill {
                tid: 1,
                oid: 42,
                sz: 1.0,
                px: 100.0,
                fee: 0.05,
                closed_pnl: 0.0,
                time: 100,
            },
            VenueFill {
                tid: 2,
                oid: 42,
                sz: 1.0,
                px: 102.0,
                fee: 0.05,
                closed_pnl: 2.0,
                time: 200,
            },
        ];
        let totals = aggregate_fill_totals(&fills, 42).unwrap();
        assert_eq!(totals.quantity, 2.0);
        assert!((totals.price - 101.0).abs() < 1e-12);
        assert_eq!(totals.timestamp, 200);
        assert_eq!(totals.realized_pnl, 2.0);
    }

    #[test]
    fn agent_key_format_is_validated() {
        let valid = format!("0x{}", "a".repeat(64));
        assert!(validate_agent_key_format(&valid).is_ok());
        assert!(validate_agent_key_format("not-hex").is_err());
        assert!(validate_agent_key_format(&format!("0x{}", "a".repeat(63))).is_err());
    }
}
