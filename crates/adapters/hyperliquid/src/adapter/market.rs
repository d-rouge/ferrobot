//! Instrument precision, order price bands and symbol validation.

use super::*;

/// Resolved venue metadata for the traded market.
#[derive(Debug, Clone, Copy)]
pub(super) struct MarketSpec {
    pub(super) asset: usize,
    pub(super) sz_decimals: u8,
    pub(super) max_leverage: u64,
    pub(super) tick_size: Decimal,
    pub(super) step_size: Decimal,
    pub(super) table: PriceTick,
}

impl MarketSpec {
    pub(super) fn ioc_limit_price(
        &self,
        direction: Direction,
        quote: &MarketQuote,
        slippage_bps: f64,
    ) -> Result<Decimal, ExchangeError> {
        let reference = match direction {
            Direction::Long => quote.ask,
            Direction::Short => quote.bid,
        };
        let slippage = Decimal::from_f64_retain(slippage_bps / 10_000.0).ok_or_else(|| {
            ExchangeError::MalformedInput {
                message: "invalid slippage band".to_string(),
            }
        })?;
        if slippage < Decimal::ZERO {
            return Err(ExchangeError::MalformedInput {
                message: "negative slippage band".to_string(),
            });
        }
        let protected = match direction {
            Direction::Long => reference
                .checked_mul(
                    Decimal::ONE
                        .checked_add(slippage)
                        .ok_or_else(|| overflow("entry slippage band"))?,
                )
                .ok_or_else(|| overflow("protected entry price"))?,
            Direction::Short => reference
                .checked_mul(
                    Decimal::ONE
                        .checked_sub(slippage)
                        .ok_or_else(|| overflow("entry slippage band"))?,
                )
                .ok_or_else(|| overflow("protected entry price"))?,
        };
        // Round with the venue's table: 5 significant figures plus the
        // sz-decimals cap, conservatively by side.
        let price_side = match direction {
            Direction::Long => Side::Bid,
            Direction::Short => Side::Ask,
        };
        self.table
            .round_by_side(price_side, protected, true)
            .ok_or_else(|| ExchangeError::MalformedInput {
                message: format!("invalid protected price {protected}"),
            })
    }

    pub(super) fn protection_trigger(
        &self,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        self.table
            .round_by_side(protection_side(direction), price, true)
            .filter(|rounded| *rounded > Decimal::ZERO)
            .ok_or_else(|| invalid(format!("invalid protective trigger price {price}")))
    }
}

pub(super) fn protection_side(direction: Direction) -> Side {
    match direction {
        Direction::Long => Side::Ask,
        Direction::Short => Side::Bid,
    }
}

pub(super) fn validate_sz_decimals(value: i64, market: &str) -> Result<u8, ExchangeError> {
    let decimals = u8::try_from(value).map_err(|_| ExchangeError::MalformedInput {
        message: format!("invalid szDecimals {value} for {market}"),
    })?;
    // `Decimal::new` panics above scale 28; reject before constructing one.
    if decimals > 28 {
        return Err(ExchangeError::MalformedInput {
            message: format!("szDecimals {decimals} for {market} exceeds the supported scale"),
        });
    }
    Ok(decimals)
}

pub(super) fn validate_market_symbol(
    expected_market: &str,
    is_mainnet: bool,
    symbol: &Symbol,
) -> Result<(), ExchangeError> {
    let market = symbol
        .market
        .strip_suffix("-PERP")
        .unwrap_or(symbol.market.as_str());
    if market != expected_market {
        return Err(ExchangeError::MalformedInput {
            message: format!(
                "symbol {} does not identify this adapter's market {expected_market}",
                symbol.market
            ),
        });
    }
    if !symbol.product.is_empty() && symbol.product != "perp" {
        return Err(ExchangeError::MalformedInput {
            message: format!(
                "symbol {} is not a perpetual (product={})",
                symbol.market, symbol.product
            ),
        });
    }
    if !symbol.network.is_empty() {
        let expected = if is_mainnet { "mainnet" } else { "testnet" };
        if !symbol.network.eq_ignore_ascii_case(expected) {
            return Err(ExchangeError::MalformedInput {
                message: format!(
                    "symbol {} is on network {} but the adapter is on {expected}",
                    symbol.market, symbol.network
                ),
            });
        }
    }
    Ok(())
}

pub(super) fn tick_size_for(sz_decimals: u8) -> Decimal {
    Decimal::new(1, u32::from(6_u8.saturating_sub(sz_decimals)))
}

pub(super) fn step_size_for(sz_decimals: u8) -> Decimal {
    Decimal::new(1, u32::from(sz_decimals))
}
