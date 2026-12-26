//! Paper fill model, reproduced bit-for-bit from `sampleBot/src/execution/paper-venue.ts`.
//!
//! Entries walk the observed book inside the `SLIPPAGE_BPS` band for a
//! size-weighted fill; a thin side yields a partial fill. Protective exits are
//! stop-first and gap-aware: a trigger that gaps past its level fills at the
//! candle open, then applies `PAPER_EXIT_SLIPPAGE_BPS`. `PAPER_PARTIAL_EXIT_RATIO
//! < 1` models a first partial protective fill. Funding prices the notional at
//! the candle that closed at each settlement instant.

use core::fmt;

use domain::trace::Direction;

use crate::quantity::{quantity_tolerance, quantize_quantity};

/// A paper-model failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillError(pub String);

impl fmt::Display for FillError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FillError {}

impl From<crate::quantity::QuantityError> for FillError {
    fn from(value: crate::quantity::QuantityError) -> Self {
        Self(value.0)
    }
}

/// One observed book level.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookLevel {
    pub price: f64,
    pub size: f64,
}

/// A quote with optional book levels. Levels may extend beyond the
/// protection band; [`execute_ioc`] walks only those inside it.
#[derive(Debug, Clone, PartialEq)]
pub struct MarketQuote {
    pub market: String,
    pub size_decimals: Option<u8>,
    pub timestamp: i64,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
    pub bid_levels: Option<Vec<BookLevel>>,
    pub ask_levels: Option<Vec<BookLevel>>,
}

/// A simulated entry fill.
#[derive(Debug, Clone, PartialEq)]
pub struct Fill {
    pub order_id: u64,
    pub price: f64,
    pub quantity: f64,
    pub fee: f64,
    pub realized_pnl: Option<f64>,
    pub client_order_id: String,
}

/// A closed candle, with the fields the trigger scan uses.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Candle {
    pub open_time: i64,
    pub close_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/// The ledger-derived position the paper venue evaluates.
#[derive(Debug, Clone, PartialEq)]
pub struct LedgerPosition {
    pub trade_id: String,
    pub market: String,
    pub direction: Direction,
    pub quantity: f64,
    pub entry_price: f64,
    pub opened_at: i64,
    pub size_decimals: Option<u8>,
    pub stop: f64,
    pub target: Option<f64>,
    pub protection_generation: Option<u32>,
    pub protection_evaluated_through: Option<i64>,
    pub stop_client_order_id: String,
    pub target_client_order_id: Option<String>,
}

/// A protective (stop/target) fill.
#[derive(Debug, Clone, PartialEq)]
pub struct ProtectiveFill {
    pub coin: String,
    pub tid: u64,
    pub cloid: String,
    pub oid: u64,
    pub px: f64,
    pub sz: f64,
    pub fee: f64,
    pub closed_pnl: f64,
    pub time: i64,
    /// Paper exits are `"trade_ohlc"`.
    pub price_source: &'static str,
    /// The verified closed candle that triggered the protective fill.
    pub trigger_candle: Candle,
}

/// A raw funding-history entry.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FundingEntry {
    pub time: i64,
    pub funding_rate: f64,
}

/// A computed funding charge.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FundingCharge {
    pub timestamp: i64,
    pub amount: f64,
}

pub(crate) fn ioc_limit(direction: Direction, quote: &MarketQuote, slippage_rate: f64) -> f64 {
    let long = direction == Direction::Long;
    let reference = if long { quote.ask } else { quote.bid };
    reference
        * if long {
            1.0 + slippage_rate
        } else {
            1.0 - slippage_rate
        }
}

/// Simulate a protected IOC entry: walk the book inside the band, size-weighted.
pub fn execute_ioc(
    direction: Direction,
    quote: &MarketQuote,
    quantity: f64,
    slippage_rate: f64,
    fee_rate: f64,
    order_id: u64,
    client_order_id: String,
) -> Result<Fill, FillError> {
    let long = direction == Direction::Long;
    let limit = ioc_limit(direction, quote, slippage_rate);
    let levels: Option<&[BookLevel]> = if long {
        quote.ask_levels.as_deref()
    } else {
        quote.bid_levels.as_deref()
    };

    let mut filled = 0.0_f64;
    let mut notional = 0.0_f64;
    match levels {
        Some(levels) if !levels.is_empty() => {
            for level in levels {
                if if long {
                    level.price > limit
                } else {
                    level.price < limit
                } {
                    break;
                }
                let take = level.size.min(quantity - filled);
                if take <= 0.0 {
                    break;
                }
                filled += take;
                notional += take * level.price;
                if filled >= quantity - 1e-12 {
                    break;
                }
            }
        }
        _ => {
            filled = quantity;
            notional = quantity * limit;
        }
    }

    if filled <= 0.0 || !notional.is_finite() {
        return Err(FillError(
            "Paper IOC found no executable liquidity inside the protection band".to_string(),
        ));
    }
    let price = notional / filled;
    let fee = price * filled * fee_rate;
    Ok(Fill {
        order_id,
        price,
        quantity: filled,
        fee,
        realized_pnl: None,
        client_order_id,
    })
}

/// Apply the protective-exit slippage to a reference price.
pub fn exit_price(reference: f64, direction: Direction, exit_slippage_rate: f64) -> f64 {
    let long = direction == Direction::Long;
    reference
        * if long {
            1.0 - exit_slippage_rate
        } else {
            1.0 + exit_slippage_rate
        }
}

/// Full exit by default; `partial_exit_ratio < 1` quantizes a first partial fill.
pub fn paper_exit_quantity(
    quantity: f64,
    size_decimals: Option<u8>,
    protection_generation: Option<u32>,
    partial_exit_ratio: f64,
) -> Result<f64, FillError> {
    if !(partial_exit_ratio > 0.0 && partial_exit_ratio <= 1.0) {
        return Err(FillError("Invalid PAPER_PARTIAL_EXIT_RATIO".to_string()));
    }
    if partial_exit_ratio >= 1.0 || protection_generation.unwrap_or(0) > 0 {
        return Ok(quantity);
    }
    let Some(decimals) = size_decimals else {
        return Err(FillError(
            "Missing size precision for paper partial exit".to_string(),
        ));
    };
    let quantized = quantize_quantity(quantity * partial_exit_ratio, decimals)?;
    let tolerance = quantity_tolerance(decimals);
    if quantized <= 0.0 || quantity - quantized <= tolerance {
        return Ok(quantity);
    }
    Ok(quantized)
}

/// Stop-first, gap-aware protective trigger against one closed candle.
pub fn trigger_fill(
    position: &LedgerPosition,
    candle: &Candle,
    exit_slippage_rate: f64,
    fee_rate: f64,
    partial_exit_ratio: f64,
    order_id: u64,
) -> Result<Option<ProtectiveFill>, FillError> {
    if candle.close_time <= position.opened_at {
        return Ok(None);
    }
    // A mid-bar entry cannot be triggered by an earlier open or by
    // extrema whose order relative to the fill is unknown. Only the close
    // is known to follow the entry. Retain the original candle as evidence.
    let (open, high, low) = if candle.open_time < position.opened_at {
        (candle.close, candle.close, candle.close)
    } else {
        (candle.open, candle.high, candle.low)
    };
    let long = position.direction == Direction::Long;
    let stop_hit = if long {
        low <= position.stop
    } else {
        high >= position.stop
    };
    let (reference, cloid) = if stop_hit {
        let reference = if long {
            open.min(position.stop)
        } else {
            open.max(position.stop)
        };
        (reference, position.stop_client_order_id.clone())
    } else if let Some(target) = position.target.filter(|target| {
        if long {
            high >= *target
        } else {
            low <= *target
        }
    }) {
        let reference = if long {
            open.max(target)
        } else {
            open.min(target)
        };
        let cloid = position.target_client_order_id.clone().ok_or_else(|| {
            FillError("Missing client order ID for the paper take profit".to_string())
        })?;
        (reference, cloid)
    } else {
        return Ok(None);
    };
    let exit = exit_price(reference, position.direction, exit_slippage_rate);
    let quantity = paper_exit_quantity(
        position.quantity,
        position.size_decimals,
        position.protection_generation,
        partial_exit_ratio,
    )?;
    let gross = if long {
        exit - position.entry_price
    } else {
        position.entry_price - exit
    } * quantity;

    Ok(Some(ProtectiveFill {
        coin: position.market.clone(),
        tid: order_id,
        cloid,
        oid: order_id,
        px: exit,
        sz: quantity,
        fee: exit * quantity * fee_rate,
        closed_pnl: gross,
        time: candle.close_time,
        price_source: "trade_ohlc",
        trigger_candle: *candle,
    }))
}

/// Compute funding charges for the held interval, priced at each settlement.
pub fn funding_charges(
    direction: Direction,
    quantity: f64,
    opened_at: i64,
    start_time: i64,
    end_time: i64,
    history: &[FundingEntry],
    settlement_candles: &[Candle],
) -> Result<Vec<FundingCharge>, FillError> {
    let from = start_time.max(opened_at);
    if from > end_time {
        return Ok(Vec::new());
    }
    let sign = if direction == Direction::Long {
        1.0
    } else {
        -1.0
    };
    let mut charges = Vec::new();
    for entry in history {
        if entry.time < from || entry.time > end_time {
            continue;
        }
        let price = match price_at(settlement_candles, entry.time) {
            Some(price) => price,
            None => {
                return Err(FillError(
                    "Funding settlement candle is unavailable".to_string(),
                ))
            }
        };
        if !entry.funding_rate.is_finite() {
            return Err(FillError(
                "Invalid funding rate from Hyperliquid".to_string(),
            ));
        }
        let amount = quantity * price * entry.funding_rate * sign;
        if !amount.is_finite() || entry.time <= 0 {
            return Err(FillError(
                "Invalid funding charge from Hyperliquid".to_string(),
            ));
        }
        charges.push(FundingCharge {
            timestamp: entry.time,
            amount,
        });
    }
    Ok(charges)
}

/// The close of the last candle that closed at or before `time`.
fn price_at(candles: &[Candle], time: i64) -> Option<f64> {
    let mut price = None;
    for candle in candles {
        if candle.close_time > time {
            break;
        }
        price = Some(candle.close);
    }
    price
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

    const FEE_BPS: f64 = 0.00045; // 4.5 bps
    const SLIPPAGE_BPS: f64 = 0.0002; // 2 bps

    fn quote() -> MarketQuote {
        MarketQuote {
            market: "BTC".to_string(),
            size_decimals: Some(5),
            timestamp: 1_800_000_000_000,
            bid: 100.0,
            ask: 101.0,
            bid_size: 50.0,
            ask_size: 50.0,
            bid_levels: None,
            ask_levels: None,
        }
    }

    #[test]
    fn book_walk_weights_price_and_stops_at_depth() {
        let mut quote = quote();
        quote.ask_levels = Some(vec![
            BookLevel {
                price: 101.0,
                size: 1.0,
            },
            BookLevel {
                price: 101.01,
                size: 10.0,
            },
        ]);

        let fill = execute_ioc(
            Direction::Long,
            &quote,
            2.0,
            SLIPPAGE_BPS,
            FEE_BPS,
            1,
            "0x1".to_string(),
        )
        .unwrap();
        assert_eq!(fill.quantity, 2.0);
        assert!((fill.price - 101.005).abs() < 1e-9);

        // A thin side yields a partial fill.
        quote.ask_levels = Some(vec![BookLevel {
            price: 101.0,
            size: 1.0,
        }]);
        let partial = execute_ioc(
            Direction::Long,
            &quote,
            3.0,
            SLIPPAGE_BPS,
            FEE_BPS,
            2,
            "0x2".to_string(),
        )
        .unwrap();
        assert_eq!(partial.quantity, 1.0);
    }

    #[test]
    fn exit_slippage_moves_the_fill_price() {
        let no_slippage = exit_price(100.0, Direction::Long, 0.0);
        let wide = exit_price(100.0, Direction::Long, 0.005);
        assert!(wide < no_slippage);
        assert!(((no_slippage - wide) / no_slippage - 0.005).abs() < 1e-6);
    }

    #[test]
    fn a_gap_through_the_stop_fills_at_the_open() {
        let position = LedgerPosition {
            trade_id: "t1".to_string(),
            market: "BTC".to_string(),
            direction: Direction::Long,
            quantity: 0.1,
            entry_price: 101.0,
            opened_at: 0,
            size_decimals: Some(5),
            stop: 98.0,
            target: Some(106.0),
            protection_generation: Some(0),
            protection_evaluated_through: None,
            stop_client_order_id: "0xstop".to_string(),
            target_client_order_id: Some("0xtarget".to_string()),
        };
        let gap_open = position.stop - 50.0;
        let candle = Candle {
            open_time: 0,
            close_time: 300_000,
            open: gap_open,
            high: gap_open + 5.0,
            low: gap_open - 10.0,
            close: gap_open - 5.0,
        };
        let fill = trigger_fill(&position, &candle, SLIPPAGE_BPS, FEE_BPS, 1.0, 1)
            .unwrap()
            .unwrap();
        let expected = gap_open * (1.0 - 2.0 / 10_000.0);
        assert!((fill.px - expected).abs() < 1e-9);
        assert_eq!(fill.price_source, "trade_ohlc");
        assert_eq!(fill.trigger_candle, candle);
    }

    #[test]
    fn partial_exit_ratio_quantizes_the_first_trigger() {
        let full = paper_exit_quantity(0.1, Some(5), None, 1.0).unwrap();
        assert_eq!(full, 0.1);
        assert!(paper_exit_quantity(0.1, None, None, 0.5).is_err());

        let half = paper_exit_quantity(0.1, Some(5), None, 0.5).unwrap();
        assert!((half - 0.05).abs() < 1e-9);

        // Later protection generations exit fully, not partially.
        let residual = paper_exit_quantity(0.05, Some(5), Some(1), 0.5).unwrap();
        assert!((residual - 0.05).abs() < 1e-9);
    }

    #[test]
    fn funding_prices_notional_at_the_settlement_close() {
        let candles = vec![
            Candle {
                open_time: 0,
                close_time: 300_000,
                open: 190.0,
                high: 205.0,
                low: 185.0,
                close: 200.0,
            },
            Candle {
                open_time: 300_000,
                close_time: 600_000,
                open: 300.0,
                high: 305.0,
                low: 295.0,
                close: 300.0,
            },
        ];
        let history = vec![FundingEntry {
            time: 300_000,
            funding_rate: 0.001,
        }];
        let charges =
            funding_charges(Direction::Long, 0.1, 0, 0, 600_000, &history, &candles).unwrap();
        assert_eq!(charges.len(), 1);
        assert_eq!(charges[0].timestamp, 300_000);
        // Settlement price is the close of the candle ending at 300_000: 200.
        assert!((charges[0].amount - 0.1 * 200.0 * 0.001).abs() < 1e-9);

        // Outside the holding window nothing is charged.
        let outside = funding_charges(
            Direction::Long,
            0.1,
            0,
            300_001,
            420_000,
            &history,
            &candles,
        )
        .unwrap();
        assert_eq!(outside.len(), 0);
    }
}
