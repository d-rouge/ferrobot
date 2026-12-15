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

//! Paper fill model, hourly funding, and the exit cursor.
//!
//! Ported from `sampleBot/src/execution/paper-venue.ts` and
//! `sampleBot/src/safety/quantity.ts`. The paper broker is a deterministic
//! simulator: it never signs or sends an order, and it walks the observed book
//! inside the slippage band for a size-weighted fill.
//!
//! Like the reference implementation, the numeric core uses `f64` (the oracle's
//! `number` type) with floor-to-grid quantity quantization, so a paper fill
//! reproduces the reference bit-for-bit. Prices and quantities are converted to
//! `Decimal` at the trace/execution boundary, not inside this module.

mod fill;
mod quantity;
mod venue;

pub use fill::{
    execute_ioc, exit_price, funding_charges, paper_exit_quantity, trigger_fill, BookLevel, Candle,
    Fill, FillError, FundingCharge, FundingEntry, LedgerPosition, MarketQuote, ProtectiveFill,
};
pub use quantity::{quantities_match, quantity_quantum, quantity_tolerance, quantize_quantity};
pub use venue::{
    PaperAccountBasis, PaperConfig, PaperExitOutcome, PaperLedger, PaperRiskExitOutcome, PaperVenue,
};
