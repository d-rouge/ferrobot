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

//! `domain`: normalized types and the `trace/v1` parity schema.
//!
//! This crate is the L0 layer of the workspace. It owns the data vocabulary
//! shared by the strategy, risk, safety, journal and adapter crates, plus the
//! canonical event record used by the reproducible gap harness
//! (`ARCHITECTURE.md` §15).
//!
//! Two invariants matter here:
//!
//! 1. Operational and trace prices and quantities are [`Decimal`] and
//!    serialize to JSON as **strings** for exact comparison. The [`strategy`]
//!    contract uses `f64` for strategy math, with prices converted to
//!    instrument-rounded decimals at the risk boundary.
//! 2. The trace schema is the cross-language contract: the Rust types in
//!    [`trace`] and the JSON Schema in `schema/trace-v1.schema.json` must stay
//!    in lockstep, and a test enforces that.

pub mod model;
pub mod precision;
pub mod quantity;
pub mod strategy;
pub mod trace;

pub use rust_decimal::Decimal;
pub use rust_decimal::RoundingStrategy as DecimalRounding;

// Re-export the operational model so callers can write `domain::Symbol`, etc.
pub use model::{
    AccountSnapshot, AccountState, Balance, BookLevel, Candle, ClientOrderFill, ClientOrderId,
    Fill, FillTotals, FundingCharge, InstrumentInfo, MarketQuote, NewOrder, OpenOrderSnapshot,
    OrderAck, OrderId, OrderSide, Position, Protection, ProtectionLeg, ProtectionOrderIds,
    ProtectionRequest, ProtectiveFill, RiskExit, StrategyExit, Symbol, Timestamp,
};
