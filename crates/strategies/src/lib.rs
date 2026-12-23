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

//! Pure strategy logic and the strategy catalog.
//!
//! Ported from `@algo-trading/strategies`. The EMA/ATR pullback strategy is
//! deterministic and broker-independent: it consumes closed candles and emits
//! a [`Signal`], with no network or exchange-specific dependencies.
//!
//! This crate is the one deliberate place the execution plane uses `f64`: the
//! reference oracle computes indicators with IEEE-754 `double` (`number` in
//! TypeScript), and zero-gap parity requires bit-identical EMA/ATR seeds.
//! Indicator values are *not* "domain, risk or journal" values
//! (`ARCHITECTURE.md` §2); the execution layer converts prices/quantities to
//! `Decimal` at the boundary.

mod descriptor;
pub mod ema_atr;
mod exits;
pub mod indicators;
mod parameters;
pub mod primitives;
pub mod regime_router;
pub mod runtime;
mod session;
mod strategy;

pub use descriptor::{descriptor_hash, ema_atr_parameter_descriptor, STRATEGY_ID};
pub use exits::{EmaCrossoverExit, ExitPosition, StrategyExitRule};
pub use indicators::{atr, ema};
pub use parameters::{
    validate_ema_atr_parameters, EmaAtrParameters, StrategyError, EMA_ATR_DEFAULTS,
};
pub use strategy::{Analysis, Direction, EmaAtrPullback, Indicators, Reason, Signal};

/// A closed candle with `f64` prices and millisecond times.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Candle {
    pub open_time: i64,
    pub close_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    /// Traded volume in base units, when supplied by the feed.
    pub volume: Option<f64>,
}
