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

//! Audit record types, sinks and the bounded local NDJSON spool (PR-D2).
//!
//! `strategies`, `risk-engine` and `safety` stay pure: the binary emits these
//! records at the decision and execution boundaries, and a sink persists them
//! before or alongside the operational state.

mod records;
mod sink;
mod spool;

pub use records::{
    AuditEnvelope, AuditError, AuditEvent, AuditGapRecord, AuditRecord, AuditScope, ConfigChange,
    ConfigChangedRecord, EntryReviewedRecord, ErrorClassifiedRecord, EvaluationKind,
    ExitReviewedRecord, IntentTransitionRecord, OperatorCommandRecord, OrderOutcomeKind,
    OrderOutcomeRecord, OrderSubmittedRecord, PortfolioReviewedRecord, ProtectionChangedRecord,
    ReadinessChangedRecord, ReconStateChangedRecord, StartupRecord, StrategyEvaluatedRecord,
    StrategyExitEvaluatedRecord, MAX_RECORD_BYTES, SCHEMA_VERSION,
};
pub use sink::{AuditSink, MemorySink};
pub use spool::{AuditSpool, SpoolConfig};
