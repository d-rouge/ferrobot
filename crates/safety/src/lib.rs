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

//! Execution safety state machine.
//!
//! Ported from `sampleBot/src/safety/reconciliation.service.ts`. The
//! [`classify`] function is the exchange-first reconciliation core: it derives
//! exposure from the venue position and open protective orders, compares the
//! journal against that verified view, and never reports a flat account from
//! the journal alone (`ARCHITECTURE.md` §4, S5–S6).

use core::fmt;

use domain::model::OrderSide;
use domain::quantity::quantity_tolerance;
use domain::trace::Direction;
use serde::{Deserialize, Serialize};

mod runtime;
pub use runtime::{
    EntryIntent, IntentState, OrderObservation, OwnershipLease, ProtectionOrderGeneration,
    Readiness, ReconciliationRecord, RiskIntent, RiskIntentState, RuntimeConfig, RuntimeState,
};

/// A journal-derived open position (the subset reconciliation needs).
#[derive(Debug, Clone, PartialEq)]
pub struct LedgerPosition {
    pub quantity: f64,
    pub direction: Direction,
    pub size_decimals: Option<u8>,
    pub stop: f64,
    pub target: Option<f64>,
    /// Trigger prices actually sent to the venue, when they differ from the
    /// strategy levels after venue price rounding.
    pub stop_trigger: Option<f64>,
    pub target_trigger: Option<f64>,
    /// Venue price tick used to validate rounded triggers.
    pub price_tick_size: Option<f64>,
    pub protective_client_order_ids: Vec<String>,
}

/// One resting venue order, used to verify protective coverage.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenOrderSnapshot {
    pub client_order_id: String,
    pub side: OrderSide,
    pub size: f64,
    pub reduce_only: bool,
    pub is_trigger: bool,
    pub trigger_price: Option<f64>,
}

/// Classified exposure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExposureStatus {
    Flat,
    Protected,
    DegradedProtected,
    Unprotected,
    Unverified,
    Diverged,
}

impl ExposureStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Flat => "FLAT",
            Self::Protected => "PROTECTED",
            Self::DegradedProtected => "DEGRADED_PROTECTED",
            Self::Unprotected => "UNPROTECTED",
            Self::Unverified => "UNVERIFIED",
            Self::Diverged => "DIVERGED",
        }
    }
}

/// Which side of the protection is covered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Protection {
    pub stop: bool,
    pub target: bool,
}

/// The reconciliation result for one cycle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExposureSnapshot {
    pub status: ExposureStatus,
    pub venue_size: Option<f64>,
    pub journal_size: Option<f64>,
    pub protection: Protection,
    /// Venue position is flat while the journal still records an open trade.
    pub accounting_pending: bool,
    /// Open protective orders were read successfully from the venue.
    pub orders_verified: bool,
    /// Open orders remain on an account whose venue position is flat.
    pub residual_orders: bool,
    pub detail: String,
}

impl ExposureSnapshot {
    /// Only a verified, flat, settled account with no residual orders may
    /// admit new entries without another reconciliation.
    pub fn permits_entries(&self) -> bool {
        self.status == ExposureStatus::Flat
            && !self.accounting_pending
            && self.orders_verified
            && !self.residual_orders
    }

    /// Scope changes (market/mode/strategy) require the same verified flat
    /// state as entries: flat venue and journal, verified orders and no
    /// residual orders.
    pub fn permits_scope_change(&self) -> bool {
        self.permits_entries()
    }

    pub fn entry_block_reason(&self) -> Option<&'static str> {
        if self.permits_entries() {
            return None;
        }
        if self.accounting_pending {
            Some("accounting_pending")
        } else if self.residual_orders {
            Some("residual_orders")
        } else if !self.orders_verified {
            Some("protection_lookup_failed")
        } else {
            match self.status {
                ExposureStatus::Flat | ExposureStatus::Protected => {
                    Some("position_or_scope_unverified")
                }
                ExposureStatus::DegradedProtected => Some("protection_degraded"),
                ExposureStatus::Unprotected => Some("unprotected"),
                ExposureStatus::Unverified => Some("exposure_unverified"),
                ExposureStatus::Diverged => Some("exposure_diverged"),
            }
        }
    }
}

/// Inputs to [`classify`], mirroring the reference's `classify(input)`.
#[derive(Debug, Clone, PartialEq)]
pub struct ClassifyInput {
    /// `None` when the venue read failed (paired with `venue_error`).
    pub venue_size: Option<f64>,
    pub venue_error: Option<String>,
    /// Whether journal replay succeeded (independent of "flat").
    pub ledger_available: bool,
    pub journal_position: Option<LedgerPosition>,
    pub db_error: Option<String>,
    /// `None` when the protective-order lookup failed.
    pub open_orders: Option<Vec<OpenOrderSnapshot>>,
}

fn signed(position: &LedgerPosition) -> f64 {
    position.quantity
        * if position.direction == Direction::Long {
            1.0
        } else {
            -1.0
        }
}

/// Exchange-first exposure classification (see `reconciliation.service.ts`).
pub fn classify(input: &ClassifyInput) -> ExposureSnapshot {
    let orders_verified = input.open_orders.is_some();
    if let Some(venue_error) = &input.venue_error {
        return ExposureSnapshot {
            status: ExposureStatus::Unverified,
            venue_size: None,
            journal_size: input.journal_position.as_ref().map(signed),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified: false,
            residual_orders: false,
            detail: format!("venue_unavailable: {venue_error}"),
        };
    }
    if !input.ledger_available {
        return ExposureSnapshot {
            status: ExposureStatus::Unverified,
            venue_size: input.venue_size,
            journal_size: None,
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified: false,
            residual_orders: false,
            detail: format!(
                "journal_unavailable: {}",
                input.db_error.as_deref().unwrap_or("unknown")
            ),
        };
    }

    let venue_size = match input.venue_size {
        Some(size) => size,
        None => {
            // Unreachable in the reference (venue_error would have returned),
            // but kept total so a None venue size never reads as flat.
            return ExposureSnapshot {
                status: ExposureStatus::Unverified,
                venue_size: None,
                journal_size: input.journal_position.as_ref().map(signed),
                protection: Protection::default(),
                accounting_pending: false,
                orders_verified: false,
                residual_orders: false,
                detail: "venue_unavailable".to_string(),
            };
        }
    };

    let Some(position) = &input.journal_position else {
        if venue_size == 0.0 {
            let (orders_verified, residual_orders, detail) = match &input.open_orders {
                Some(orders) if orders.is_empty() => (true, false, "flat"),
                Some(_) => (true, true, "residual_orders_while_flat"),
                None => (false, false, "order_lookup_failed"),
            };
            return ExposureSnapshot {
                status: ExposureStatus::Flat,
                venue_size: Some(venue_size),
                journal_size: Some(0.0),
                protection: Protection::default(),
                accounting_pending: false,
                orders_verified,
                residual_orders,
                detail: detail.to_string(),
            };
        }
        return ExposureSnapshot {
            status: ExposureStatus::Diverged,
            venue_size: Some(venue_size),
            journal_size: Some(0.0),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified,
            residual_orders: false,
            detail: "exchange_exposure_without_journal_position".to_string(),
        };
    };

    if venue_size == 0.0 {
        let (orders_verified, residual_orders) = match &input.open_orders {
            Some(orders) => (true, !orders.is_empty()),
            None => (false, false),
        };
        return ExposureSnapshot {
            status: ExposureStatus::Flat,
            venue_size: Some(venue_size),
            journal_size: Some(signed(position)),
            protection: Protection::default(),
            accounting_pending: true,
            orders_verified,
            residual_orders,
            detail: "venue_flat_journal_open_pending_accounting".to_string(),
        };
    }

    let journal_size = signed(position);
    let Some(size_decimals) = position.size_decimals else {
        return ExposureSnapshot {
            status: ExposureStatus::Unverified,
            venue_size: Some(venue_size),
            journal_size: Some(journal_size),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified,
            residual_orders: false,
            detail: "missing_size_precision".to_string(),
        };
    };
    let tolerance = quantity_tolerance(size_decimals);
    if venue_size.signum() != journal_size.signum() || (venue_size - journal_size).abs() > tolerance
    {
        return ExposureSnapshot {
            status: ExposureStatus::Diverged,
            venue_size: Some(venue_size),
            journal_size: Some(journal_size),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified,
            residual_orders: false,
            detail: if venue_size.abs() > journal_size.abs() {
                "exchange_exposure_exceeds_journal".to_string()
            } else {
                "partial_reduction_pending_accounting".to_string()
            },
        };
    }

    let protective = &position.protective_client_order_ids;
    if protective.len() != 1 + usize::from(position.target.is_some()) {
        return ExposureSnapshot {
            status: ExposureStatus::Unprotected,
            venue_size: Some(venue_size),
            journal_size: Some(journal_size),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified,
            residual_orders: false,
            detail: "journal_position_has_no_registered_protection".to_string(),
        };
    }

    let Some(open) = &input.open_orders else {
        return ExposureSnapshot {
            status: ExposureStatus::Unverified,
            venue_size: Some(venue_size),
            journal_size: Some(journal_size),
            protection: Protection::default(),
            accounting_pending: false,
            orders_verified: false,
            residual_orders: false,
            detail: "protection_lookup_failed".to_string(),
        };
    };

    let stop_price = position.stop_trigger.unwrap_or(position.stop);
    let target_price = position.target_trigger.or(position.target);
    let stop = protective
        .first()
        .map(|id| covered(open, id, stop_price, position, venue_size, size_decimals))
        .unwrap_or(false);
    let target = target_price
        .zip(protective.get(1))
        .is_some_and(|(price, id)| covered(open, id, price, position, venue_size, size_decimals));
    let protected = stop && (position.target.is_none() || target);
    ExposureSnapshot {
        status: if protected {
            ExposureStatus::Protected
        } else if stop {
            ExposureStatus::DegradedProtected
        } else {
            ExposureStatus::Unprotected
        },
        venue_size: Some(venue_size),
        journal_size: Some(journal_size),
        protection: Protection { stop, target },
        accounting_pending: false,
        orders_verified: true,
        residual_orders: false,
        detail: if protected {
            "verified".to_string()
        } else if stop {
            "target_missing".to_string()
        } else {
            "stop_missing".to_string()
        },
    }
}

fn covered(
    open: &[OpenOrderSnapshot],
    client_order_id: &str,
    intended_price: f64,
    position: &LedgerPosition,
    venue_size: f64,
    size_decimals: u8,
) -> bool {
    let Some(order) = open
        .iter()
        .find(|candidate| candidate.client_order_id == client_order_id)
    else {
        return false;
    };
    if !order.reduce_only || !order.is_trigger || order.trigger_price.is_none() {
        return false;
    }
    let expected_side = if position.direction == Direction::Long {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    if order.side != expected_side {
        return false;
    }
    if !venue_size.is_finite()
        || !order.size.is_finite()
        || order.size <= 0.0
        || !intended_price.is_finite()
        || intended_price <= 0.0
    {
        return false;
    }
    let tolerance = quantity_tolerance(size_decimals);
    if order.size + tolerance < venue_size.abs() {
        return false;
    }
    let trigger = order.trigger_price.unwrap_or(0.0);
    if !trigger.is_finite() || trigger <= 0.0 {
        return false;
    }
    let price_tolerance = match position.price_tick_size {
        Some(tick) if tick.is_finite() && tick > 0.0 => tick + 1e-9,
        _ => (intended_price.abs() * 1e-6).max(1e-9),
    };
    (trigger - intended_price).abs() <= price_tolerance
}

/// A reconciliation classification failure (reserved for future invariant
/// checks; `classify` itself is total).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafetyError(pub String);

impl fmt::Display for SafetyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SafetyError {}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;

    fn position() -> LedgerPosition {
        LedgerPosition {
            quantity: 0.1,
            direction: Direction::Long,
            size_decimals: Some(5),
            stop: 98.0,
            target: Some(106.0),
            stop_trigger: None,
            target_trigger: None,
            price_tick_size: None,
            protective_client_order_ids: vec!["0xstop".to_string(), "0xtarget".to_string()],
        }
    }

    fn orders() -> Vec<OpenOrderSnapshot> {
        vec![
            OpenOrderSnapshot {
                client_order_id: "0xstop".to_string(),
                side: OrderSide::Sell,
                size: 0.1,
                reduce_only: true,
                is_trigger: true,
                trigger_price: Some(98.0),
            },
            OpenOrderSnapshot {
                client_order_id: "0xtarget".to_string(),
                side: OrderSide::Sell,
                size: 0.1,
                reduce_only: true,
                is_trigger: true,
                trigger_price: Some(106.0),
            },
        ]
    }

    fn input() -> ClassifyInput {
        ClassifyInput {
            venue_size: Some(0.1),
            venue_error: None,
            ledger_available: true,
            journal_position: Some(position()),
            db_error: None,
            open_orders: Some(orders()),
        }
    }

    #[test]
    fn verified_stop_covers_a_position_with_no_resting_target() {
        let mut input = input();
        let position = input.journal_position.as_mut().unwrap();
        position.target = None;
        position.protective_client_order_ids.truncate(1);
        input.open_orders.as_mut().unwrap().truncate(1);
        let result = classify(&input);
        assert_eq!(result.status, ExposureStatus::Protected);
        assert!(result.protection.stop);
        assert!(!result.protection.target);
        input.open_orders = Some(Vec::new());
        assert_eq!(classify(&input).status, ExposureStatus::Unprotected);
    }

    #[test]
    fn both_flat_is_flat() {
        let input = ClassifyInput {
            venue_size: Some(0.0),
            journal_position: None,
            open_orders: None,
            ..input()
        };
        assert_eq!(classify(&input).status, ExposureStatus::Flat);
    }

    #[test]
    fn venue_read_failure_is_unverified() {
        let input = ClassifyInput {
            venue_size: None,
            venue_error: Some("down".to_string()),
            ..input()
        };
        assert_eq!(classify(&input).status, ExposureStatus::Unverified);
    }

    #[test]
    fn db_failure_is_unverified() {
        let input = ClassifyInput {
            ledger_available: false,
            db_error: Some("down".to_string()),
            journal_position: None,
            ..input()
        };
        assert_eq!(classify(&input).status, ExposureStatus::Unverified);
    }

    #[test]
    fn venue_flat_journal_open_is_pending_accounting() {
        let input = ClassifyInput {
            venue_size: Some(0.0),
            ..input()
        };
        let snapshot = classify(&input);
        assert_eq!(snapshot.status, ExposureStatus::Flat);
        assert_eq!(
            snapshot.detail,
            "venue_flat_journal_open_pending_accounting"
        );
    }

    #[test]
    fn matched_protection_is_protected() {
        assert_eq!(classify(&input()).status, ExposureStatus::Protected);
    }

    #[test]
    fn missing_target_is_degraded() {
        let mut input = input();
        input.open_orders = Some(vec![orders()[0].clone()]);
        let snapshot = classify(&input);
        assert_eq!(snapshot.status, ExposureStatus::DegradedProtected);
        assert_eq!(snapshot.detail, "target_missing");
    }

    #[test]
    fn no_registered_protection_is_unprotected() {
        let mut input = input();
        input
            .journal_position
            .as_mut()
            .unwrap()
            .protective_client_order_ids = vec![];
        let snapshot = classify(&input);
        assert_eq!(snapshot.status, ExposureStatus::Unprotected);
        assert_eq!(
            snapshot.detail,
            "journal_position_has_no_registered_protection"
        );
    }

    #[test]
    fn size_mismatch_is_diverged() {
        let mut input = input();
        input.venue_size = Some(0.2);
        assert_eq!(classify(&input).status, ExposureStatus::Diverged);
    }

    #[test]
    fn flat_exposure_requires_verified_orders_and_no_pending_accounting() {
        let mut base = input();
        base.journal_position = None;
        base.venue_size = Some(0.0);
        base.open_orders = Some(Vec::new());
        let flat = classify(&base);
        assert!(flat.permits_entries());
        assert_eq!(flat.entry_block_reason(), None);

        base.open_orders = None;
        let unverified = classify(&base);
        assert!(!unverified.permits_entries());
        assert_eq!(
            unverified.entry_block_reason(),
            Some("protection_lookup_failed")
        );

        base.open_orders = Some(orders());
        let residual = classify(&base);
        assert!(residual.residual_orders);
        assert_eq!(residual.entry_block_reason(), Some("residual_orders"));

        let mut pending = input();
        pending.open_orders = Some(Vec::new());
        pending.journal_position = Some(position());
        pending.venue_size = Some(0.0);
        let snapshot = classify(&pending);
        assert_eq!(snapshot.status, ExposureStatus::Flat);
        assert!(snapshot.accounting_pending);
        assert!(!snapshot.permits_entries());
        assert_eq!(snapshot.entry_block_reason(), Some("accounting_pending"));
    }

    #[test]
    fn malformed_nonfinite_triggers_and_sizes_are_not_covered() {
        let mut input = input();
        input.open_orders.as_mut().unwrap()[0].trigger_price = Some(f64::NAN);
        assert_eq!(classify(&input).status, ExposureStatus::Unprotected);
        let mut input = self::input();
        input.open_orders.as_mut().unwrap()[0].size = f64::INFINITY;
        let snapshot = classify(&input);
        assert!(!snapshot.protection.stop);
        assert!(!snapshot.permits_entries());
        input.open_orders.as_mut().unwrap()[0].size = 0.0;
        assert_eq!(classify(&input).status, ExposureStatus::Unprotected);
    }

    #[test]
    fn rounded_venue_trigger_uses_price_tick_and_sent_price() {
        let mut input = input();
        let position = input.journal_position.as_mut().unwrap();
        position.stop = 98.0;
        position.stop_trigger = Some(98.01);
        position.price_tick_size = Some(0.01);
        let stop = &mut input.open_orders.as_mut().unwrap()[0];
        stop.trigger_price = Some(98.0);
        let snapshot = classify(&input);
        assert!(snapshot.protection.stop, "{snapshot:?}");
        assert_eq!(snapshot.status, ExposureStatus::Protected);
    }
    #[test]
    fn missing_size_precision_is_unverified_and_does_not_permit_entries() {
        let mut input = input();
        input.journal_position.as_mut().unwrap().size_decimals = None;
        let snapshot = classify(&input);
        assert_eq!(snapshot.status, ExposureStatus::Unverified);
        assert_eq!(snapshot.detail, "missing_size_precision");
        assert!(!snapshot.permits_entries());
    }
}
