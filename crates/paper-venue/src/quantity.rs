//! Re-export of the shared exchange quantity-precision helpers.
//!
//! These live in `domain::quantity` (L0) so every L2 crate — paper venue, risk
//! sizing and safety reconciliation — uses the identical grid rules.

pub use domain::quantity::{
    quantities_match, quantity_quantum, quantity_tolerance, quantize_quantity, QuantityError,
};
