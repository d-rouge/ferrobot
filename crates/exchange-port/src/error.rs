//! Shared broker error taxonomy.
//!
//! Every adapter maps its native errors into [`ExchangeError`] so the
//! evaluation/execution layer classifies a failure by **shape, not message
//! text** (`ARCHITECTURE.md` §3). Retryable failures are retried inside the
//! validity window only; fatal failures consume the candle.

use core::fmt;

use domain::model::ConnectionFailure;
use domain::trace::{ErrorClass, ErrorShape};

/// A broker-agnostic failure, classified by shape.
///
/// The retryable/fatal split is the contract: a retryable error may be
/// re-attempted within the signal validity window, a fatal error must not be.
/// Each variant carries a human-readable message; the cause chain is exposed
/// through [`ExchangeError::cause_chain`] so an order-book outage and a bad
/// request stay distinguishable in `bot_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExchangeError {
    /// The venue reply could not be decoded (protocol/schema mismatch).
    /// Retryable: a transient server-side or version skew may recover.
    Protocol { message: String },
    /// The request may have reached the venue, but no definitive outcome is
    /// known (timeout or disconnect after submission). The caller must enter
    /// `SUBMISSION_UNKNOWN`, reconcile against the venue, and must not submit a
    /// new entry for the same intent. Not retryable as a blind retry.
    Ambiguous { message: String },
    /// HTTP 429 or a venue-reported exhausted rate budget. Retryable.
    RateLimit { message: String },
    /// Transport failure with no venue response (connection reset, timeout).
    /// Retryable.
    Transport { message: String },
    /// Venue 5xx — transient server-side failure. Retryable.
    VenueServer { message: String },
    /// A 4xx other than the specific fatal cases below. Fatal.
    Http4xx { message: String },
    /// Insufficient margin/equity for the order. Fatal.
    InsufficientMargin { message: String },
    /// Invalid order or parameter. Fatal.
    InvalidOrder { message: String },
    /// Malformed strategy/engine input, never a venue error. Fatal.
    MalformedInput { message: String },
}

impl ExchangeError {
    /// Human-readable message.
    pub fn message(&self) -> &str {
        match self {
            Self::Ambiguous { message }
            | Self::Protocol { message }
            | Self::RateLimit { message }
            | Self::Transport { message }
            | Self::VenueServer { message }
            | Self::Http4xx { message }
            | Self::InsufficientMargin { message }
            | Self::InvalidOrder { message }
            | Self::MalformedInput { message } => message,
        }
    }

    /// The failure shape, for the persisted classification.
    pub fn shape(&self) -> ErrorShape {
        match self {
            Self::Ambiguous { .. } => ErrorShape::Ambiguous,
            Self::Protocol { .. } => ErrorShape::Protocol,
            Self::RateLimit { .. } => ErrorShape::RateLimit,
            Self::Transport { .. } => ErrorShape::Transport,
            Self::VenueServer { .. } => ErrorShape::Http5xx,
            Self::Http4xx { .. } | Self::InsufficientMargin { .. } | Self::InvalidOrder { .. } => {
                ErrorShape::Http4xx
            }
            Self::MalformedInput { .. } => ErrorShape::MalformedInput,
        }
    }

    /// The failure as a public diagnostic, without the message.
    pub fn connection_failure(&self) -> ConnectionFailure {
        match self {
            Self::Ambiguous { .. } => ConnectionFailure::Ambiguous,
            Self::Protocol { .. } => ConnectionFailure::Malformed,
            Self::Transport { .. } => ConnectionFailure::Network,
            Self::RateLimit { .. } | Self::VenueServer { .. } | Self::Http4xx { .. } => {
                ConnectionFailure::Http
            }
            Self::InsufficientMargin { .. }
            | Self::InvalidOrder { .. }
            | Self::MalformedInput { .. } => ConnectionFailure::Venue,
        }
    }

    /// Retryable vs fatal, derived from the shape.
    pub fn class(&self) -> ErrorClass {
        if self.is_retryable() {
            ErrorClass::Retryable
        } else {
            ErrorClass::Fatal
        }
    }

    /// Whether the failure may be retried inside the validity window.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::RateLimit { .. }
                | Self::Transport { .. }
                | Self::VenueServer { .. }
                | Self::Protocol { .. }
        )
    }

    /// The cause chain to persist alongside the classification.
    pub fn cause_chain(&self) -> Vec<String> {
        vec![self.message().to_string()]
    }
}

impl fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message())
    }
}

impl std::error::Error for ExchangeError {}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn retryable_shapes_are_retryable() {
        assert!(ExchangeError::RateLimit {
            message: "exhausted".into()
        }
        .is_retryable());
        assert!(ExchangeError::Transport {
            message: "reset".into()
        }
        .is_retryable());
        assert!(ExchangeError::VenueServer {
            message: "503".into()
        }
        .is_retryable());
        assert!(ExchangeError::Protocol {
            message: "bad json".into()
        }
        .is_retryable());
    }

    #[test]
    fn fatal_shapes_are_not_retryable() {
        for err in [
            ExchangeError::Ambiguous {
                message: "outcome unknown".into(),
            },
            ExchangeError::Http4xx {
                message: "bad".into(),
            },
            ExchangeError::InsufficientMargin {
                message: "margin".into(),
            },
            ExchangeError::InvalidOrder {
                message: "order".into(),
            },
            ExchangeError::MalformedInput {
                message: "input".into(),
            },
        ] {
            assert!(!err.is_retryable());
            assert_eq!(err.class(), ErrorClass::Fatal);
        }
    }

    #[test]
    fn shapes_map_to_the_parity_schema() {
        assert_eq!(
            ExchangeError::Ambiguous {
                message: String::new()
            }
            .shape(),
            ErrorShape::Ambiguous
        );
        assert_eq!(
            ExchangeError::RateLimit {
                message: String::new()
            }
            .shape(),
            ErrorShape::RateLimit
        );
        assert_eq!(
            ExchangeError::Transport {
                message: String::new()
            }
            .shape(),
            ErrorShape::Transport
        );
        assert_eq!(
            ExchangeError::VenueServer {
                message: String::new()
            }
            .shape(),
            ErrorShape::Http5xx
        );
        assert_eq!(
            ExchangeError::MalformedInput {
                message: String::new()
            }
            .shape(),
            ErrorShape::MalformedInput
        );
    }
}
