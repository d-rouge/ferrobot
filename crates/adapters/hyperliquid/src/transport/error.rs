//! Transport failures and their broker-neutral meaning.

use super::*;

/// A transport failure, classified so callers can decide whether to retry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportError {
    /// The socket is not open (yet) and no fallback is available.
    NotConnected,
    /// The socket closed while the request was in flight.
    Disconnected,
    /// The request may have reached the venue but no definitive outcome is
    /// known. Never blind-retry an action with a fresh nonce; reconcile first.
    Ambiguous { message: String },
    /// Local backpressure refused the request; retry after the queue drains.
    Busy { message: String },
    /// No reply arrived before the deadline.
    Timeout { operation: &'static str },
    /// A network-level failure (DNS, TLS, connection refused, reset).
    Network { message: String },
    /// An HTTP error from the fallback transport.
    Http { status: u16, body: String },
    /// The venue rejected the request (business-level error).
    Venue { message: String },
    /// A reply could not be decoded.
    Malformed { message: String },
    /// Local signing or configuration failure.
    Signing { message: String },
    /// The connection was closed locally.
    Shutdown,
}

impl TransportError {
    pub(super) fn category(&self) -> domain::model::ConnectionFailure {
        use domain::model::ConnectionFailure;
        match self {
            Self::NotConnected => ConnectionFailure::NotConnected,
            Self::Disconnected => ConnectionFailure::Disconnected,
            Self::Ambiguous { .. } => ConnectionFailure::Ambiguous,
            Self::Busy { .. } => ConnectionFailure::Busy,
            Self::Timeout { .. } => ConnectionFailure::Timeout,
            Self::Network { .. } => ConnectionFailure::Network,
            Self::Http { .. } => ConnectionFailure::Http,
            Self::Venue { .. } => ConnectionFailure::Venue,
            Self::Malformed { .. } => ConnectionFailure::Malformed,
            Self::Signing { .. } => ConnectionFailure::Signing,
            Self::Shutdown => ConnectionFailure::Shutdown,
        }
    }

    /// Whether re-issuing the *same* request can succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::NotConnected
            | Self::Disconnected
            | Self::Timeout { .. }
            | Self::Network { .. }
            | Self::Busy { .. } => true,
            Self::Http { status, .. } => *status == 429 || *status >= 500,
            Self::Ambiguous { .. }
            | Self::Venue { .. }
            | Self::Malformed { .. }
            | Self::Signing { .. }
            | Self::Shutdown => false,
        }
    }

    /// Whether the request may have been delivered without a reply.
    ///
    /// For signed actions this is the `SUBMISSION_UNKNOWN` case: the caller must
    /// reconcile by client order id instead of resubmitting.
    pub fn is_ambiguous(&self) -> bool {
        matches!(
            self,
            Self::Ambiguous { .. } | Self::Timeout { .. } | Self::Disconnected
        )
    }

    pub(super) fn is_timeout(&self) -> bool {
        matches!(self, Self::Timeout { .. })
    }

    /// Classify a failed `send_action`. Only failures that prove the action was
    /// never queued, or that the venue refused it, are definitive.
    pub fn into_write_error(self) -> WriteError {
        let refused = match &self {
            Self::NotConnected
            | Self::Busy { .. }
            | Self::Signing { .. }
            | Self::Shutdown
            | Self::Venue { .. } => true,
            Self::Http { status, .. } => *status != 429 && (400..500).contains(status),
            Self::Ambiguous { .. }
            | Self::Disconnected
            | Self::Timeout { .. }
            | Self::Network { .. }
            | Self::Malformed { .. } => false,
        };
        let cause = match self.into_exchange_error() {
            // An order was refused, whatever words the venue used.
            ExchangeError::Http4xx { message } if refused => {
                ExchangeError::InvalidOrder { message }
            }
            cause => cause,
        };
        if refused {
            WriteError::Refused(cause)
        } else {
            WriteError::Unknown(cause)
        }
    }

    /// Map the transport failure onto the broker-agnostic error taxonomy.
    pub fn into_exchange_error(self) -> ExchangeError {
        match self {
            Self::Http { status, body } => classify_http(status, &body),
            Self::Ambiguous { message } => ExchangeError::Ambiguous { message },
            Self::Venue { message } => classify_venue(&message),
            Self::Malformed { message } => ExchangeError::Protocol { message },
            Self::Signing { message } => ExchangeError::MalformedInput { message },
            Self::Shutdown => ExchangeError::Transport {
                message: "Hyperliquid connection was closed".to_string(),
            },
            Self::Busy { message } => ExchangeError::RateLimit { message },
            Self::NotConnected => ExchangeError::Transport {
                message: "Hyperliquid websocket is not connected and no HTTP fallback is available"
                    .to_string(),
            },
            Self::Disconnected => ExchangeError::Transport {
                message: "Hyperliquid websocket disconnected before the reply arrived".to_string(),
            },
            Self::Timeout { operation } => ExchangeError::Transport {
                message: format!("Hyperliquid {operation} request timed out"),
            },
            Self::Network { message } => ExchangeError::Transport { message },
        }
    }
}

impl core::fmt::Display for TransportError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::NotConnected => f.write_str("websocket not connected"),
            Self::Disconnected => f.write_str("websocket disconnected"),
            Self::Ambiguous { message } => write!(f, "outcome unknown: {message}"),
            Self::Busy { message } => write!(f, "transport busy: {message}"),
            Self::Timeout { operation } => write!(f, "{operation} timed out"),
            Self::Network { message } => write!(f, "network error: {message}"),
            Self::Http { status, body } => write!(f, "HTTP {status}: {body}"),
            Self::Venue { message } => write!(f, "venue rejected the request: {message}"),
            Self::Malformed { message } => write!(f, "malformed reply: {message}"),
            Self::Signing { message } => write!(f, "signing failed: {message}"),
            Self::Shutdown => f.write_str("connection closed"),
        }
    }
}

impl std::error::Error for TransportError {}
