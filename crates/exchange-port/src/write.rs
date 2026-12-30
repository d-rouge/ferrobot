//! Outcome of a failed order write.

use core::fmt;

use crate::ExchangeError;

/// Why an order write returned no confirmed result.
///
/// A read that fails can simply be repeated. An order write cannot, so its
/// error states whether the request may have taken effect. There is no
/// conversion from [`ExchangeError`]: every adapter must choose a variant at
/// each failure point, and `?` on a plain error does not compile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteError {
    /// Nothing from this request can execute or rest on the venue. It was
    /// stopped before submission, or the venue definitively declined it.
    Refused(ExchangeError),
    /// The request may have taken effect, in full or in part. Reconcile by
    /// client order id before any new submission for the same intent.
    Unknown(ExchangeError),
}

impl WriteError {
    /// An unknown outcome described by `message`.
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::Unknown(ExchangeError::Ambiguous {
            message: message.into(),
        })
    }

    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown(_))
    }

    /// The underlying failure, for diagnostics. Its retryable flag says
    /// nothing about whether the write took effect.
    pub fn cause(&self) -> &ExchangeError {
        match self {
            Self::Refused(cause) | Self::Unknown(cause) => cause,
        }
    }

    /// Lower into the general taxonomy. An unknown outcome always becomes
    /// `Ambiguous`, so it can never look retryable.
    pub fn into_exchange_error(self) -> ExchangeError {
        match self {
            Self::Refused(cause) | Self::Unknown(cause @ ExchangeError::Ambiguous { .. }) => cause,
            Self::Unknown(cause) => ExchangeError::Ambiguous {
                message: cause.message().to_string(),
            },
        }
    }
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(cause) => write!(f, "refused: {cause}"),
            Self::Unknown(cause) => write!(f, "outcome unknown: {cause}"),
        }
    }
}

impl std::error::Error for WriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_outcome_never_lowers_to_a_retryable_error() {
        let cause = ExchangeError::Transport {
            message: "reply lost".into(),
        };
        assert!(cause.is_retryable());
        let lowered = WriteError::Unknown(cause.clone()).into_exchange_error();
        assert!(matches!(lowered, ExchangeError::Ambiguous { .. }));
        assert!(!lowered.is_retryable());
        assert_eq!(lowered.message(), cause.message());
        assert_eq!(
            WriteError::Refused(cause.clone()).into_exchange_error(),
            cause
        );
    }
}
