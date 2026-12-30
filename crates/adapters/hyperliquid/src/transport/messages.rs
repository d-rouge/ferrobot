//! Classification of venue and library messages.

use super::*;

pub(super) fn note_unrecognized(inner: &Inner, message: &str) {
    const MAX_KEPT: usize = 32;
    let message = structured_venue_message(message);
    if venue_reason(&message).is_some() {
        return;
    }
    let message = summarize(&message);
    let mut kept = lock(&inner.stats.unrecognized_errors);
    if kept.len() < MAX_KEPT && !kept.contains(&message) {
        kept.push(message);
    }
}

pub(super) fn classify_reqwest(error: reqwest::Error) -> TransportError {
    if error.is_timeout() {
        TransportError::Timeout { operation: "http" }
    } else {
        TransportError::Network {
            message: error.to_string(),
        }
    }
}

/// Classify a free-form library/venue message without trusting its shape.
pub(super) fn classify_message(message: &str) -> TransportError {
    if let Some(status) = parse_http_status(message) {
        return TransportError::Http {
            status,
            body: message.to_string(),
        };
    }
    if looks_transient(message) {
        return TransportError::Network {
            message: message.to_string(),
        };
    }
    TransportError::Venue {
        message: message.to_string(),
    }
}

pub(super) fn classify_http(status: u16, body: &str) -> ExchangeError {
    if status == 429 {
        return ExchangeError::RateLimit {
            message: body.to_string(),
        };
    }
    if status >= 500 {
        return ExchangeError::VenueServer {
            message: format!("HTTP {status}: {body}"),
        };
    }
    classify_venue(body)
}

/// Extract the venue's error text from a structured JSON reply when present.
pub(super) fn structured_venue_message(message: &str) -> String {
    match serde_json::from_str::<Value>(message) {
        Ok(Value::String(text)) => text,
        Ok(Value::Object(map)) => map
            .get("error")
            .and_then(Value::as_str)
            .or_else(|| map.get("response").and_then(Value::as_str))
            .map_or_else(|| message.to_string(), str::to_string),
        _ => message.to_string(),
    }
}

/// Venue messages with a known meaning, matched in order as lowercase
/// fragments. Source: the "Error responses" and "Rate limits" pages of the
/// Hyperliquid API documentation, plus messages observed on testnet. Add a row
/// for each new message reported in [`ConnectionHealth::unrecognized_errors`].
pub(super) const VENUE_MESSAGES: &[(&str, VenueReason)] = &[
    ("rate limit", VenueReason::RateLimit),
    ("rate-limit", VenueReason::RateLimit),
    ("too many requests", VenueReason::RateLimit),
    ("too many cumulative requests", VenueReason::RateLimit),
    ("request weight", VenueReason::RateLimit),
    ("place taker orders to free up", VenueReason::RateLimit),
    ("insufficient margin", VenueReason::Margin),
    ("not enough margin", VenueReason::Margin),
    ("margin is insufficient", VenueReason::Margin),
    ("insufficient spot balance", VenueReason::Margin),
    ("price must be divisible by tick size", VenueReason::Order),
    ("order must have minimum value", VenueReason::Order),
    (
        "reduce only order would increase position",
        VenueReason::Order,
    ),
    (
        "post only order would have immediately matched",
        VenueReason::Order,
    ),
    (
        "could not immediately match against any resting orders",
        VenueReason::Order,
    ),
    ("invalid tp/sl price", VenueReason::Order),
    (
        "no liquidity available for market order",
        VenueReason::Order,
    ),
    ("order would increase open interest", VenueReason::Order),
    (
        "order rejected due to price more aggressive than oracle",
        VenueReason::Order,
    ),
    ("order price too far from oracle", VenueReason::Order),
    (
        "order would cause position to exceed margin tier limit",
        VenueReason::Order,
    ),
    (
        "order was never placed, already canceled, or filled",
        VenueReason::Order,
    ),
    ("order has invalid", VenueReason::Order),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VenueReason {
    RateLimit,
    Margin,
    Order,
}

pub(super) fn venue_reason(message: &str) -> Option<VenueReason> {
    let lower = message.to_ascii_lowercase();
    let is_status_429 = || {
        lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|token| token == "429")
    };
    VENUE_MESSAGES
        .iter()
        .find(|(fragment, _)| lower.contains(fragment))
        .map(|(_, reason)| *reason)
        .or_else(|| is_status_429().then_some(VenueReason::RateLimit))
}

/// An unlisted message is a plain, fatal refusal. Its wording is not guessed.
pub(super) fn classify_venue(message: &str) -> ExchangeError {
    let message = structured_venue_message(message);
    match venue_reason(&message) {
        Some(VenueReason::RateLimit) => ExchangeError::RateLimit { message },
        Some(VenueReason::Margin) => ExchangeError::InsufficientMargin { message },
        Some(VenueReason::Order) => ExchangeError::InvalidOrder { message },
        None => ExchangeError::Http4xx { message },
    }
}

pub(super) fn looks_transient(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("dns")
        || lower.contains("tcp")
        || lower.contains("network")
        || lower.contains("unreachable")
}

pub(super) fn parse_http_status(message: &str) -> Option<u16> {
    // Socket `post` errors carry a bare status line, for example
    // `500 Internal Server Error`. Require the matching reason phrase so that
    // a venue message starting with a number is not mistaken for a status.
    if let Some((code, reason)) = message.split_once(' ') {
        let status = code
            .parse()
            .ok()
            .and_then(|code| reqwest::StatusCode::from_u16(code).ok())
            .filter(|status| {
                status
                    .canonical_reason()
                    .is_some_and(|expected| reason.starts_with(expected))
            });
        if let Some(status) = status {
            return Some(status.as_u16());
        }
    }
    let marker = message.find("HTTP ")?;
    let rest = message.get(marker + 5..)?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.len() != 3 {
        return None;
    }
    digits.parse().ok()
}

/// Keep error/diagnostic strings bounded and single-line.
pub(super) fn summarize(message: &str) -> String {
    const MAX: usize = 512;
    let normalized: String = message
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    if normalized.chars().count() <= MAX {
        normalized
    } else {
        let mut truncated: String = normalized.chars().take(MAX).collect();
        truncated.push_str("...");
        truncated
    }
}
