//! The EMA/ATR parameter descriptor and its canonical hash.
//!
//! Mirrors `@algo-trading/strategies` `parameters.ts` (`emaAtrParameterDescriptor`)
//! and `canonical-json.ts` (`jsonHash`). The descriptor hash is the SHA-256 of
//! the recursively key-sorted canonical JSON, and is the `descriptor_hash`
//! carried by the trace `SIGNAL` event on both sides.

use core::fmt::Write as _;

use sha2::{Digest, Sha256};

/// The parameter descriptor, matching `emaAtrParameterDescriptor`.
pub fn ema_atr_parameter_descriptor() -> serde_json::Value {
    serde_json::json!({
        "schema": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "fastPeriod": {
                    "type": "integer", "title": "Fast EMA period",
                    "minimum": 2, "maximum": 49, "default": 20,
                },
                "slowPeriod": {
                    "type": "integer", "title": "Slow EMA period",
                    "minimum": 3, "maximum": 200, "default": 50,
                },
                "signalPeriod": {
                    "type": "integer", "title": "Entry EMA period",
                    "minimum": 2, "maximum": 100, "default": 20,
                },
                "atrPeriod": {
                    "type": "integer", "title": "ATR period",
                    "minimum": 2, "maximum": 100, "default": 14,
                },
                "trendTimeframe": {
                    "type": "string", "title": "Trend timeframe",
                    "enum": ["15m"], "default": "15m",
                },
                "entryTimeframe": {
                    "type": "string", "title": "Entry timeframe",
                    "enum": ["5m"], "default": "5m",
                },
            },
            "required": [
                "fastPeriod", "slowPeriod", "signalPeriod", "atrPeriod",
                "trendTimeframe", "entryTimeframe",
            ],
        },
        "constraints": [{
            "left": "slowPeriod", "operator": "gt", "right": "fastPeriod",
            "code": "slow_period_must_exceed_fast",
            "message": "Slow period must exceed fast period.",
        }],
        "order": [
            "fastPeriod", "slowPeriod", "signalPeriod", "atrPeriod",
            "trendTimeframe", "entryTimeframe",
        ],
        "units": {
            "fastPeriod": "bars", "slowPeriod": "bars",
            "signalPeriod": "bars", "atrPeriod": "bars",
        },
    })
}

/// Canonical JSON: keys sorted recursively, primitives via `JSON.stringify`.
fn canonical_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::String(value) => {
            serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
        }
        serde_json::Value::Array(items) => {
            let inner: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", inner.join(","))
        }
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable();
            let inner: Vec<String> = keys
                .iter()
                .map(|key| {
                    let encoded_key =
                        serde_json::to_string(key).unwrap_or_else(|_| "null".to_string());
                    let value = map
                        .get(*key)
                        .map(canonical_json)
                        .unwrap_or_else(|| "null".to_string());
                    format!("{encoded_key}:{value}")
                })
                .collect();
            format!("{{{}}}", inner.join(","))
        }
    }
}

/// SHA-256 of the canonical descriptor JSON, hex-encoded.
pub fn descriptor_hash() -> String {
    let json = canonical_json(&ema_atr_parameter_descriptor());
    let digest = Sha256::digest(json.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// The strategy id for the installed catalog.
pub const STRATEGY_ID: &str = "ema-atr-pullback";

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn descriptor_hash_matches_the_reference() {
        // Computed by the reference `descriptorHash(emaAtrParameterDescriptor)`.
        assert_eq!(
            descriptor_hash(),
            "bcaef6a5200e700823ec7978d1f970881e538e0f72746505d7c773741ec4d02e"
        );
    }
}
