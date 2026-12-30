//! Local request budget and documented request weights.

use super::*;

/// A weighted token bucket for venue request limits.
pub(super) struct TokenBucket {
    pub(super) capacity: f64,
    pub(super) refill_per_second: f64,
    pub(super) tokens: f64,
    pub(super) last: std::time::Instant,
}

impl TokenBucket {
    pub(super) fn new(capacity: f64, refill_per_second: f64) -> Self {
        Self {
            capacity,
            refill_per_second,
            tokens: capacity,
            last: std::time::Instant::now(),
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.capacity > 0.0 && self.refill_per_second > 0.0
    }

    pub(super) fn refill(&mut self, now: std::time::Instant) {
        if !self.enabled() {
            return;
        }
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_per_second).min(self.capacity);
        self.last = now;
    }

    /// Try to take `weight` tokens; returns the wait when insufficient.
    pub(super) fn try_take(&mut self, weight: f64) -> Option<Duration> {
        if !self.enabled() {
            return None;
        }
        self.refill(std::time::Instant::now());
        if self.tokens >= weight {
            self.tokens -= weight;
            None
        } else {
            let missing = weight - self.tokens;
            Some(
                Duration::try_from_secs_f64(missing / self.refill_per_second)
                    .unwrap_or(Duration::MAX),
            )
        }
    }

    /// Charge a response-dependent surcharge after the venue has sent it.
    /// A negative balance delays later requests until the debt is repaid.
    pub(super) fn charge_response(&mut self, weight: f64) {
        if self.enabled() && weight > 0.0 {
            self.refill(std::time::Instant::now());
            self.tokens -= weight;
        }
    }
}

/// Base weight for an `/info` request. Response-size surcharges are not
/// included because they are known only after the venue has replied.
pub(super) fn info_weight(body: &Value) -> f64 {
    match body.get("type").and_then(Value::as_str) {
        Some("clearinghouseState")
        | Some("spotClearinghouseState")
        | Some("exchangeStatus")
        | Some("orderStatus")
        | Some("l2Book")
        | Some("allMids") => 2.0,
        Some("userRole") => 60.0,
        _ => 20.0,
    }
}

/// Conservatively round response-size surcharges up to the next group. An
/// incomplete or lost response cannot be charged because its size is unknown.
pub(super) fn info_response_weight(body: &Value, response: &Value) -> f64 {
    let group = match body.get("type").and_then(Value::as_str) {
        Some("candleSnapshot") => 60,
        Some(
            "recentTrades"
            | "historicalOrders"
            | "userFills"
            | "userFillsByTime"
            | "fundingHistory"
            | "userFunding"
            | "nonUserFundingUpdates"
            | "twapHistory"
            | "userTwapSliceFills"
            | "userTwapSliceFillsByTime"
            | "delegatorHistory"
            | "delegatorRewards"
            | "validatorStats",
        ) => 20,
        _ => return 0.0,
    };
    response
        .as_array()
        .map_or(0.0, |items| items.len().div_ceil(group) as f64)
}

/// Exchange requests cost one plus one per full group of 40 batch items.
pub(super) fn action_weight(action: &Action) -> f64 {
    let length = match action {
        Action::Order(batch) => batch.orders.len(),
        Action::Cancel(batch) => batch.cancels.len(),
        Action::CancelByCloid(batch) => batch.cancels.len(),
        Action::BatchModify(batch) => batch.modifies.len(),
        _ => 0,
    };
    1.0 + (length / 40) as f64
}
