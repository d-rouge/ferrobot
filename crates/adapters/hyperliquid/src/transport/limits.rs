//! Local request budget and documented request weights.

use super::*;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// The venue allows a weight of 1,200 per minute and IP address. The worst
/// minute spends the full bucket, its refill and the credit: exactly that.
const HOST_BURST: f64 = 500.0;
const HOST_PER_SECOND: f64 = 10.0;
/// For the few requests that a person is waiting for.
const HOST_CREDIT: f64 = 100.0;

impl ConnectionConfig {
    /// Keep the processes of this host, which name the same file, within the
    /// request limit of its address.
    pub fn sharing_budget(file: PathBuf) -> Self {
        Self {
            rate_limit_capacity: HOST_BURST,
            rate_limit_refill_per_second: HOST_PER_SECOND,
            rate_limit_file: Some(file),
            ..Self::default()
        }
    }
}

/// A weighted token bucket for venue request limits. The venue counts requests
/// per IP address, so the processes of one host can keep it in a shared file.
pub(crate) struct TokenBucket {
    pub(super) capacity: f64,
    pub(super) refill_per_second: f64,
    pub(super) tokens: f64,
    pub(super) last: std::time::Instant,
    pub(super) shared: Option<File>,
    /// Taken in advance for a sequence that must not be held up halfway.
    pub(super) prepaid: f64,
}

impl TokenBucket {
    pub(super) fn new(capacity: f64, refill_per_second: f64) -> Self {
        Self {
            capacity,
            refill_per_second,
            tokens: capacity,
            last: std::time::Instant::now(),
            shared: None,
            prepaid: 0.0,
        }
    }

    /// Set `weight` aside for the next requests of this process, if it is there.
    /// A smaller bucket gives all it holds.
    pub(super) fn prepay(&mut self, weight: f64) -> bool {
        self.refund();
        let weight = weight.min(self.capacity);
        let paid = self.try_take(weight).is_none();
        if paid && self.enabled() {
            self.prepaid = weight;
        }
        paid
    }

    pub(super) fn refund(&mut self) {
        let unused = std::mem::take(&mut self.prepaid);
        if unused > 0.0 {
            self.update(|bucket| {
                bucket.refill(std::time::Instant::now());
                bucket.tokens = (bucket.tokens + unused).min(bucket.capacity);
            });
        }
    }

    /// Keep the balance in this file, used by every process that opens it.
    pub(super) fn share(mut self, path: &Path) -> std::io::Result<Self> {
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        self.shared = Some(file);
        Ok(self)
    }

    /// Run `change` on the shared balance. Should the file fail, the balance of
    /// this process alone still limits it.
    fn update<T>(&mut self, change: impl FnOnce(&mut Self) -> T) -> T {
        let Some(file) = self.shared.take() else {
            return change(self);
        };
        let locked = file.lock().is_ok();
        if locked {
            self.load(&file);
        }
        let result = change(self);
        if locked {
            let _ = self.store(&file);
            let _ = file.unlock();
        }
        self.shared = Some(file);
        result
    }

    /// The balance and the time it was written, both little endian. An empty,
    /// damaged or future record leaves the balance of this process in force.
    fn load(&mut self, mut file: &File) {
        let mut record = [0_u8; 16];
        if file.seek(SeekFrom::Start(0)).is_err() || file.read_exact(&mut record).is_err() {
            return;
        }
        let bits = u128::from_le_bytes(record);
        let tokens = f64::from_bits(bits as u64);
        let written = Duration::from_millis((bits >> 64) as u64);
        let age = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|now| now.checked_sub(written));
        let (true, Some(age)) = (tokens.is_finite(), age) else {
            return;
        };
        self.tokens = (tokens + age.as_secs_f64() * self.refill_per_second).min(self.capacity);
        self.last = std::time::Instant::now();
    }

    fn store(&self, mut file: &File) -> std::io::Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(std::io::Error::other)?;
        let record = u128::from(self.tokens.to_bits()) | (now.as_millis() << 64);
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&record.to_le_bytes())
    }

    /// How full the bucket is, from 0 to 1. An unlimited one is always full.
    pub(super) fn available(&mut self) -> f64 {
        if !self.enabled() {
            return 1.0;
        }
        self.update(|bucket| {
            bucket.refill(std::time::Instant::now());
            (bucket.tokens / bucket.capacity).max(0.0)
        })
    }

    /// The bucket shared by the processes of this host.
    pub(crate) fn of_host(file: &Path) -> std::io::Result<Self> {
        Self::new(HOST_BURST, HOST_PER_SECOND).share(file)
    }

    /// Spend now if the bucket and the credit allow it.
    pub(crate) fn spend(&mut self, weight: f64) -> bool {
        self.update(|bucket| {
            bucket.refill(std::time::Instant::now());
            let enough = bucket.tokens + HOST_CREDIT >= weight;
            if enough {
                bucket.tokens -= weight;
            }
            enough
        })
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
        if self.prepaid >= weight {
            self.prepaid -= weight;
            return None;
        }
        self.update(|bucket| {
            bucket.refill(std::time::Instant::now());
            if bucket.tokens >= weight {
                bucket.tokens -= weight;
                None
            } else {
                let missing = weight - bucket.tokens;
                Some(
                    Duration::try_from_secs_f64(missing / bucket.refill_per_second)
                        .unwrap_or(Duration::MAX),
                )
            }
        })
    }

    /// Charge a response-dependent surcharge after the venue has sent it.
    /// A negative balance delays later requests until the debt is repaid.
    pub(super) fn charge_response(&mut self, weight: f64) {
        if self.enabled() && weight > 0.0 {
            self.update(|bucket| {
                bucket.refill(std::time::Instant::now());
                bucket.tokens -= weight;
            });
        }
    }
}

/// Base weight for an `/info` request. Response-size surcharges are not
/// included because they are known only after the venue has replied.
pub(crate) fn info_weight(body: &Value) -> f64 {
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
