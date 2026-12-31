//! Account-wide exchange risk reservation transaction.
//!
//! Read a fresh venue snapshot, serialize concurrent bots on the same
//! venue/network/account with a short database mutex, sum unexpired TTL
//! reservations, evaluate all four account limits and insert a deterministic
//! TTL reservation on success. Every decision is published for
//! `/status.portfolio`.

use std::time::{Duration, Instant};

use domain::model::AccountSnapshot;
use domain::trace::AccountSource;
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient};
use risk_engine::{
    evaluate_account_risk_at, AccountRiskLimits, PortfolioDecision, PortfolioSnapshot,
    ReservationTotals,
};
use telemetry::{AccountRiskLock, PgStore};

#[derive(Debug, Clone)]
pub struct AccountGuardScope<'a> {
    pub bot_name: &'a str,
    pub venue: &'a str,
    pub network: &'a str,
    pub account: &'a str,
    pub scope_id: &'a str,
}

impl AccountGuardScope<'_> {
    pub fn account_key(&self) -> String {
        let venue = self.venue.to_ascii_lowercase();
        let network = self.network.to_ascii_lowercase();
        if venue == "hyperliquid" {
            format!("{venue}:{network}:{}", self.account.to_ascii_lowercase())
        } else {
            format!("{venue}:{network}:{}", self.account)
        }
    }
}

#[derive(Debug, Clone)]
pub struct AccountGuardRequest<'a> {
    pub audit: Option<(&'a crate::recorder::Recorder, &'a str)>,
    pub scope: AccountGuardScope<'a>,
    pub reservation_id: &'a str,
    pub notional_usd: f64,
    pub margin_usd: f64,
    pub limits: AccountRiskLimits,
    /// Caller-supplied daily baseline. `None` uses the account baseline stored
    /// for the UTC day and measures transfers from the venue ledger.
    pub daily_start_equity_usd: Option<f64>,
    /// Signed net external transfers since a caller-supplied baseline
    /// (inflows positive). Ignored when the stored baseline is used.
    pub daily_net_transfers_usd: f64,
    pub now_ms: i64,
    pub max_snapshot_age_ms: i64,
    pub max_clock_skew_ms: i64,
    pub reservation_ttl_ms: i64,
    pub lock_ttl_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountGuardOutcome {
    pub decision: PortfolioDecision,
    pub reservation_installed: bool,
    pub reservations_before: ReservationTotals,
    pub snapshot: Option<PortfolioSnapshot>,
}

/// Longer than a reservation takes, and well within the life of a quote.
const LOCK_WAIT: Duration = Duration::from_secs(5);
const LOCK_POLL: Duration = Duration::from_millis(100);

/// Deterministic reservation ID for a bot scope and entry signal.
pub fn reservation_id(scope_id: &str, signal_id: &str) -> String {
    format!("{scope_id}:{signal_id}")
}

/// Evaluate and reserve account-wide risk for an exchange client.
///
/// `load_transfers(start_ms, end_ms)` returns the signed net external
/// transfers recorded by the venue ledger in that inclusive window.
pub async fn reserve_account_risk(
    store: &PgStore,
    client: &dyn ExecutionClient,
    request: &AccountGuardRequest<'_>,
    load_transfers: impl AsyncFnOnce(i64, i64) -> Result<Decimal, ExchangeError>,
) -> Result<AccountGuardOutcome, String> {
    reserve_using_snapshot(
        store,
        request,
        async || client.account_snapshot().await,
        load_transfers,
    )
    .await
}

pub(crate) async fn reserve_using_snapshot(
    store: &PgStore,
    request: &AccountGuardRequest<'_>,
    load_snapshot: impl AsyncFnOnce() -> Result<AccountSnapshot, ExchangeError>,
    load_transfers: impl AsyncFnOnce(i64, i64) -> Result<Decimal, ExchangeError>,
) -> Result<AccountGuardOutcome, String> {
    if request.reservation_id.is_empty()
        || !request.daily_net_transfers_usd.is_finite()
        || request.now_ms < 0
        || request.max_snapshot_age_ms < 0
        || !risk_engine::valid_clock_skew_ms(request.max_clock_skew_ms)
        || request.reservation_ttl_ms <= 0
        || request.lock_ttl_ms <= 0
    {
        return Err("invalid account reservation request".into());
    }
    let started = Instant::now();
    let account_key = request.scope.account_key();
    // Bots of one account often see a signal at the same candle close. The
    // second one waits for its turn instead of losing the signal.
    let lock = loop {
        let now = elapsed_time(request.now_ms, started);
        let lock = store
            .acquire_account_risk_lock(&account_key, request.lock_ttl_ms, now)
            .await
            .map_err(|error| error.to_string())?;
        if lock.is_some() || started.elapsed() >= LOCK_WAIT {
            break lock;
        }
        tokio::time::sleep(LOCK_POLL).await;
    };
    let Some(lock) = lock else {
        let outcome = blocked("account_guard_busy");
        publish_decision(store, request, &outcome, request.now_ms).await;
        return Ok(outcome);
    };

    let outcome = reserve_locked(
        store,
        request,
        &lock,
        started,
        load_snapshot,
        load_transfers,
    )
    .await;
    let now = elapsed_time(request.now_ms, started);
    let unlocked = store.release_account_risk_lock(&lock).await;
    if let Ok(outcome) = &outcome {
        publish_decision(store, request, outcome, now).await;
    }
    unlocked.map_err(|error| error.to_string())?;
    outcome
}

async fn reserve_locked(
    store: &PgStore,
    request: &AccountGuardRequest<'_>,
    lock: &AccountRiskLock,
    started: Instant,
    load_snapshot: impl AsyncFnOnce() -> Result<AccountSnapshot, ExchangeError>,
    load_transfers: impl AsyncFnOnce(i64, i64) -> Result<Decimal, ExchangeError>,
) -> Result<AccountGuardOutcome, String> {
    let lock_ttl = Duration::from_millis(
        u64::try_from(request.lock_ttl_ms).map_err(|_| "invalid account lock duration")?,
    );
    let snapshot =
        match tokio::time::timeout(lock_ttl.saturating_sub(started.elapsed()), load_snapshot())
            .await
        {
            Ok(Ok(snapshot)) if snapshot.source == AccountSource::Venue => PortfolioSnapshot {
                account_value_usd: snapshot.account_value.as_f64(),
                margin_used_usd: snapshot.margin_used.as_f64(),
                notional_usd: snapshot.notional.as_f64(),
                unrealized_pnl_usd: snapshot.unrealized_pnl.as_f64(),
                open_positions: snapshot.open_positions,
                source: snapshot.source,
                as_of: i64::try_from(snapshot.as_of.0).unwrap_or(-1),
            },
            Ok(Ok(_)) => return Ok(blocked("account_source_unverified")),
            _ => return Ok(blocked("account_snapshot_unavailable")),
        };
    let records = store
        .list_account_reservations(
            &request.scope.account_key(),
            elapsed_time(request.now_ms, started),
        )
        .await
        .map_err(|error| error.to_string())?;
    let now = elapsed_time(request.now_ms, started);
    let mut reservations_before = ReservationTotals::default();
    for record in &records {
        if record.expires_at_ms <= now || record.id == request.reservation_id {
            continue;
        }
        reservations_before.count = reservations_before.count.saturating_add(1);
        reservations_before.notional_usd += record.notional_usd;
        reservations_before.margin_usd += record.margin_usd;
    }

    let mut daily_net_transfers_usd = request.daily_net_transfers_usd;
    let daily_start = match request.daily_start_equity_usd {
        Some(equity) => Some(equity),
        None if request.limits.max_daily_loss_pct > 0.0
            && snapshot.as_of >= 0
            && snapshot.as_of.saturating_sub(now) <= request.max_clock_skew_ms
            && now.saturating_sub(snapshot.as_of) <= request.max_snapshot_age_ms
            && snapshot.account_value_usd.is_finite()
            && snapshot.account_value_usd > 0.0 =>
        {
            let at = chrono::DateTime::from_timestamp_millis(now)
                .ok_or("invalid account risk observation time")?;
            let observed = chrono::DateTime::from_timestamp_millis(snapshot.as_of)
                .ok_or("invalid account snapshot time")?;
            if at.date_naive() == observed.date_naive() {
                let baseline = store
                    .account_daily_equity(
                        lock,
                        &at.date_naive().to_string(),
                        snapshot.account_value_usd,
                        snapshot.as_of,
                        now,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                // The stored baseline already contains every transfer up to
                // its own observation; only later movements adjust the loss.
                daily_net_transfers_usd = match transfer_window(baseline.as_of_ms, snapshot.as_of) {
                    None => 0.0,
                    Some(window) => {
                        let transfers = match load_transfers(window.start_ms, window.end_ms).await {
                            Ok(transfers) => transfers,
                            Err(_) => return Ok(blocked("account_transfers_unavailable")),
                        };
                        let signed = if window.reversed {
                            Decimal::ZERO.checked_sub(transfers)
                        } else {
                            Some(transfers)
                        };
                        match signed.map(|value| value.as_f64()) {
                            Some(value) if value.is_finite() => value,
                            _ => return Ok(blocked("account_transfers_unavailable")),
                        }
                    }
                };
                Some(baseline.equity_usd)
            } else {
                None
            }
        }
        None => None,
    };
    let now = elapsed_time(request.now_ms, started);
    let decision = evaluate_account_risk_at(
        &snapshot,
        &reservations_before,
        request.notional_usd,
        request.margin_usd,
        &request.limits,
        daily_start,
        daily_net_transfers_usd,
        now,
        request.max_snapshot_age_ms,
        request.max_clock_skew_ms,
    );
    if let Some((audit, signal)) = request.audit {
        let input = serde_json::json!({
            "account": snapshot,
            "daily_start_equity_usd": daily_start,
            "daily_net_transfers_usd": daily_net_transfers_usd,
            "now_ms": now,
            "notional_usd": request.notional_usd,
            "margin_usd": request.margin_usd,
            "max_snapshot_age_ms": request.max_snapshot_age_ms,
            "max_clock_skew_ms": request.max_clock_skew_ms,
        });
        audit.observe(
            ::audit::AuditEvent::PortfolioReviewed(::audit::PortfolioReviewedRecord {
                snapshot: input,
                reservations: serde_json::json!(reservations_before),
                limits: serde_json::json!(request.limits),
                decision: serde_json::json!(decision),
            }),
            now,
            Some(signal),
            None,
        );
    }
    let reservation_installed = if decision == PortfolioDecision::Allowed {
        store
            .insert_account_reservation(
                lock,
                request.scope.scope_id,
                request.reservation_id,
                request.notional_usd,
                request.margin_usd,
                now.saturating_add(request.reservation_ttl_ms),
                now,
            )
            .await
            .map_err(|error| error.to_string())?
    } else {
        false
    };
    Ok(AccountGuardOutcome {
        decision,
        reservation_installed,
        reservations_before,
        snapshot: Some(snapshot),
    })
}

/// Ledger window between the stored daily baseline and the current snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TransferWindow {
    start_ms: i64,
    end_ms: i64,
    /// The current snapshot predates the baseline, so the transfers in the
    /// window are in the baseline but not yet in the snapshot.
    reversed: bool,
}

/// Transfers strictly after the earlier observation and up to the later one.
/// Equal observation times need no ledger lookup.
fn transfer_window(baseline_as_of_ms: i64, snapshot_as_of_ms: i64) -> Option<TransferWindow> {
    let (earlier, later, reversed) = match baseline_as_of_ms.cmp(&snapshot_as_of_ms) {
        std::cmp::Ordering::Equal => return None,
        std::cmp::Ordering::Less => (baseline_as_of_ms, snapshot_as_of_ms, false),
        std::cmp::Ordering::Greater => (snapshot_as_of_ms, baseline_as_of_ms, true),
    };
    Some(TransferWindow {
        start_ms: earlier.saturating_add(1),
        end_ms: later,
        reversed,
    })
}

fn blocked(reason: &'static str) -> AccountGuardOutcome {
    AccountGuardOutcome {
        decision: PortfolioDecision::Blocked { reason },
        reservation_installed: false,
        reservations_before: ReservationTotals::default(),
        snapshot: None,
    }
}

fn elapsed_time(start_ms: i64, started: Instant) -> i64 {
    start_ms.saturating_add(i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX))
}

/// Release after verified reconciliation. Serializing release with the venue
/// read keeps admission from combining an old snapshot with already released
/// reservations. A busy lock leaves the reservation in place for retry.
pub async fn release_reservation(
    store: &PgStore,
    scope: &AccountGuardScope<'_>,
    reservation_id: &str,
    now_ms: i64,
) -> Result<bool, String> {
    let started = Instant::now();
    let lock = store
        .acquire_account_risk_lock(&scope.account_key(), 5_000, now_ms)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("account risk busy during reservation release")?;
    let released = store
        .release_account_reservation(&lock, reservation_id, elapsed_time(now_ms, started))
        .await;
    store
        .release_account_risk_lock(&lock)
        .await
        .map_err(|error| error.to_string())?;
    released.map_err(|error| error.to_string())
}

async fn publish_decision(
    store: &PgStore,
    request: &AccountGuardRequest<'_>,
    outcome: &AccountGuardOutcome,
    now_ms: i64,
) {
    let (allowed, reason) = match outcome.decision {
        PortfolioDecision::Allowed => (true, "ok"),
        PortfolioDecision::Blocked { reason } => (false, reason),
    };
    // A guard may fail closed before the arithmetic has any inputs.
    if let (None, Some((audit, signal))) = (&outcome.snapshot, request.audit) {
        audit.observe(
            ::audit::AuditEvent::PortfolioReviewed(::audit::PortfolioReviewedRecord {
                snapshot: serde_json::Value::Null,
                reservations: serde_json::Value::Null,
                limits: serde_json::json!(request.limits),
                decision: serde_json::json!(outcome.decision),
            }),
            now_ms,
            Some(signal),
            None,
        );
    }
    let snapshot = outcome.snapshot.as_ref();
    let payload = serde_json::json!({
            "allowed": allowed,
            "reason": reason,
            "decidedAt": now_ms,
            "accountValue": snapshot.map(|value| value.account_value_usd),
            "marginUsed": snapshot.map(|value| value.margin_used_usd),
            "notional": snapshot.map(|value| value.notional_usd),
            "unrealizedPnl": snapshot.map(|value| value.unrealized_pnl_usd),
            "openPositions": snapshot.map(|value| value.open_positions),
            "reservationId": request.reservation_id,
    });
    let _ = store
        .publish_portfolio_state(request.scope.bot_name, &payload)
        .await;
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn transfers_are_counted_only_after_the_stored_baseline_observation() {
        // Baseline observed at 05:00; movements before it are already in it.
        let window = transfer_window(5_000, 9_000).unwrap();
        assert_eq!(
            (window.start_ms, window.end_ms, window.reversed),
            (5_001, 9_000, false)
        );
        // Snapshot taken just before the baseline another bot recorded.
        let window = transfer_window(9_000, 8_500).unwrap();
        assert_eq!(
            (window.start_ms, window.end_ms, window.reversed),
            (8_501, 9_000, true)
        );
        assert_eq!(transfer_window(7_000, 7_000), None);
    }
}
