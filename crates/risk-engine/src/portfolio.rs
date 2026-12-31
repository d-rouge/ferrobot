//! Account-wide portfolio guard (exchange-only).
//!
//! Ported from `sampleBot/src/safety/account-risk.service.ts`
//! (`evaluateAccountRisk`). The pure arithmetic is kept separate from the database
//! and the venue so the limit semantics are directly testable. The order of
//! checks is significant for operator diagnosis: invalid account state, then
//! aggregate notional, margin utilization, simultaneous positions, and finally
//! the account-wide daily loss (`ARCHITECTURE.md` §5.2).

use domain::trace::AccountSource;

/// Account snapshot values the guard consumes.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PortfolioSnapshot {
    pub account_value_usd: f64,
    pub margin_used_usd: f64,
    pub notional_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub open_positions: u32,
    pub source: AccountSource,
    pub as_of: i64,
}

/// The account-wide limits. A `0` value disables the corresponding guard:
/// `max_margin_utilization` is a fraction in `0..=1`, where `0` disables the
/// check and `1` caps utilization at 100%.
#[derive(Debug, Clone, Copy, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountRiskLimits {
    pub max_notional_usd: f64,
    pub max_margin_utilization: f64,
    pub max_open_positions: u32,
    pub max_daily_loss_pct: f64,
}

/// Summed unexpired in-flight reservations.
#[derive(Debug, Clone, Copy, PartialEq, Default, serde::Serialize, serde::Deserialize)]
pub struct ReservationTotals {
    pub count: u32,
    pub notional_usd: f64,
    pub margin_usd: f64,
}

/// The outcome of a portfolio-guard check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum PortfolioDecision {
    Allowed,
    Blocked { reason: &'static str },
}

/// Pure portfolio arithmetic with source, freshness, limit and counter checks.
///
/// A paper/journal snapshot is never accepted as exchange evidence. The
/// snapshot must be venue-sourced, no farther ahead of the local clock than
/// `max_clock_skew_ms`, and no older than `max_snapshot_age_ms`. Invalid
/// limits fail closed instead of silently disabling a control.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_account_risk_at(
    snapshot: &PortfolioSnapshot,
    reservations: &ReservationTotals,
    notional_usd: f64,
    margin_usd: f64,
    limits: &AccountRiskLimits,
    daily_start_equity_usd: Option<f64>,
    daily_net_transfers_usd: f64,
    now_ms: i64,
    max_snapshot_age_ms: i64,
    max_clock_skew_ms: i64,
) -> PortfolioDecision {
    if snapshot.source != AccountSource::Venue {
        return PortfolioDecision::Blocked {
            reason: "account_source_unverified",
        };
    }
    let limits_valid = [
        limits.max_notional_usd,
        limits.max_margin_utilization,
        limits.max_daily_loss_pct,
    ]
    .iter()
    .all(|value| value.is_finite() && *value >= 0.0)
        && limits.max_margin_utilization <= 1.0
        && limits.max_daily_loss_pct <= 1.0;
    if !limits_valid
        || !daily_net_transfers_usd.is_finite()
        || now_ms < 0
        || max_snapshot_age_ms < 0
        || !crate::valid_clock_skew_ms(max_clock_skew_ms)
    {
        return PortfolioDecision::Blocked {
            reason: "account_limits_invalid",
        };
    }
    if snapshot.as_of < 0
        || snapshot.as_of.saturating_sub(now_ms) > max_clock_skew_ms
        || now_ms.saturating_sub(snapshot.as_of) > max_snapshot_age_ms
    {
        return PortfolioDecision::Blocked {
            reason: "account_snapshot_stale",
        };
    }
    let values = [
        snapshot.account_value_usd,
        snapshot.margin_used_usd,
        snapshot.notional_usd,
        snapshot.unrealized_pnl_usd,
        notional_usd,
        margin_usd,
        reservations.notional_usd,
        reservations.margin_usd,
    ];
    let all_finite = values.iter().all(|value| value.is_finite());
    if !all_finite
        || snapshot.account_value_usd < 0.0
        || snapshot.margin_used_usd < 0.0
        || snapshot.notional_usd < 0.0
        || notional_usd <= 0.0
        || margin_usd < 0.0
        || reservations.notional_usd < 0.0
        || reservations.margin_usd < 0.0
    {
        return PortfolioDecision::Blocked {
            reason: "account_state_invalid",
        };
    }
    if snapshot.account_value_usd <= 0.0 {
        return PortfolioDecision::Blocked {
            reason: "account_equity_unavailable",
        };
    }
    let total_notional = snapshot.notional_usd + reservations.notional_usd + notional_usd;
    if !total_notional.is_finite() {
        return PortfolioDecision::Blocked {
            reason: "account_state_invalid",
        };
    }
    if limits.max_notional_usd > 0.0 && total_notional > limits.max_notional_usd {
        return PortfolioDecision::Blocked {
            reason: "account_notional_limit",
        };
    }
    let used_margin = snapshot.margin_used_usd + reservations.margin_usd + margin_usd;
    let margin_utilization = used_margin / snapshot.account_value_usd;
    if !margin_utilization.is_finite() {
        return PortfolioDecision::Blocked {
            reason: "account_state_invalid",
        };
    }
    if limits.max_margin_utilization > 0.0 && margin_utilization > limits.max_margin_utilization {
        return PortfolioDecision::Blocked {
            reason: "account_margin_utilization_limit",
        };
    }
    let Some(open_after) = snapshot
        .open_positions
        .checked_add(reservations.count)
        .and_then(|value| value.checked_add(1))
    else {
        return PortfolioDecision::Blocked {
            reason: "account_position_limit",
        };
    };
    if limits.max_open_positions > 0 && open_after > limits.max_open_positions {
        return PortfolioDecision::Blocked {
            reason: "account_position_limit",
        };
    }
    if limits.max_daily_loss_pct > 0.0 {
        match daily_start_equity_usd {
            Some(start) if start.is_finite() && start > 0.0 => {
                let adjusted_value = snapshot.account_value_usd - daily_net_transfers_usd;
                let loss_pct = (start - adjusted_value) / start;
                if loss_pct >= limits.max_daily_loss_pct {
                    return PortfolioDecision::Blocked {
                        reason: "account_daily_loss_limit",
                    };
                }
            }
            _ => {
                return PortfolioDecision::Blocked {
                    reason: "account_daily_baseline_unavailable",
                };
            }
        }
    }
    PortfolioDecision::Allowed
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// Test helper for callers that already hold a fresh snapshot and have no
    /// intraday transfers. Production callers use `evaluate_account_risk_at`.
    fn evaluate_account_risk(
        snapshot: &PortfolioSnapshot,
        reservations: &ReservationTotals,
        notional_usd: f64,
        margin_usd: f64,
        limits: &AccountRiskLimits,
        daily_start_equity_usd: Option<f64>,
    ) -> PortfolioDecision {
        evaluate_account_risk_at(
            snapshot,
            reservations,
            notional_usd,
            margin_usd,
            limits,
            daily_start_equity_usd,
            0.0,
            snapshot.as_of,
            0,
            crate::DEFAULT_MAX_CLOCK_SKEW_MS,
        )
    }

    fn snapshot() -> PortfolioSnapshot {
        PortfolioSnapshot {
            account_value_usd: 10_000.0,
            margin_used_usd: 100.0,
            notional_usd: 500.0,
            unrealized_pnl_usd: 0.0,
            open_positions: 1,
            source: AccountSource::Venue,
            as_of: 1_800_000_000_000,
        }
    }

    fn reservations() -> ReservationTotals {
        ReservationTotals {
            count: 0,
            notional_usd: 0.0,
            margin_usd: 0.0,
        }
    }

    fn limits() -> AccountRiskLimits {
        AccountRiskLimits {
            max_notional_usd: 10_000.0,
            max_margin_utilization: 1.0,
            max_open_positions: 4,
            max_daily_loss_pct: 0.01,
        }
    }

    #[test]
    fn allows_within_limits() {
        assert_eq!(
            evaluate_account_risk(
                &snapshot(),
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
            ),
            PortfolioDecision::Allowed
        );
    }

    #[test]
    fn blocks_invalid_state() {
        let mut snap = snapshot();
        snap.notional_usd = f64::NAN;
        assert_eq!(
            evaluate_account_risk(
                &snap,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_state_invalid"
            }
        );
    }

    #[test]
    fn blocks_on_equity_unavailable() {
        let mut snap = snapshot();
        snap.account_value_usd = 0.0;
        assert_eq!(
            evaluate_account_risk(
                &snap,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_equity_unavailable"
            }
        );
    }

    #[test]
    fn blocks_on_notional_limit() {
        assert_eq!(
            evaluate_account_risk(
                &snapshot(),
                &reservations(),
                9_600.0,
                10.0,
                &limits(),
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_notional_limit"
            }
        );
    }

    #[test]
    fn blocks_on_margin_utilization() {
        let mut limits = limits();
        limits.max_margin_utilization = 0.05;
        // (100 + 0 + 500) / 10000 = 0.06 > 0.05.
        assert_eq!(
            evaluate_account_risk(
                &snapshot(),
                &reservations(),
                100.0,
                500.0,
                &limits,
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_margin_utilization_limit"
            }
        );
    }

    #[test]
    fn blocks_on_position_limit() {
        let mut limits = limits();
        limits.max_open_positions = 1;
        assert_eq!(
            evaluate_account_risk(
                &snapshot(),
                &reservations(),
                100.0,
                10.0,
                &limits,
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_position_limit"
            }
        );
    }

    #[test]
    fn blocks_on_daily_loss() {
        let mut snap = snapshot();
        snap.account_value_usd = 9_500.0;
        assert_eq!(
            evaluate_account_risk(
                &snap,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_daily_loss_limit"
            }
        );
    }

    #[test]
    fn blocks_when_baseline_unavailable() {
        let mut limits = limits();
        limits.max_daily_loss_pct = 0.01;
        assert_eq!(
            evaluate_account_risk(&snapshot(), &reservations(), 100.0, 10.0, &limits, None),
            PortfolioDecision::Blocked {
                reason: "account_daily_baseline_unavailable"
            }
        );
    }

    #[test]
    fn requires_a_fresh_venue_snapshot() {
        let now = snapshot().as_of + 2_000;
        assert_eq!(
            evaluate_account_risk_at(
                &snapshot(),
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                3_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Allowed
        );
        assert_eq!(
            evaluate_account_risk_at(
                &snapshot(),
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                1_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Blocked {
                reason: "account_snapshot_stale"
            }
        );
        let mut future = snapshot();
        future.as_of = now + 1;
        assert_eq!(
            evaluate_account_risk_at(
                &future,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                3_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Allowed
        );
        future.as_of = now + 51;
        assert_eq!(
            evaluate_account_risk_at(
                &future,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                3_000,
                50,
            ),
            PortfolioDecision::Blocked {
                reason: "account_snapshot_stale"
            }
        );
        future.as_of = now + 50;
        assert_eq!(
            evaluate_account_risk_at(
                &future,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                3_000,
                50,
            ),
            PortfolioDecision::Allowed
        );
        assert_eq!(
            evaluate_account_risk_at(
                &future,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                3_000,
                crate::MAX_CLOCK_SKEW_LIMIT_MS + 1,
            ),
            PortfolioDecision::Blocked {
                reason: "account_limits_invalid"
            }
        );
        let mut journal = snapshot();
        journal.source = AccountSource::Journal;
        assert_eq!(
            evaluate_account_risk_at(
                &journal,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                0.0,
                now,
                3_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Blocked {
                reason: "account_source_unverified"
            }
        );
    }

    #[test]
    fn invalid_limits_and_counter_overflow_fail_closed() {
        for bad in [f64::NAN, f64::INFINITY, -1.0, 2.0] {
            let mut bad_limits = limits();
            bad_limits.max_margin_utilization = bad;
            assert_eq!(
                evaluate_account_risk(
                    &snapshot(),
                    &reservations(),
                    100.0,
                    10.0,
                    &bad_limits,
                    Some(10_000.0),
                ),
                PortfolioDecision::Blocked {
                    reason: "account_limits_invalid"
                }
            );
        }
        let mut overflow = snapshot();
        overflow.open_positions = u32::MAX;
        let mut reservations = reservations();
        reservations.count = 1;
        assert_eq!(
            evaluate_account_risk(
                &overflow,
                &reservations,
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
            ),
            PortfolioDecision::Blocked {
                reason: "account_position_limit"
            }
        );
    }
    #[test]
    fn daily_loss_subtracts_net_transfers_since_open() {
        // A deposit masks an underlying loss unless transfer-adjusted.
        let mut deposited = snapshot();
        deposited.account_value_usd = 10_500.0;
        assert_eq!(
            evaluate_account_risk_at(
                &deposited,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                1_000.0,
                deposited.as_of,
                3_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Blocked {
                reason: "account_daily_loss_limit"
            }
        );
        // A withdrawal without a loss must not block entries.
        let mut withdrawn = snapshot();
        withdrawn.account_value_usd = 9_000.0;
        assert_eq!(
            evaluate_account_risk_at(
                &withdrawn,
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                -1_000.0,
                withdrawn.as_of,
                3_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Allowed
        );
        assert_eq!(
            evaluate_account_risk_at(
                &snapshot(),
                &reservations(),
                100.0,
                10.0,
                &limits(),
                Some(10_000.0),
                f64::NAN,
                snapshot().as_of,
                3_000,
                crate::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            PortfolioDecision::Blocked {
                reason: "account_limits_invalid"
            }
        );
    }

    #[test]
    fn zero_disables_each_account_limit_consistently() {
        let mut snap = snapshot();
        snap.account_value_usd = 1_000.0;
        snap.margin_used_usd = 900.0;
        snap.notional_usd = 9_000_000.0;
        snap.open_positions = 50;
        let zero_limits = AccountRiskLimits {
            max_notional_usd: 0.0,
            max_margin_utilization: 0.0,
            max_open_positions: 0,
            max_daily_loss_pct: 0.0,
        };
        assert_eq!(
            evaluate_account_risk(
                &snap,
                &reservations(),
                100_000.0,
                100.0,
                &zero_limits,
                Some(10_000.0),
            ),
            PortfolioDecision::Allowed
        );
        // With daily loss enabled the same huge loss blocks, proving the check
        // was disabled only by the zero value.
        let mut loss_limits = zero_limits;
        loss_limits.max_daily_loss_pct = 0.01;
        assert_eq!(
            evaluate_account_risk(
                &snap,
                &reservations(),
                100.0,
                100.0,
                &loss_limits,
                Some(10_000.0)
            ),
            PortfolioDecision::Blocked {
                reason: "account_daily_loss_limit"
            }
        );
    }
}
