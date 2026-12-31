//! Observations only. No persistence or venue requests on the execution path.
use super::Recorder;
use ::audit::*;
use domain::model::Direction;
use domain::trace::{AccountSource, ReconState};
use domain::Decimal;
use exchange_port::{ExchangeError, WriteError};
use safety::{ExposureSnapshot, ExposureStatus, RuntimeState};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Changes {
    readiness: Option<ReadinessChangedRecord>,
    recon: Option<ReconStateChangedRecord>,
    protection: Option<ProtectionChangedRecord>,
    active: BTreeMap<String, String>,
}

#[derive(Clone, Copy)]
pub(crate) struct Order<'a> {
    pub trade: &'a str,
    pub intent: Option<&'a str>,
    pub client: &'a str,
}

impl<'a> Order<'a> {
    pub fn entry(entry: &'a safety::EntryIntent) -> Self {
        Self {
            trade: &entry.trade_id,
            intent: Some(&entry.intent_id),
            client: &entry.entry_client_order_id,
        }
    }
    pub fn risk(intent: &'a safety::RiskIntent) -> Self {
        Self {
            trade: &intent.trade_id,
            intent: Some(&intent.intent_id),
            client: &intent.client_order_id,
        }
    }
    fn emit(self, rec: &Recorder, event: AuditEvent, at: i64) {
        // Exchange and paper trade IDs are the originating signal IDs.
        rec.linked(
            event,
            at,
            Some(self.trade),
            Some(self.trade),
            self.intent,
            Some(self.client),
        );
    }
    pub fn submitted(
        self,
        rec: &Recorder,
        at: i64,
        direction: Direction,
        quantity: Decimal,
        limit_price: Decimal,
        reduce_only: bool,
    ) {
        self.emit(
            rec,
            AuditEvent::OrderSubmitted(OrderSubmittedRecord {
                client_order_id: self.client.into(),
                side: if direction == Direction::Long {
                    "buy"
                } else {
                    "sell"
                }
                .into(),
                quantity,
                limit_price,
                reduce_only,
                submitted_at_ms: at,
            }),
            at,
        );
    }
    pub fn outcome(
        self,
        rec: &Recorder,
        at: i64,
        outcome: OrderOutcomeKind,
        error: Option<&ExchangeError>,
    ) {
        self.emit(
            rec,
            AuditEvent::OrderOutcome(OrderOutcomeRecord {
                client_order_id: self.client.into(),
                outcome,
                exchange_order_id: None,
                filled_quantity: None,
                filled_price: None,
                fee: None,
                error_class: error.map(ExchangeError::class),
                settled_at_ms: at,
            }),
            at,
        );
    }
    pub fn failed(self, rec: &Recorder, at: i64, error: &WriteError) {
        let outcome = match error {
            WriteError::Refused(_) => OrderOutcomeKind::Rejected,
            WriteError::Unknown(_) => OrderOutcomeKind::Ambiguous,
        };
        // An unknown outcome is always recorded as non-retryable.
        let error = error.clone().into_exchange_error();
        self.outcome(rec, at, outcome, Some(&error));
        self.emit(rec, classified("execute_ioc", &error), at);
    }
    #[allow(clippy::too_many_arguments)]
    pub fn filled(
        self,
        rec: &Recorder,
        at: i64,
        requested: Decimal,
        id: u64,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
    ) {
        self.emit(
            rec,
            AuditEvent::OrderOutcome(OrderOutcomeRecord {
                client_order_id: self.client.into(),
                outcome: if quantity < requested {
                    OrderOutcomeKind::PartiallyFilled
                } else {
                    OrderOutcomeKind::Filled
                },
                exchange_order_id: Some(id),
                filled_quantity: Some(quantity),
                filled_price: Some(price),
                fee: Some(fee),
                error_class: None,
                settled_at_ms: at,
            }),
            at,
        );
    }
}

fn classified(operation: &str, e: &ExchangeError) -> AuditEvent {
    // The port currently has a single free-text leaf. Preserve its typed
    // cause, never the venue body (which can contain addresses or credentials).
    let cause = match e {
        ExchangeError::InvalidOrder { .. } => "invalid_order",
        ExchangeError::InsufficientMargin { .. } => "insufficient_margin",
        ExchangeError::MalformedInput { .. } => "malformed_input",
        ExchangeError::Http4xx { .. } => "http_4xx",
        ExchangeError::VenueServer { .. } => "venue_server",
        ExchangeError::Protocol { .. } => "protocol",
        ExchangeError::Transport { .. } => "transport",
        ExchangeError::Ambiguous { .. } => "ambiguous",
        ExchangeError::RateLimit { .. } => "rate_limit",
    };
    AuditEvent::ErrorClassified(ErrorClassifiedRecord {
        shape: e.shape(),
        classification: e.class(),
        operation: operation.into(),
        message: format!("{operation} failed ({cause})"),
        cause_chain: vec![cause.into()],
    })
}

impl Recorder {
    /// Record deltas on changes and one baseline per minute. Never copy
    /// arbitrary transport errors or credential-bearing connection details.
    pub fn connection_sample(
        &self,
        adapter: &hyperliquid::HyperliquidAdapter,
        health: domain::model::ConnectionSnapshot,
        previous: &mut Option<(domain::model::ConnectionSnapshot, u64)>,
    ) {
        let now = health.as_of_ms;
        let alarms = adapter.clock_skew_alarm_count();
        let (old, old_alarms) = previous.unwrap_or_default();
        let reconnects = old.reconnects;
        let fallbacks = old.http_fallbacks;
        if previous.is_some()
            && (0..60_000).contains(&now.saturating_sub(old.as_of_ms))
            && old.connected == health.connected
            && old.connects == health.connects
            && old.disconnects == health.disconnects
            && old.last_error == health.last_error
            && reconnects == health.reconnects
            && fallbacks == health.http_fallbacks
            && alarms == old_alarms
        {
            return;
        }
        self.observe(
            AuditEvent::ConnectionObserved {
                snapshot: Some(Box::new(health)),
                reconnects: health.reconnects.saturating_sub(reconnects),
                http_fallbacks: health.http_fallbacks.saturating_sub(fallbacks),
                skew_ms: adapter.clock_skew_ms(),
                max_clock_skew_ms: adapter.max_clock_skew_ms(),
                skew_alarms: alarms.saturating_sub(old_alarms),
            },
            now,
            None,
            None,
        );
        *previous = Some((health, alarms));
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    pub(crate) fn failure(&self, operation: &'static str, error: &ExchangeError) {
        if matches!(operation, "position_size" | "open_orders") {
            self.recon_changed(
                ReconStateChangedRecord {
                    state: ReconState::Unverified,
                    reason: Some(format!("{operation}_failed")),
                    position_size: None,
                    open_protective_orders: None,
                    source: Some(AccountSource::Venue),
                },
                None,
                self.now_ms(),
            );
        }
        self.observe(
            classified(operation, error),
            self.clock.now_ms(),
            None,
            None,
        );
    }

    pub(crate) fn readiness(&self, ready: bool, paused: bool, reason: Option<&str>) {
        let Ok(mut changes) = self.status.operations.lock() else {
            return self.loss();
        };
        let value = ReadinessChangedRecord {
            ready,
            entries_paused: paused,
            reason: reason.map(|r| match r {
                super::UNAVAILABLE
                | "controller_stop"
                | "entries_paused"
                | "daily_loss_limit"
                | "risk_accounting_pending"
                | "action_pending"
                | "market_data_unavailable"
                | "exchange_heartbeat_unverified"
                | "exchange_reconciliation_pending"
                | "runtime_state_invalid"
                | "offline"
                | "lease_missing"
                | "lease_expired"
                | "reconciliation_missing"
                | "venue_reconciliation_stale"
                | "unresolved_intent"
                | "accounting_pending"
                | "residual_orders"
                | "protection_lookup_failed"
                | "position_or_scope_unverified"
                | "protection_degraded"
                | "unprotected"
                | "exposure_unverified"
                | "exposure_diverged" => r.to_owned(),
                _ => "entries_blocked".to_owned(),
            }),
        };
        if changes.readiness.as_ref() != Some(&value) {
            changes.readiness = Some(value.clone());
            self.observe(
                AuditEvent::ReadinessChanged(value),
                self.clock.now_ms(),
                None,
                None,
            );
        }
    }

    pub(crate) fn reconciliation(&self, snapshot: &ExposureSnapshot, trade: Option<&str>, at: i64) {
        let state = if snapshot.accounting_pending {
            ReconState::AccountingPending
        } else {
            match snapshot.status {
                ExposureStatus::Flat => ReconState::VerifiedFlat,
                ExposureStatus::Protected
                | ExposureStatus::DegradedProtected
                | ExposureStatus::Unprotected => ReconState::VerifiedPosition,
                _ => ReconState::Unverified,
            }
        };
        let value = ReconStateChangedRecord {
            state,
            reason: Some(snapshot.status.as_str().into()),
            position_size: snapshot.venue_size.and_then(|v| Decimal::try_from(v).ok()),
            open_protective_orders: None,
            source: Some(AccountSource::Venue),
        };
        self.recon_changed(value, trade, at);
    }

    fn recon_changed(&self, value: ReconStateChangedRecord, trade: Option<&str>, at: i64) {
        let Ok(mut changes) = self.status.operations.lock() else {
            return self.loss();
        };
        if changes.recon.as_ref() != Some(&value) {
            changes.recon = Some(value.clone());
            self.observe(AuditEvent::ReconStateChanged(value), at, None, trade);
        }
    }

    pub(crate) fn protection(
        &self,
        position: &journal::OpenPosition,
        stop: Decimal,
        target: Option<Decimal>,
        verified: bool,
        at: i64,
    ) {
        let Ok(mut changes) = self.status.operations.lock() else {
            return self.loss();
        };
        let mut value = ProtectionChangedRecord {
            trade_id: position.trade_id.clone(),
            generation: position.protection_generation.unwrap_or_default(),
            stop_trigger: stop,
            target_trigger: target,
            covered_quantity: position.quantity,
            venue_verified: verified,
            observed_at_ms: 0,
        };
        if changes.protection.as_ref() != Some(&value) {
            changes.protection = Some(value.clone());
            value.observed_at_ms = at;
            self.observe(
                AuditEvent::ProtectionChanged(value),
                at,
                None,
                Some(&position.trade_id),
            );
        }
    }

    // Only track active intents. Loading a checkpoint establishes the baseline
    // without re-emitting history on every cycle or takeover.
    pub(crate) fn intents(&self, state: &RuntimeState, commit: Option<i64>) {
        let Ok(mut changes) = self.status.operations.lock() else {
            return self.loss();
        };
        let mut next = BTreeMap::new();
        let mut visit = |order: Order<'_>, state: serde_json::Value, terminal: bool| {
            let (Some(id), Some(to)) = (order.intent, state.as_str()) else {
                return self.loss();
            };
            let from = changes.active.get(id);
            if !terminal {
                next.insert(id.into(), to.into());
            }
            if let Some(at) = commit {
                if from.map(String::as_str) != Some(to) {
                    order.emit(
                        self,
                        AuditEvent::IntentTransition(IntentTransitionRecord {
                            intent_id: id.into(),
                            from: from.cloned(),
                            to: to.into(),
                            reason: None,
                            occurred_at_ms: at,
                        }),
                        at,
                    );
                }
            }
        };
        // A terminal risk fill precedes the closing entry transition in
        // the same checkpoint. Skip already settled historical actions.
        for risk in state.risk_intents.values() {
            if risk.is_unresolved() || changes.active.contains_key(&risk.intent_id) {
                visit(
                    Order::risk(risk),
                    serde_json::json!(risk.state),
                    !risk.is_unresolved(),
                );
            }
        }
        for entry in state.intents.values() {
            let closed = entry.state == safety::IntentState::Closed;
            if !closed || changes.active.contains_key(&entry.intent_id) {
                visit(Order::entry(entry), serde_json::json!(entry.state), closed);
            }
        }
        changes.active = next;
    }
}
