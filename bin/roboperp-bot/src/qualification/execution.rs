//! Shared exchange reconciliation, protection, and reduce-only execution.

use super::*;

pub(super) struct LiveState {
    pub(super) runtime: RiskRuntime,
    pub(super) safety: RuntimeState,
    pub(super) revision: u64,
    pub(super) verified_mark: Option<Decimal>,
}

impl LiveState {
    pub(super) fn position(&self) -> Option<OpenPosition> {
        self.runtime
            .persisted_state()
            .events
            .last()
            .and_then(|event| event.position.clone())
    }

    pub(super) async fn save(
        &mut self,
        persistence: &dyn QualificationPersistence,
        scope: &QualificationScope<'_>,
        now_ms: i64,
    ) -> Result<(), String> {
        self.revision = scope
            .save(
                persistence,
                self.revision,
                &self.safety,
                self.runtime.persisted_state(),
                now_ms,
            )
            .await?;
        Ok(())
    }

    pub(super) fn observe(
        &mut self,
        now_ms: i64,
        scope: &QualificationScope<'_>,
        snapshot: ExposureSnapshot,
    ) -> Result<(), String> {
        self.safety.set_lease(OwnershipLease {
            owner: scope.owner.to_string(),
            fencing_epoch: scope.epoch,
            expires_at_ms: now_ms.saturating_add(LEASE_TTL_MS),
        });
        self.safety
            .record_heartbeat(now_ms)
            .map_err(|error| error.to_string())?;
        if let Some(rec) = &scope.audit {
            let trade = self
                .runtime
                .persisted_state()
                .events
                .last()
                .map(|event| event.trade_id.as_str());
            rec.reconciliation(&snapshot, trade, now_ms);
        }
        self.safety
            .record_reconciliation(now_ms, snapshot)
            .map_err(|error| error.to_string())
    }
}

pub(super) struct ProtectionEvidence {
    pub(super) stop: ClientOrderId,
    target: Option<ClientOrderId>,
    pub(super) stop_trigger: Decimal,
    target_trigger: Option<Decimal>,
    tick_size: f64,
}

impl ProtectionEvidence {
    pub(super) async fn load(
        venue: &dyn QualificationVenue,
        symbol: &Symbol,
        state: &LiveState,
        position: &OpenPosition,
    ) -> Result<Self, String> {
        let entry = state
            .safety
            .intents
            .values()
            .find(|entry| entry.trade_id == position.trade_id)
            .ok_or("open exchange trade has no durable protection identity")?;
        let stop_trigger = venue
            .protection_trigger_price(symbol, position.direction, position.stop)
            .await
            .map_err(|error| error.to_string())?;
        let target_trigger = match position.target {
            Some(price) => Some(
                venue
                    .protection_trigger_price(symbol, position.direction, price)
                    .await
                    .map_err(|error| error.to_string())?,
            ),
            None => None,
        };
        let instrument = venue
            .get_instrument_info(symbol)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Self {
            stop: ClientOrderId::new(entry.stop_client_order_id.clone()),
            target: entry.target_client_order_id.clone().map(ClientOrderId::new),
            stop_trigger,
            target_trigger,
            tick_size: instrument.tick_size.as_f64(),
        })
    }

    pub(super) fn ids(&self) -> Vec<String> {
        std::iter::once(&self.stop)
            .chain(self.target.iter())
            .map(|id| id.0.clone())
            .collect()
    }

    fn check(
        &self,
        exposure: Decimal,
        position: &OpenPosition,
        orders: &[DomainOpenOrder],
    ) -> ExposureSnapshot {
        classify_current(
            exposure,
            Some(ledger_from_position(
                position,
                self.stop_trigger.as_f64(),
                self.target_trigger.as_ref().map(Decimal::as_f64),
                self.tick_size,
                self.ids(),
            )),
            orders,
        )
    }
}

pub(super) fn record_exchange_open(
    state: &mut LiveState,
    scope: &QualificationScope<'_>,
    intent_id: &str,
    fill: &domain::model::ClientOrderFill,
    now_ms: i64,
) -> Result<OpenPosition, String> {
    let max_clock_skew_ms = state.runtime.risk_config().max_clock_skew_ms;
    let journal_floor = journal_floor_ms(state)?;
    let intent = state
        .safety
        .intents
        .get_mut(intent_id)
        .ok_or("prepared entry intent missing")?;
    let observation = intent.observation.ok_or("entry quote evidence missing")?;
    if fill.client_order_id.0 != intent.entry_client_order_id || fill.order_ids.len() != 1 {
        return Err("entry fill cannot be attributed to the durable order".into());
    }
    let order_id = *fill
        .order_ids
        .first()
        .ok_or("entry fill order ID unavailable")?;
    let timestamp = fill_timestamp(
        fill,
        observation.quoted_at_ms,
        journal_floor,
        now_ms,
        max_clock_skew_ms,
    )?;
    let timestamp = Timestamp(u64::try_from(timestamp).map_err(|_| "invalid entry timestamp")?);
    let signal_candle_time = Timestamp(
        u64::try_from(observation.signal_candle_open_ms)
            .map_err(|_| "invalid strategy candle time")?,
    );
    let previous_balance = state
        .runtime
        .persisted_state()
        .events
        .last()
        .map_or(state.runtime.persisted_state().seed_capital, |event| {
            event.balance
        });
    let (stop, target) =
        intent
            .fill_relative_protection
            .prices(fill.price, intent.stop, intent.target);
    let position = OpenPosition {
        trade_id: intent.trade_id.clone(),
        market: scope.market.to_string(),
        direction: intent.direction,
        quantity: fill.quantity,
        entry_price: fill.price,
        entry_fee: fill.fee,
        size_decimals: Some(intent.size_decimals),
        stop,
        target,
        opened_at: timestamp,
        signal_candle_time,
        protection_generation: Some(0),
        funding_settled_through: None,
        protection_evaluated_through: None,
    };
    let event_id = format!("{}:OPEN", intent.trade_id);
    let journal_open = JournalEvent {
        bot_name: scope.bot.to_string(),
        network: scope.network.to_string(),
        mode: Mode::Exchange,
        event_id: event_id.clone(),
        trade_id: intent.trade_id.clone(),
        event_type: EventType::Open,
        market: scope.market.to_string(),
        direction: intent.direction,
        timestamp,
        quote_timestamp: Timestamp(
            u64::try_from(observation.quoted_at_ms).map_err(|_| "invalid entry quote timestamp")?,
        ),
        signal_candle_time,
        bid: observation.bid,
        ask: observation.ask,
        price: fill.price,
        quantity: fill.quantity,
        spread: observation
            .ask
            .checked_sub(observation.bid)
            .ok_or("entry spread overflow")?,
        slippage: match intent.direction {
            Direction::Long => fill.price.checked_sub(observation.ask),
            Direction::Short => observation.bid.checked_sub(fill.price),
        }
        .ok_or("entry slippage overflow")?
        .max(Decimal::ZERO),
        fee: fill.fee,
        balance: previous_balance
            .checked_sub(fill.fee)
            .ok_or("entry balance overflow")?,
        stop,
        target,
        reason: ExitReason::Signal,
        realized_pnl: None,
        funding: Some(Decimal::ZERO),
        exit_price_source: None,
        exit_evidence: None,
        trigger_candle: None,
        position: Some(position.clone()),
    };
    if let Some(rec) = &scope.audit {
        Order::entry(intent).filled(
            rec,
            now_ms,
            intent.quantity,
            order_id,
            fill.quantity,
            fill.price,
            fill.fee,
        );
    }
    intent
        .record_authoritative_fill(order_id, fill.quantity, fill.price, fill.fee, now_ms)
        .map_err(|error| error.to_string())?;
    intent
        .link_journal_event(&event_id, now_ms)
        .map_err(|error| error.to_string())?;
    state
        .runtime
        .append_event(journal_open)
        .map_err(|error| error.to_string())?;
    Ok(position)
}

pub(super) async fn place_and_verify_protection(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    position: &OpenPosition,
    protection: &ProtectionEvidence,
) -> Result<(), String> {
    let symbol = venue.scoped_symbol(scope)?;
    let exposure = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?;
    let mut orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| error.to_string())?;
    let mut snapshot = protection.check(exposure, position, &orders);
    if exposure != signed_quantity(position) {
        let now = clock.now_ms();
        state.observe(now, scope, snapshot)?;
        state.save(persistence, scope, now).await?;
        return Err("exchange exposure changed before protection confirmation".into());
    }
    let existing = state
        .safety
        .intents
        .values()
        .find(|entry| entry.trade_id == position.trade_id)
        .ok_or("prepared entry intent missing")?;
    let intent_id = existing.intent_id.clone();
    if snapshot.status != ExposureStatus::Protected
        && existing.state == safety::IntentState::EntryFilled
        && !orders.iter().any(|order| {
            order.client_order_id == protection.stop
                || protection.target.as_ref() == Some(&order.client_order_id)
        })
    {
        let now = clock.now_ms();
        state
            .safety
            .intents
            .get_mut(&intent_id)
            .ok_or("prepared entry intent missing")?
            .mark_protection_pending(now);
        if let Some(rec) = &scope.audit {
            rec.protection(
                position,
                protection.stop_trigger,
                protection.target_trigger,
                false,
                now,
            );
        }
        state.observe(now, scope, snapshot)?;
        state.save(persistence, scope, now).await?;
        persistence
            .authorize_exchange_mutation(scope, clock.now_ms())
            .await?;
        // A possibly delivered request is reconciled from venue orders.
        let _placement = venue
            .place_protection_orders(
                &symbol,
                position.direction,
                position.quantity,
                ProtectionRequest {
                    stop: ProtectionLeg {
                        price: position.stop,
                        client_order_id: Some(protection.stop.clone()),
                    },
                    target: position
                        .target
                        .zip(protection.target.clone())
                        .map(|(price, id)| ProtectionLeg {
                            price,
                            client_order_id: Some(id),
                        }),
                },
                position
                    .size_decimals
                    .ok_or("position precision unavailable")?,
                &position.trade_id,
            )
            .await
            .inspect_err(|error| scope.write_failure("place_protection", error));
        orders = venue
            .open_orders(&symbol)
            .await
            .inspect_err(|error| scope.failure("open_orders", error))
            .map_err(|error| error.to_string())?;
        let exposure = venue
            .position_size(&symbol)
            .await
            .inspect_err(|error| scope.failure("position_size", error))
            .map_err(|error| error.to_string())?;
        snapshot = protection.check(exposure, position, &orders);
    }
    let now = clock.now_ms();
    let protected = snapshot.status == ExposureStatus::Protected;
    if let Some(rec) = &scope.audit {
        rec.protection(
            position,
            protection.stop_trigger,
            protection.target_trigger,
            protected,
            now,
        );
    }
    if protected {
        state
            .safety
            .intents
            .get_mut(&intent_id)
            .ok_or("prepared entry intent missing")?
            .mark_protected(now);
    }
    state.observe(now, scope, snapshot)?;
    state.save(persistence, scope, now).await?;
    if !protected {
        return Err("exchange stop or target coverage remains unverified".into());
    }
    Ok(())
}

pub(super) fn record_cancellations(
    scope: &QualificationScope<'_>,
    state: &RuntimeState,
    ids: &[ClientOrderId],
    now: i64,
) {
    let Some(rec) = &scope.audit else { return };
    for id in ids {
        if let Some(entry) = state
            .intents
            .values()
            .find(|e| protection_order_roles(e).contains_key(&id.0))
        {
            Order {
                trade: &entry.trade_id,
                intent: Some(&entry.intent_id),
                client: &id.0,
            }
            .outcome(rec, now, ::audit::OrderOutcomeKind::Cancelled, None);
        }
    }
}

pub(super) fn protection_order_roles(
    entry: &EntryIntent,
) -> std::collections::BTreeMap<String, ExitReason> {
    let mut ids = std::collections::BTreeMap::new();
    ids.insert(entry.stop_client_order_id.clone(), ExitReason::Stop);
    if let Some(target) = &entry.target_client_order_id {
        ids.insert(target.clone(), ExitReason::Target);
    }
    for generation in entry
        .retired_protection
        .iter()
        .chain(entry.pending_protection.iter())
    {
        ids.insert(generation.stop.clone(), ExitReason::Stop);
        if let Some(target) = &generation.target {
            ids.insert(target.clone(), ExitReason::Target);
        }
    }
    ids
}

/// Whether the orders on the venue were touched, so must be read again.
async fn reconcile_protection_generation(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    position: &OpenPosition,
) -> Result<bool, String> {
    let entry = state
        .safety
        .intents
        .values()
        .find(|entry| entry.trade_id == position.trade_id)
        .ok_or("protection generation requires a durable entry")?
        .clone();
    let symbol = venue.scoped_symbol(scope)?;
    let mut generation = position.protection_generation.unwrap_or(0);
    if let Some(pending) = &entry.pending_protection {
        generation = generation.max(pending.generation);
    } else if generation <= entry.protection_generation {
        let ids = ProtectionOrderIds {
            stop: ClientOrderId::new(&entry.stop_client_order_id),
            target: entry
                .target_client_order_id
                .as_ref()
                .map(ClientOrderId::new),
        };
        if venue
            .renewal_due(&ids, position.quantity)
            .await
            .map_err(|e| e.to_string())?
        {
            generation = entry
                .protection_generation
                .checked_add(1)
                .ok_or("protection generation overflow")?;
        }
    }
    if generation <= entry.protection_generation && entry.retired_protection.is_empty() {
        return Ok(false);
    }

    let exposure = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?;
    if exposure != signed_quantity(position) {
        return Err("cannot replace protection while signed exposure is changing".into());
    }
    let mut orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| error.to_string())?;
    let mut protection = ProtectionEvidence::load(venue, &symbol, state, position).await?;
    if generation > entry.protection_generation {
        let pending = entry
            .pending_protection
            .as_ref()
            .filter(|pending| pending.generation == generation);
        let replacement = pending.cloned().unwrap_or_else(|| {
            let prefix = format!(
                "{}:{}:{}:{generation}",
                scope.scope_id(),
                PerpetualRisk::CONTRACT.id,
                position.trade_id
            );
            safety::ProtectionOrderGeneration {
                generation,
                stop: venue.client_order_id(&format!("{prefix}:stop")),
                target: position
                    .target
                    .map(|_| venue.client_order_id(&format!("{prefix}:target"))),
            }
        });
        protection.stop = ClientOrderId::new(&replacement.stop);
        protection.target = replacement.target.as_ref().map(ClientOrderId::new);
        if pending.is_none() {
            let intent = state
                .safety
                .intents
                .get_mut(&entry.intent_id)
                .ok_or("protection intent missing")?;
            if let Some(previous) = intent.pending_protection.replace(replacement.clone()) {
                intent.retired_protection.push(previous);
            }
            state.save(persistence, scope, clock.now_ms()).await?;
            persistence
                .authorize_exchange_mutation(scope, clock.now_ms())
                .await?;
            let _placement = venue
                .place_protection_orders(
                    &symbol,
                    position.direction,
                    position.quantity,
                    ProtectionRequest {
                        stop: ProtectionLeg {
                            price: position.stop,
                            client_order_id: Some(protection.stop.clone()),
                        },
                        target: position.target.zip(protection.target.clone()).map(
                            |(price, id)| ProtectionLeg {
                                price,
                                client_order_id: Some(id),
                            },
                        ),
                    },
                    position
                        .size_decimals
                        .ok_or("position precision unavailable")?,
                    &position.trade_id,
                )
                .await
                .inspect_err(|error| scope.write_failure("place_protection", error));
            orders = venue
                .open_orders(&symbol)
                .await
                .inspect_err(|error| scope.failure("open_orders", error))
                .map_err(|error| error.to_string())?;
        }
        let exposure = venue
            .position_size(&symbol)
            .await
            .inspect_err(|error| scope.failure("position_size", error))
            .map_err(|error| error.to_string())?;
        let verified = protection.check(exposure, position, &orders);
        if let Some(rec) = &scope.audit {
            rec.protection(
                position,
                protection.stop_trigger,
                protection.target_trigger,
                exposure == signed_quantity(position)
                    && verified.status == ExposureStatus::Protected,
                clock.now_ms(),
            );
        }
        if exposure != signed_quantity(position) || verified.status != ExposureStatus::Protected {
            return Err("replacement protection remains unverified".into());
        }
        let intent = state
            .safety
            .intents
            .get_mut(&entry.intent_id)
            .ok_or("protection intent missing")?;
        intent
            .retired_protection
            .push(safety::ProtectionOrderGeneration {
                generation: intent.protection_generation,
                stop: std::mem::replace(&mut intent.stop_client_order_id, replacement.stop),
                target: std::mem::replace(&mut intent.target_client_order_id, replacement.target),
            });
        intent.protection_generation = generation;
        intent.pending_protection = None;
        let now = clock.now_ms();
        intent.mark_protected(now);
        state.observe(now, scope, verified)?;
        state.save(persistence, scope, now).await?;
    }

    // Only retire orders after both the new coverage and signed position
    // have been verified. A lost cancellation reply is reconciled by ID.
    let intent = state
        .safety
        .intents
        .get(&entry.intent_id)
        .ok_or("protection intent missing")?;
    let retired: BTreeSet<_> = intent
        .retired_protection
        .iter()
        .flat_map(|generation| std::iter::once(&generation.stop).chain(generation.target.iter()))
        .collect();
    let cancel: Vec<_> = orders
        .iter()
        .filter(|order| retired.contains(&order.client_order_id.0))
        .map(|order| order.client_order_id.clone())
        .collect();
    if !cancel.is_empty() {
        let exposure = venue
            .position_size(&symbol)
            .await
            .inspect_err(|error| scope.failure("position_size", error))
            .map_err(|error| error.to_string())?;
        if exposure != signed_quantity(position)
            || protection.check(exposure, position, &orders).status != ExposureStatus::Protected
        {
            return Err("cannot retire older orders without verified residual protection".into());
        }
        persistence
            .authorize_exchange_mutation(scope, clock.now_ms())
            .await?;
        let cancellation = venue
            .cancel_by_client_order_ids(&symbol, &cancel)
            .await
            .inspect_err(|error| scope.failure("cancel_by_client_order_ids", error));
        let after = venue
            .open_orders(&symbol)
            .await
            .inspect_err(|error| scope.failure("open_orders", error))
            .map_err(|error| error.to_string())?;
        let exposure = venue
            .position_size(&symbol)
            .await
            .inspect_err(|error| scope.failure("position_size", error))
            .map_err(|error| error.to_string())?;
        let snapshot = protection.check(exposure, position, &after);
        if exposure != signed_quantity(position)
            || snapshot.status != ExposureStatus::Protected
            || after
                .iter()
                .any(|order| cancel.contains(&order.client_order_id))
        {
            return Err(cancellation.err().map_or_else(
                || "protection retirement requires reconciliation".into(),
                |error| error.to_string(),
            ));
        }
        let now = clock.now_ms();
        if cancellation.is_ok() {
            record_cancellations(scope, &state.safety, &cancel, now);
        }
        state.observe(now, scope, snapshot)?;
        state.save(persistence, scope, now).await?;
    }
    Ok(true)
}

pub(super) fn signed_quantity(position: &OpenPosition) -> Decimal {
    match position.direction {
        Direction::Long => position.quantity,
        Direction::Short => -position.quantity,
    }
}

fn closing_direction(direction: Direction) -> Direction {
    match direction {
        Direction::Long => Direction::Short,
        Direction::Short => Direction::Long,
    }
}

/// Journal time for an exchange fill. The venue fill time is used when
/// present; otherwise the local clock, never earlier than the quote it
/// answers. Venue timestamps may lead the local clock by up to
/// `max_clock_skew_ms`, so the result is finally raised to the journal floor
/// (see [`journal_time`]) to keep the event sequence monotonic.
fn fill_timestamp(
    fill: &domain::model::ClientOrderFill,
    from_ms: i64,
    journal_floor_ms: Option<i64>,
    now_ms: i64,
    max_clock_skew_ms: i64,
) -> Result<i64, String> {
    if !risk_engine::valid_clock_skew_ms(max_clock_skew_ms) {
        return Err("invalid clock-skew tolerance".into());
    }
    let time = match fill.last_filled_at {
        Some(time) => i64::try_from(time.0).map_err(|_| "invalid exchange fill timestamp")?,
        None => now_ms.max(from_ms),
    };
    if time < from_ms || time > now_ms.saturating_add(max_clock_skew_ms) {
        return Err("exchange fill time is inconsistent with the order observation".into());
    }
    journal_time(time, journal_floor_ms, max_clock_skew_ms)
}

/// Raise `time` to the last journal event time (`floor`) when that event,
/// stamped by a venue clock running ahead, lies at most `max_clock_skew_ms`
/// later. A larger gap is a real ordering inconsistency and is rejected.
fn journal_time(time: i64, floor: Option<i64>, max_clock_skew_ms: i64) -> Result<i64, String> {
    match floor {
        Some(floor) if floor > time => {
            if floor.saturating_sub(time) > max_clock_skew_ms {
                return Err(
                    "exchange fill time precedes the journal beyond the clock-skew tolerance"
                        .into(),
                );
            }
            Ok(floor)
        }
        _ => Ok(time),
    }
}

fn journal_floor_ms(state: &LiveState) -> Result<Option<i64>, String> {
    state
        .runtime
        .persisted_state()
        .events
        .last()
        .map(|event| {
            i64::try_from(event.timestamp.0).map_err(|_| "invalid journal timestamp".to_string())
        })
        .transpose()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn review_exchange_open(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    position: &OpenPosition,
    funding: Option<&FundingForecast>,
    review_slippage: Option<f64>,
    // Position and orders just read by the caller, with their time.
    observed: Option<(Decimal, Vec<DomainOpenOrder>, i64)>,
    tracker: &mut RunTracker,
) -> Result<PositionRiskDecision, String> {
    let symbol = venue.scoped_symbol(scope)?;
    let protection = ProtectionEvidence::load(venue, &symbol, state, position).await?;
    let risk_config = state.runtime.risk_config();
    let slippage = review_slippage.unwrap_or(risk_config.slippage_bps);
    let thin_book_bps = risk_config.thin_book_bps;
    let max_clock_skew_ms = risk_config.max_clock_skew_ms;
    let (quote, quoted_at) = venue
        .risk_book_quote(&symbol)
        .await
        .inspect_err(|error| scope.failure("risk_book_quote", error))
        .map_err(|error| error.to_string())?;
    let quoted_at_ms = observation_time(quoted_at, clock, max_clock_skew_ms)?;
    let (exposure, orders, protected_at) = match observed {
        Some(observed) => observed,
        None => {
            let exposure = venue
                .position_size(&symbol)
                .await
                .inspect_err(|error| scope.failure("position_size", error))
                .map_err(|error| error.to_string())?;
            let orders = venue
                .open_orders(&symbol)
                .await
                .inspect_err(|error| scope.failure("open_orders", error))
                .map_err(|error| error.to_string())?;
            (exposure, orders, clock.now_ms())
        }
    };
    let verified_at = clock.now_ms();
    let snapshot = protection.check(exposure, position, &orders);
    state.observe(protected_at, scope, snapshot.clone())?;
    if exposure != signed_quantity(position) || snapshot.status != ExposureStatus::Protected {
        state.save(persistence, scope, verified_at).await?;
        return Err(format!(
            "risk review requires reconciliation: {}",
            snapshot.detail
        ));
    }
    let expected_stop = exchange_port::PositionProtection {
        direction: position.direction,
        quantity: position.quantity,
        stop_trigger: protection.stop_trigger,
        target_trigger: None,
    };
    let covered = orders
        .iter()
        .find(|order| {
            order.client_order_id == protection.stop
                && exchange_port::covers(order, &expected_stop, protection.stop_trigger)
        })
        .ok_or("risk review requires reconciliation: stop trigger changed")?;
    let risk_direction = match position.direction {
        Direction::Long => RiskDirection::Long,
        Direction::Short => RiskDirection::Short,
    };
    let executable = executable_close_price(
        &quote,
        risk_direction,
        position.quantity,
        slippage,
        thin_book_bps,
    )
    .map_err(|error| error.to_string())?;
    let mark = quote
        .bid
        .checked_add(quote.ask)
        .and_then(|sum| sum.checked_div(Decimal::from(2)))
        .filter(|value| *value > Decimal::ZERO)
        .ok_or("verified mark unavailable")?;
    let forecast = match funding {
        Some(forecast) => Some(forecast.clone()),
        None => venue
            .funding_forecast(&symbol, &quote, quoted_at_ms, verified_at)
            .await
            .inspect_err(|error| scope.failure("funding_forecast", error))
            .map_err(|error| error.to_string())?,
    };
    sync_funding_through(venue, &mut state.runtime, &symbol, verified_at).await?;
    let event_id = format!(
        "{}:risk:{}:{}:{}",
        position.trade_id,
        if forecast.is_some() {
            "funding"
        } else {
            "book"
        },
        quoted_at_ms,
        position.quantity.normalize()
    );
    let decision = state
        .runtime
        .review_open_position_with_funding(
            &OpenRiskObservations {
                event_id: event_id.clone(),
                trigger: RiskTrigger::Book,
                now_ms: verified_at,
                quote_as_of_ms: quoted_at_ms,
                protection_as_of_ms: protected_at,
                mark_price: mark,
                executable_close_price: executable,
                stop_trigger: protection.stop_trigger,
                stop_covered_quantity: covered.size,
                next_funding_debit_per_unit: Decimal::ZERO,
                action_pending: state.safety.has_unresolved_action(),
            },
            forecast.as_ref(),
        )
        .map_err(|error| error.to_string())?;
    state.verified_mark = Some(mark);
    let request = match &decision {
        PositionRiskDecision::Reduce { request } | PositionRiskDecision::Close { request } => {
            request
        }
        _ => {
            state.save(persistence, scope, verified_at).await?;
            return Ok(decision);
        }
    };
    dispatch_exchange_reduction(
        venue,
        persistence,
        clock,
        scope,
        state,
        position,
        tracker,
        ReductionOrder {
            event_id: &event_id,
            quote: &quote,
            quoted_at_ms,
            quantity: request.quantity,
            emergency: false,
        },
    )
    .await?;
    let remaining_exposure = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?;
    let remaining_orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| error.to_string())?;
    let snapshot = match state.position() {
        Some(residual) => {
            let check = protection.check(remaining_exposure, &residual, &remaining_orders);
            if let Some(rec) = &scope.audit {
                rec.protection(
                    &residual,
                    protection.stop_trigger,
                    protection.target_trigger,
                    check.status == ExposureStatus::Protected,
                    clock.now_ms(),
                );
            }
            check
        }
        None => classify_current(remaining_exposure, None, &remaining_orders),
    };
    let now = clock.now_ms();
    state.observe(now, scope, snapshot)?;
    state.save(persistence, scope, now).await?;
    Ok(decision)
}

struct ReductionOrder<'a> {
    event_id: &'a str,
    quote: &'a MarketQuote,
    quoted_at_ms: i64,
    quantity: Decimal,
    emergency: bool,
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_exchange_reduction(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    position: &OpenPosition,
    tracker: &mut RunTracker,
    order: ReductionOrder<'_>,
) -> Result<Decimal, String> {
    let ReductionOrder {
        event_id,
        quote,
        quoted_at_ms,
        quantity,
        emergency,
    } = order;
    let symbol = venue.scoped_symbol(scope)?;
    let intent_id = safety::RiskIntent::deterministic_id(&position.trade_id, event_id);
    if state.safety.risk_intents.contains_key(&intent_id) {
        return Err("exchange reduction was already recorded for this observation".into());
    }
    let exposure = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?;
    if exposure != signed_quantity(position) {
        return Err("signed exposure changed before reduce-only execution".into());
    }
    let verified_at = clock.now_ms();
    persistence
        .authorize_exchange_mutation(scope, verified_at)
        .await?;
    state.safety.set_lease(OwnershipLease {
        owner: scope.owner.to_string(),
        fencing_epoch: scope.epoch,
        expires_at_ms: verified_at.saturating_add(LEASE_TTL_MS),
    });
    let cloid = venue.client_order_id(&format!(
        "{}:{}:{event_id}",
        scope.scope_id(),
        PerpetualRisk::CONTRACT.id
    ));
    let intent = if emergency {
        state.safety.prepare_emergency_close(
            scope.owner,
            scope.epoch,
            verified_at,
            &position.trade_id,
            event_id,
            scope.market,
            position.direction,
            quantity,
            &cloid,
        )
    } else {
        state.safety.prepare_authorized_risk_action(
            scope.owner,
            scope.epoch,
            verified_at,
            &position.trade_id,
            event_id,
            scope.market,
            position.direction,
            quantity,
            &cloid,
        )
    }
    .map_err(|error| error.to_string())?;
    let observation = safety::OrderObservation {
        bid: quote.bid,
        ask: quote.ask,
        quoted_at_ms,
        signal_candle_open_ms: i64::try_from(position.signal_candle_time.0)
            .map_err(|_| "invalid trade signal timestamp")?,
    };
    let order = state
        .safety
        .risk_intents
        .get_mut(&intent.intent_id)
        .ok_or("prepared risk intent missing")?;
    order.observation = Some(observation);
    order.state = safety::RiskIntentState::Dispatching;
    state.save(persistence, scope, verified_at).await?;
    persistence
        .authorize_exchange_mutation(scope, clock.now_ms())
        .await?;
    tracker.attempted_risk_cloids.push(cloid.clone());
    let id = ClientOrderId::new(&cloid);
    if let Some(rec) = &scope.audit {
        let direction = closing_direction(position.direction);
        match venue.audit_limit_price(&symbol, direction, quote) {
            Some(price) => Order::risk(&intent).submitted(
                rec,
                clock.now_ms(),
                direction,
                quantity,
                price,
                true,
            ),
            None => rec.loss(),
        }
    }
    let ack = venue
        .execute_ioc(
            &symbol,
            closing_direction(position.direction),
            quote,
            quantity,
            true,
            id.clone(),
        )
        .await;
    if let Err(error) = &ack {
        if let Some(rec) = &scope.audit {
            Order::risk(&intent).failed(rec, clock.now_ms(), error);
        }
        let now = clock.now_ms();
        state
            .safety
            .mark_risk_submission_unknown(&intent.intent_id, now)
            .map_err(|error| error.to_string())?;
        state.save(persistence, scope, now).await?;
    }
    let fill = resolve_fill(
        venue,
        id,
        Timestamp(u64::try_from(quoted_at_ms).map_err(|_| "invalid reduction quote time")?),
        ack.as_ref().ok(),
    )
    .await
    .inspect_err(|error| {
        if let Some(rec) = &scope.audit {
            if ack.is_ok() {
                Order::risk(&intent).outcome(
                    rec,
                    clock.now_ms(),
                    ::audit::OrderOutcomeKind::Ambiguous,
                    Some(error),
                );
            }
            rec.failure("resolve_risk_fill", error);
        }
    })
    .map_err(|error| format!("risk fill reconciliation failed: {error}"))?;
    let now = clock.now_ms();
    apply_risk_fill(
        state,
        scope,
        position,
        &intent.intent_id,
        &fill,
        observation,
        now,
    )?;
    state.save(persistence, scope, now).await?;
    tracker.risk_confirmed_quantity = tracker
        .risk_confirmed_quantity
        .checked_add(fill.quantity)
        .ok_or("risk fill quantity overflow")?;
    tracker.confirmed_risk_cloids.push(cloid);
    Ok(fill.quantity)
}

fn apply_risk_fill(
    state: &mut LiveState,
    scope: &QualificationScope<'_>,
    position: &OpenPosition,
    intent_id: &str,
    fill: &domain::model::ClientOrderFill,
    observation: safety::OrderObservation,
    now_ms: i64,
) -> Result<(), String> {
    let max_clock_skew_ms = state.runtime.risk_config().max_clock_skew_ms;
    let intent = state
        .safety
        .risk_intents
        .get(intent_id)
        .ok_or("durable risk intent missing")?;
    if intent.client_order_id != fill.client_order_id.0 || fill.order_ids.len() != 1 {
        return Err("risk fill cannot be attributed to the durable order".into());
    }
    let order_id = *fill
        .order_ids
        .first()
        .ok_or("risk fill order ID unavailable")?;
    let fill_time = fill_timestamp(
        fill,
        observation.quoted_at_ms,
        journal_floor_ms(state)?,
        now_ms,
        max_clock_skew_ms,
    )?;
    let last_event = state
        .runtime
        .persisted_state()
        .events
        .last()
        .ok_or("exchange journal has no position history")?;
    let event_id = format!("{}:fill:{}", scope.scope_id(), fill.client_order_id.0);
    if state
        .runtime
        .persisted_state()
        .events
        .iter()
        .any(|event| event.event_id == event_id)
    {
        return Ok(());
    }
    let event = build_risk_journal_event(
        state.runtime.persisted_state().funding_complete_through,
        last_event.balance,
        position,
        fill,
        observation,
        fill_time,
        scope,
        &event_id,
        if intent.emergency {
            ExitReason::Emergency
        } else {
            ExitReason::Risk
        },
    )?;
    let closed = event.position.is_none();
    if let Some(rec) = &scope.audit {
        Order::risk(intent).filled(
            rec,
            now_ms,
            intent.quantity,
            order_id,
            fill.quantity,
            fill.price,
            fill.fee,
        );
    }
    state
        .safety
        .record_risk_fill(
            intent_id,
            order_id,
            fill.quantity,
            fill.price,
            fill.fee,
            now_ms,
        )
        .map_err(|error| error.to_string())?;
    state
        .runtime
        .append_event(event)
        .map_err(|error| error.to_string())?;
    if closed {
        close_entry_intent(&mut state.safety, &position.trade_id, now_ms)?;
    }
    Ok(())
}

fn close_entry_intent(safety: &mut RuntimeState, trade_id: &str, now: i64) -> Result<(), String> {
    let entry = safety
        .intents
        .values_mut()
        .find(|entry| entry.trade_id == trade_id)
        .ok_or("closed trade is missing its entry intent")?;
    entry.state = safety::IntentState::Closed;
    entry.updated_at_ms = now;
    Ok(())
}

/// Reconcile the account's signed exposure first, then handle the current trade
/// under the same runtime policy used during qualification. This operation is
/// independent of strategy callbacks and operator entry pause.
pub async fn maintain_exchange(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    config: &RiskConfig,
    capital: Decimal,
    entries_paused: bool,
) -> Result<serde_json::Value, String> {
    let symbol = venue.scoped_symbol(scope)?;
    let now = clock.now_ms();
    persistence.authorize_exchange_mutation(scope, now).await?;
    venue.recover_pending().await.map_err(|e| e.to_string())?;
    let checkpoint = persistence.load_checkpoint(scope, now).await?;
    let mut state = match checkpoint {
        Some(checkpoint) => {
            if checkpoint
                .risk
                .scope
                .as_ref()
                .map(|binding| binding.account.as_str())
                != Some(scope.account)
            {
                return Err("exchange checkpoint account does not match".into());
            }
            LiveState {
                runtime: RiskRuntime::restore(
                    scope.bot,
                    scope.network,
                    scope.market,
                    Mode::Exchange,
                    config.clone(),
                    30_000,
                    PerpetualRisk::CONTRACT.id,
                    checkpoint.risk,
                )
                .map_err(|error| error.to_string())?,
                safety: checkpoint.safety,
                revision: checkpoint.revision,
                verified_mark: None,
            }
        }
        None => LiveState {
            runtime: RiskRuntime::new_with_account(
                scope.bot,
                scope.account,
                scope.network,
                scope.market,
                Mode::Exchange,
                config.clone(),
                30_000,
                capital,
                PerpetualRisk::CONTRACT.id,
            )
            .map_err(|error| error.to_string())?,
            safety: RuntimeState::default(),
            revision: 0,
            verified_mark: None,
        },
    };
    if let Some(rec) = &scope.audit {
        rec.intents(&state.safety, None);
    }
    state.runtime.set_audit(scope.audit.clone());
    state
        .safety
        .set_entry_pause(entries_paused, entries_paused.then_some("controller_stop"));
    recover_exchange_entry(venue, persistence, clock, scope, &mut state, &symbol).await?;
    let mut exposure = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?;
    let mut orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| error.to_string())?;
    if let Some(position) = state.position() {
        let settled = exposure == signed_quantity(&position)
            && !state
                .safety
                .risk_intents
                .values()
                .any(|intent| intent.is_unresolved());
        reconcile_exchange_exits(
            venue, clock, scope, &mut state, &symbol, &position, exposure,
        )
        .await?;
        // Save known executions before attempting any subsequent mutation.
        state.save(persistence, scope, clock.now_ms()).await?;
        // Nothing to account for means nothing new to read.
        if !settled {
            exposure = venue
                .position_size(&symbol)
                .await
                .inspect_err(|error| scope.failure("position_size", error))
                .map_err(|error| error.to_string())?;
            orders = venue
                .open_orders(&symbol)
                .await
                .inspect_err(|error| scope.failure("open_orders", error))
                .map_err(|error| error.to_string())?;
        }
    }
    if let Some(position) = state.position() {
        if exposure == signed_quantity(&position)
            && !state
                .safety
                .risk_intents
                .values()
                .any(|intent| intent.is_unresolved())
        {
            let renewed = reconcile_protection_generation(
                venue,
                persistence,
                clock,
                scope,
                &mut state,
                &position,
            )
            .await;
            if renewed.is_err() {
                let proof = ProtectionEvidence::load(venue, &symbol, &state, &position).await?;
                if proof.check(exposure, &position, &orders).status != ExposureStatus::Protected {
                    let mut tracker = RunTracker::default();
                    emergency_close(
                        venue,
                        persistence,
                        clock,
                        scope,
                        &mut state,
                        &position,
                        &mut tracker,
                    )
                    .await?;
                }
            }
            if renewed != Ok(false) {
                exposure = venue
                    .position_size(&symbol)
                    .await
                    .inspect_err(|error| scope.failure("position_size", error))
                    .map_err(|error| error.to_string())?;
                orders = venue
                    .open_orders(&symbol)
                    .await
                    .inspect_err(|error| scope.failure("open_orders", error))
                    .map_err(|error| error.to_string())?;
            }
        }
    }
    let position = state.position();
    if position.is_none() && exposure.is_zero() && !state.safety.has_unresolved_action() {
        let own_ids: BTreeSet<_> = state
            .safety
            .intents
            .values()
            .filter(|entry| entry.state == safety::IntentState::Closed)
            .flat_map(|entry| protection_order_roles(entry).into_keys())
            .collect();
        let cancel: Vec<_> = orders
            .iter()
            .filter(|order| own_ids.contains(&order.client_order_id.0))
            .map(|order| order.client_order_id.clone())
            .collect();
        if !cancel.is_empty() {
            persistence
                .authorize_exchange_mutation(scope, clock.now_ms())
                .await?;
            venue
                .cancel_by_client_order_ids(&symbol, &cancel)
                .await
                .inspect_err(|error| scope.failure("cancel_by_client_order_ids", error))
                .map_err(|error| error.to_string())?;
            orders = venue
                .open_orders(&symbol)
                .await
                .inspect_err(|error| scope.failure("open_orders", error))
                .map_err(|error| error.to_string())?;
            exposure = venue
                .position_size(&symbol)
                .await
                .inspect_err(|error| scope.failure("position_size", error))
                .map_err(|error| error.to_string())?;
            if !orders.iter().any(|o| cancel.contains(&o.client_order_id)) {
                record_cancellations(scope, &state.safety, &cancel, clock.now_ms());
            }
        }
    }

    let now = clock.now_ms();
    let snapshot = match &position {
        Some(position) => {
            let evidence = ProtectionEvidence::load(venue, &symbol, &state, position).await?;
            let value = evidence.check(exposure, position, &orders);
            if let Some(rec) = &scope.audit {
                rec.protection(
                    position,
                    evidence.stop_trigger,
                    evidence.target_trigger,
                    value.status == ExposureStatus::Protected,
                    now,
                );
            }
            value
        }
        None => classify_current(exposure, None, &orders),
    };
    state.observe(now, scope, snapshot.clone())?;
    if !state.safety.has_unresolved_action()
        && (exposure.is_zero() && position.is_none()
            || position
                .as_ref()
                .is_some_and(|position| exposure == signed_quantity(position)))
    {
        refresh_exchange_day(venue, &symbol, &mut state.runtime, now).await?;
        if position.is_none() {
            let accounting = state
                .runtime
                .accounting(now, None)
                .map_err(|error| error.to_string())?;
            state
                .runtime
                .observe_daily_loss(now, accounting.equity)
                .map_err(|error| error.to_string())?;
        }
    }
    state.save(persistence, scope, now).await?;

    if let Some(position) = position {
        if exposure == signed_quantity(&position)
            && snapshot.status == ExposureStatus::Protected
            && !state.safety.has_unresolved_action()
        {
            release_verified_entry_reservation(
                venue,
                persistence,
                scope,
                &mut state,
                &position.trade_id,
                clock.now_ms(),
            )
            .await?;
            let mut tracker = RunTracker::default();
            review_exchange_open(
                venue,
                persistence,
                clock,
                scope,
                &mut state,
                &position,
                None,
                None,
                Some((exposure, orders, now)),
                &mut tracker,
            )
            .await?;
        } else if exposure == signed_quantity(&position)
            && !state
                .safety
                .risk_intents
                .values()
                .any(|intent| intent.is_unresolved())
        {
            let protection = ProtectionEvidence::load(venue, &symbol, &state, &position).await?;
            if place_and_verify_protection(
                venue,
                persistence,
                clock,
                scope,
                &mut state,
                &position,
                &protection,
            )
            .await
            .is_err()
            {
                let mut tracker = RunTracker::default();
                emergency_close(
                    venue,
                    persistence,
                    clock,
                    scope,
                    &mut state,
                    &position,
                    &mut tracker,
                )
                .await?;
            } else {
                release_verified_entry_reservation(
                    venue,
                    persistence,
                    scope,
                    &mut state,
                    &position.trade_id,
                    clock.now_ms(),
                )
                .await?;
            }
        }
    } else if exposure.is_zero() && !state.safety.has_unresolved_action() {
        let closed: Vec<_> = state
            .safety
            .intents
            .values()
            .filter(|entry| {
                entry.state == safety::IntentState::Closed && entry.account_reservation_id.is_some()
            })
            .map(|entry| entry.trade_id.clone())
            .collect();
        for trade_id in closed {
            release_verified_entry_reservation(
                venue,
                persistence,
                scope,
                &mut state,
                &trade_id,
                clock.now_ms(),
            )
            .await?;
        }
    }
    let now = clock.now_ms();
    let risk = state.runtime.persisted_state();
    let equity = i64::try_from(risk.funding_complete_through.0)
        .ok()
        .map(|through| through.min(now))
        .filter(|&as_of| {
            now.saturating_sub(as_of) <= 30_000
                && risk
                    .events
                    .last()
                    .is_none_or(|event| event.timestamp.0 <= as_of as u64)
        })
        .and_then(|as_of| state.runtime.accounting(as_of, state.verified_mark).ok())
        .map(|accounting| accounting.equity);
    let mut status =
        crate::runtime_status::build_effective_state(&crate::runtime_status::RuntimeStatusInput {
            runtime: &state.runtime,
            safety: &state.safety,
            now_ms: now,
            safety_config: &crate::runtime_status::EXCHANGE_FRESHNESS,
            equity,
            portfolio_decision: None,
        })?;
    // Price of the open position, for readers of the saved state.
    if let (Some(price), Some(fields)) = (state.verified_mark, status.as_object_mut()) {
        fields.insert(
            "mark".into(),
            serde_json::json!({"price": price, "observedAtMs": now}),
        );
    }
    Ok(status)
}

pub(super) async fn release_verified_entry_reservation(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    trade_id: &str,
    now: i64,
) -> Result<bool, String> {
    let entry = state
        .safety
        .intents
        .values_mut()
        .find(|entry| entry.trade_id == trade_id)
        .ok_or("entry reservation intent unavailable")?;
    let Some(reservation) = entry.account_reservation_id.clone() else {
        return Ok(true);
    };
    let scope_id = scope.scope_id();
    if persistence
        .release_entry(
            &scope.account_guard_scope(&scope_id, venue.broker()),
            &reservation,
            now,
        )
        .await
        .is_err()
    {
        return Ok(false);
    }
    entry.account_reservation_id = None;
    state.save(persistence, scope, now).await?;
    Ok(true)
}

pub(super) async fn emergency_close(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    position: &OpenPosition,
    tracker: &mut RunTracker,
) -> Result<Decimal, String> {
    let symbol = venue.scoped_symbol(scope)?;
    let (quote, as_of) = venue
        .top_of_book_quote(&symbol, 500.0)
        .await
        .inspect_err(|error| scope.failure("top_of_book_quote", error))
        .map_err(|error| error.to_string())?;
    let quoted_at_ms =
        observation_time(as_of, clock, state.runtime.risk_config().max_clock_skew_ms)?;
    let event_id = format!(
        "{}:emergency:{quoted_at_ms}:{}",
        position.trade_id,
        position.quantity.normalize()
    );
    dispatch_exchange_reduction(
        venue,
        persistence,
        clock,
        scope,
        state,
        position,
        tracker,
        ReductionOrder {
            event_id: &event_id,
            quote: &quote,
            quoted_at_ms,
            quantity: position.quantity,
            emergency: true,
        },
    )
    .await
}

async fn refresh_exchange_day(
    venue: &dyn QualificationVenue,
    symbol: &Symbol,
    runtime: &mut RiskRuntime,
    now: i64,
) -> Result<(), String> {
    if runtime.persisted_state().events.is_empty() {
        runtime
            .mark_funding_complete_through(Timestamp(
                u64::try_from(now).map_err(|_| "invalid exchange observation time")?,
            ))
            .map_err(|error| error.to_string())?;
    } else {
        sync_funding_through(venue, runtime, symbol, now).await?;
    }
    let day = runtime.day();
    if day.is_some_and(|day| day.covers_day(now)) {
        return Ok(());
    }
    let (accounting, allocation) = if day.is_some() {
        let at =
            chrono::DateTime::from_timestamp_millis(now).ok_or("invalid exchange opening time")?;
        let cutoff = at
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .ok_or("invalid exchange day cutoff")?
            .and_utc()
            .timestamp_millis();
        let mark = if runtime.accounting_before(cutoff, None).is_err() {
            Some(
                venue
                    .midnight_mark(
                        symbol,
                        Timestamp(
                            u64::try_from(cutoff).map_err(|_| "invalid exchange day cutoff")?,
                        ),
                    )
                    .await
                    .map_err(|error| error.to_string())?,
            )
        } else {
            None
        };
        (
            runtime.accounting_before(cutoff, mark),
            runtime.active_allocation(cutoff - 1),
        )
    } else {
        (
            runtime.accounting(now, None),
            runtime.active_allocation(now),
        )
    };
    let accounting = accounting.map_err(|error| error.to_string())?;
    runtime
        .open_day(
            now,
            accounting.settled_balance,
            accounting.unrealized_price_pnl,
            allocation,
        )
        .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) async fn recover_exchange_entry(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    symbol: &Symbol,
) -> Result<(), String> {
    let Some(entry) = state
        .safety
        .intents
        .values()
        .find(|entry| entry.is_unresolved() && entry.journal_event_id.is_none())
        .cloned()
    else {
        return Ok(());
    };
    let id = ClientOrderId::new(&entry.entry_client_order_id);
    let at =
        Timestamp(u64::try_from(entry.created_at_ms).map_err(|_| "invalid pending entry time")?);
    let undispatched = entry.state == safety::IntentState::Prepared && entry.observation.is_some();
    let evidence = if undispatched {
        None
    } else {
        venue
            .find_order_fills(id.clone(), at)
            .await
            .inspect_err(|error| scope.failure("find_order_fills", error))
            .map_err(|error| error.to_string())?
    };
    let now = clock.now_ms();
    if let Some(fill) = evidence {
        record_exchange_open(state, scope, &entry.intent_id, &fill, now)?;
        state.save(persistence, scope, now).await?;
    } else if undispatched
        || venue
            .definitively_unfilled(symbol, &id)
            .await
            .inspect_err(|error| scope.failure("definitively_unfilled", error))
            .map_err(|error| error.to_string())?
    {
        if !undispatched {
            if let Some(rec) = &scope.audit {
                Order::entry(&entry).outcome(rec, now, ::audit::OrderOutcomeKind::Unfilled, None);
            }
        }
        let mut entry = entry;
        entry.state = safety::IntentState::Closed;
        entry.updated_at_ms = now;
        state
            .safety
            .update_intent(entry)
            .map_err(|error| error.to_string())?;
        state.save(persistence, scope, now).await?;
        let scope_id = scope.scope_id();
        persistence
            .release_entry(
                &scope.account_guard_scope(&scope_id, venue.broker()),
                &reservation_id(&scope_id, &id.0),
                now,
            )
            .await?;
    }
    Ok(())
}

enum ConfirmedReduction {
    Risk {
        intent: safety::RiskIntent,
        fill: domain::model::ClientOrderFill,
    },
    Protective {
        fill: domain::model::ProtectiveFill,
        reason: ExitReason,
    },
}

impl ConfirmedReduction {
    fn quantity(&self) -> Decimal {
        match self {
            Self::Risk { fill, .. } => fill.quantity,
            Self::Protective { fill, .. } => fill.size,
        }
    }

    fn timestamp(&self, now: Timestamp) -> Timestamp {
        match self {
            Self::Risk { fill, .. } => fill.last_filled_at.unwrap_or(now),
            Self::Protective { fill, .. } => fill.time,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn reconcile_exchange_exits(
    venue: &dyn QualificationVenue,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    state: &mut LiveState,
    symbol: &Symbol,
    position: &OpenPosition,
    exposure: Decimal,
) -> Result<(), String> {
    if !exposure.is_zero()
        && exposure.is_sign_negative() != signed_quantity(position).is_sign_negative()
    {
        return Err("signed venue position differs from the tracked trade".into());
    }
    let reduced = position
        .quantity
        .checked_sub(exposure.abs())
        .filter(|quantity| *quantity >= Decimal::ZERO)
        .ok_or("venue exposure exceeds the tracked trade")?;
    let mut confirmed = Vec::new();
    if let Some(intent) = state
        .safety
        .risk_intents
        .values()
        .find(|intent| intent.trade_id == position.trade_id && intent.is_unresolved())
        .cloned()
    {
        let id = ClientOrderId::new(&intent.client_order_id);
        let at = Timestamp(
            u64::try_from(intent.created_at_ms).map_err(|_| "invalid pending reduction time")?,
        );
        match venue
            .find_order_fills(id.clone(), at)
            .await
            .inspect_err(|error| scope.failure("find_order_fills", error))
            .map_err(|error| error.to_string())?
        {
            Some(fill) => confirmed.push(ConfirmedReduction::Risk { intent, fill }),
            None if venue
                .definitively_unfilled(symbol, &id)
                .await
                .inspect_err(|error| scope.failure("definitively_unfilled", error))
                .map_err(|error| error.to_string())? =>
            {
                let now = clock.now_ms();
                if let Some(rec) = &scope.audit {
                    Order::risk(&intent).outcome(
                        rec,
                        now,
                        ::audit::OrderOutcomeKind::Unfilled,
                        None,
                    );
                }
                state
                    .safety
                    .reconcile_risk_no_fill(&intent.intent_id, now)
                    .map_err(|error| error.to_string())?;
            }
            None => {}
        }
    }
    if reduced > Decimal::ZERO {
        let entry = state
            .safety
            .intents
            .values()
            .find(|entry| entry.trade_id == position.trade_id)
            .ok_or("protective fills require a durable entry")?;
        let roles = protection_order_roles(entry);
        let known_ids: Vec<_> = roles.keys().map(ClientOrderId::new).collect();
        let mut seen: BTreeSet<_> = state
            .runtime
            .persisted_state()
            .events
            .iter()
            .map(|event| event.event_id.clone())
            .collect();
        let fills = venue
            .protective_fills(symbol, position.opened_at, &known_ids)
            .await
            .inspect_err(|error| scope.failure("protective_fills", error))
            .map_err(|error| error.to_string())?;
        for fill in fills {
            let event_id = format!("{}:protection:{}", scope.scope_id(), fill.tid);
            if seen.insert(event_id) {
                let reason = *roles
                    .get(&fill.client_order_id.0)
                    .ok_or("protective fill belongs to another order")?;
                confirmed.push(ConfirmedReduction::Protective { fill, reason });
            }
        }
    }
    let confirmed_quantity = confirmed.iter().try_fold(Decimal::ZERO, |total, fill| {
        total
            .checked_add(fill.quantity())
            .ok_or("confirmed exchange reduction overflow")
    })?;
    if confirmed_quantity != reduced {
        return Err("venue exposure is awaiting authoritative fill accounting".into());
    }
    let now = clock.now_ms();
    let observed = Timestamp(u64::try_from(now).map_err(|_| "invalid exchange observation time")?);
    confirmed.sort_by_key(|item| item.timestamp(observed));
    for action in confirmed {
        let position = state
            .position()
            .ok_or("exchange fill exceeds the journal residual")?;
        match action {
            ConfirmedReduction::Risk { intent, fill } => {
                let observation = intent
                    .observation
                    .ok_or("pending risk action has no quote evidence")?;
                apply_risk_fill(
                    state,
                    scope,
                    &position,
                    &intent.intent_id,
                    &fill,
                    observation,
                    now,
                )?;
            }
            ConfirmedReduction::Protective { fill, reason } => {
                let max_clock_skew_ms = state.runtime.risk_config().max_clock_skew_ms;
                let at =
                    i64::try_from(fill.time.0).map_err(|_| "invalid protective fill timestamp")?;
                if at > now.saturating_add(max_clock_skew_ms) {
                    return Err("protective fill timestamp is in the future".into());
                }
                let at = journal_time(at, journal_floor_ms(state)?, max_clock_skew_ms)?;
                let last = state
                    .runtime
                    .persisted_state()
                    .events
                    .last()
                    .ok_or("protective fill has no ledger position")?;
                let prior_balance = last.balance;
                let trade_id = position.trade_id.clone();
                let observation = safety::OrderObservation {
                    bid: fill.price,
                    ask: fill.price,
                    quoted_at_ms: at,
                    signal_candle_open_ms: i64::try_from(position.signal_candle_time.0)
                        .map_err(|_| "invalid trade signal timestamp")?,
                };
                let event_id = format!("{}:protection:{}", scope.scope_id(), fill.tid);
                if let Some(rec) = &scope.audit {
                    Order {
                        trade: &trade_id,
                        intent: None,
                        client: &fill.client_order_id.0,
                    }
                    .filled(
                        rec,
                        now,
                        position.quantity,
                        fill.order_id,
                        fill.size,
                        fill.price,
                        fill.fee,
                    );
                }
                let event = build_risk_journal_event(
                    state.runtime.persisted_state().funding_complete_through,
                    prior_balance,
                    &position,
                    &domain::model::ClientOrderFill {
                        client_order_id: fill.client_order_id,
                        order_ids: vec![fill.order_id],
                        fill_ids: vec![fill.tid],
                        price: fill.price,
                        quantity: fill.size,
                        fee: fill.fee,
                        realized_pnl: Some(fill.closed_pnl),
                        last_filled_at: Some(fill.time),
                    },
                    observation,
                    at,
                    scope,
                    &event_id,
                    reason,
                )?;
                let closed = event.position.is_none();
                state
                    .runtime
                    .append_event(event)
                    .map_err(|error| error.to_string())?;
                if closed {
                    close_entry_intent(&mut state.safety, &trade_id, now)?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn observation_time(
    venue_time: Timestamp,
    clock: &dyn Clock,
    max_clock_skew_ms: i64,
) -> Result<i64, String> {
    if !risk_engine::valid_clock_skew_ms(max_clock_skew_ms) {
        return Err("invalid clock-skew tolerance".into());
    }
    let now = clock.now_ms();
    let venue_ms = i64::try_from(venue_time.0).map_err(|_| "invalid quote timestamp")?;
    if venue_ms <= 0
        || venue_ms.saturating_sub(now) > max_clock_skew_ms
        || now.saturating_sub(venue_ms) > 30_000
    {
        return Err("quote timestamp is stale or unverified".into());
    }
    Ok(venue_ms)
}

#[allow(clippy::too_many_arguments)]
fn build_risk_journal_event(
    funding_complete_through: Timestamp,
    previous_balance: Decimal,
    position: &OpenPosition,
    fill: &domain::model::ClientOrderFill,
    quote: safety::OrderObservation,
    fill_time: i64,
    scope: &QualificationScope<'_>,
    event_id: &str,
    reason: ExitReason,
) -> Result<JournalEvent, String> {
    if fill.quantity <= Decimal::ZERO || fill.quantity > position.quantity {
        return Err("risk fill quantity is inconsistent with exposure".into());
    }
    let gross = match position.direction {
        Direction::Long => fill
            .price
            .checked_sub(position.entry_price)
            .and_then(|diff| diff.checked_mul(fill.quantity)),
        Direction::Short => position
            .entry_price
            .checked_sub(fill.price)
            .and_then(|diff| diff.checked_mul(fill.quantity)),
    }
    .ok_or("realized P&L overflow")?;
    let closed_entry_fee = fill
        .quantity
        .checked_mul(position.entry_fee)
        .and_then(|value| value.checked_div(position.quantity))
        .ok_or("entry fee attribution overflow")?;
    let realized = gross
        .checked_sub(closed_entry_fee)
        .and_then(|value| value.checked_sub(fill.fee))
        .ok_or("realized P&L overflow")?;
    let balance = previous_balance
        .checked_add(gross)
        .and_then(|value| value.checked_sub(fill.fee))
        .ok_or("balance overflow")?;
    let residual_quantity = position
        .quantity
        .checked_sub(fill.quantity)
        .ok_or("fill exceeds position")?;
    let closing = residual_quantity.is_zero();
    let residual_position = if closing {
        None
    } else {
        let residual_entry_fee = position
            .entry_fee
            .checked_sub(closed_entry_fee)
            .ok_or("entry fee overflow")?;
        let protection_generation = if matches!(reason, ExitReason::Stop | ExitReason::Target) {
            Some(
                position
                    .protection_generation
                    .unwrap_or(0)
                    .checked_add(1)
                    .ok_or("protection generation overflow")?,
            )
        } else {
            position.protection_generation
        };
        Some(OpenPosition {
            quantity: residual_quantity,
            protection_generation,
            entry_fee: residual_entry_fee,
            ..position.clone()
        })
    };
    Ok(JournalEvent {
        bot_name: scope.bot.to_string(),
        network: scope.network.to_string(),
        mode: Mode::Exchange,
        event_id: event_id.to_string(),
        trade_id: position.trade_id.clone(),
        event_type: if closing {
            EventType::Close
        } else {
            EventType::Reduce
        },
        market: scope.market.to_string(),
        direction: position.direction,
        timestamp: Timestamp(fill_time.max(0) as u64),
        quote_timestamp: Timestamp(quote.quoted_at_ms.max(0) as u64),
        signal_candle_time: position.signal_candle_time,
        bid: quote.bid,
        ask: quote.ask,
        price: fill.price,
        quantity: fill.quantity,
        spread: quote.ask - quote.bid,
        slippage: match position.direction {
            Direction::Long => (quote.bid - fill.price).max(Decimal::ZERO),
            Direction::Short => (fill.price - quote.ask).max(Decimal::ZERO),
        },
        fee: fill.fee,
        balance,
        stop: position.stop,
        target: position.target,
        reason,
        realized_pnl: Some(realized),
        funding: None,
        exit_price_source: Some(ExitPriceSource::VenueFill),
        exit_evidence: Some(journal::ExitEvidence {
            quote_source: match reason {
                ExitReason::Stop | ExitReason::Target => domain::trace::QuoteSource::FillDerived,
                _ => domain::trace::QuoteSource::Book,
            },
            client_order_id: Some(fill.client_order_id.0.clone()),
            order_ids: fill.order_ids.clone(),
            fill_ids: fill.fill_ids.clone(),
            candle_available: false,
            strategy_candle_close: None,
            funding_complete_through,
        }),
        trigger_candle: None,
        position: residual_position,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn fill(last_filled_at: Option<u64>) -> domain::model::ClientOrderFill {
        domain::model::ClientOrderFill {
            client_order_id: ClientOrderId::new("0x1"),
            order_ids: vec![1],
            fill_ids: Vec::new(),
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            fee: Decimal::ZERO,
            realized_pnl: None,
            last_filled_at: last_filled_at.map(Timestamp),
        }
    }

    #[test]
    fn venue_ahead_then_local_fill_times_stay_in_journal_order() {
        let now = 1_800_000_000_000_i64;
        // A venue clock 500 ms ahead stamps the first event in the local future.
        let first = fill_timestamp(&fill(Some(now as u64 + 500)), now, None, now, 1_000).unwrap();
        assert_eq!(first, now + 500);
        // The next fill has no venue time and falls back to the local clock,
        // which is still behind the previous event: it must not precede it.
        let second = fill_timestamp(&fill(None), now + 100, Some(first), now + 100, 1_000).unwrap();
        assert!(second >= first);
        // A local fallback never precedes the venue-ahead quote it answers.
        assert!(fill_timestamp(&fill(None), now + 400, None, now, 1_000).unwrap() >= now + 400);
        // An ordering gap larger than the tolerance is a real inconsistency.
        assert!(
            fill_timestamp(&fill(Some(now as u64)), now, Some(now + 1_001), now, 1_000).is_err()
        );
        assert!(journal_time(now, Some(now + 1_001), 1_000).is_err());
        assert_eq!(journal_time(now + 10, Some(now), 1_000).unwrap(), now + 10);
    }
}
