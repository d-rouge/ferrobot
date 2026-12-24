use std::time::Duration;

use chrono::{Timelike, Utc};
use domain::model::{ClientOrderId, Direction as VenueDirection, Symbol, Timestamp};
use domain::Decimal;
use exchange_port::Provider;
use hyperliquid::HyperliquidAdapter;
use journal::{EventType, ExitReason};
use risk_engine::{AccountRiskLimits, Direction, RiskConfig, RiskSignal, StopLoss, TakeProfit};
use roboperp_bot::protection_policy::{modify_protective_stop, StopModificationRequest};
use roboperp_bot::qualification::{
    cleanup_run, maintain_exchange, run_exchange_entry, Clock, ExchangeEntry,
    QualificationPersistence, QualificationScope, QualificationVenue, RunTracker, ENTRY_INTERVAL,
    LEASE_TTL_MS,
};
use telemetry::MongoStore;

use super::SystemClock;

#[path = "protection_failure.rs"]
mod protection_failure;
use protection_failure::RejectProtection;

pub(super) async fn run(
    scenario: &str,
    adapter: &HyperliquidAdapter,
    store: &MongoStore,
    account: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let expected = match scenario {
        "stop" => Some(ExitReason::Stop),
        "target" => Some(ExitReason::Target),
        "emergency" => Some(ExitReason::Emergency),
        "replace_rejected" => None,
        "funding" => None,
        _ => return Err("expected stop, target, emergency, replace_rejected or funding".into()),
    };
    let boundary = if scenario == "funding" {
        let now = Utc::now();
        let hour = now
            .with_minute(0)
            .and_then(|time| time.with_second(0))
            .and_then(|time| time.with_nanosecond(0))
            .ok_or("invalid UTC hour")?;
        let mut next = hour + chrono::TimeDelta::hours(1);
        if (next - now).num_seconds() < 30 {
            next += chrono::TimeDelta::hours(1);
        }
        let wait_ms = (next - now).num_milliseconds().saturating_sub(60_000);
        if let Ok(wait_ms) = u64::try_from(wait_ms) {
            eprintln!("Funding scenario opens one minute before {next}");
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        }
        Some(next.timestamp_millis())
    } else {
        None
    };
    let clock = SystemClock;
    let started_at = clock.now_ms();
    let bot = format!("roboperp-testnet-{scenario}-{started_at}");
    let owner = format!("qualification-{}", std::process::id());
    let scope = QualificationScope {
        audit: None,
        bot: &bot,
        account,
        network: "testnet",
        market: "BTC",
        owner: &owner,
        epoch: 0,
    };
    let lease_id = scope.scope_id();
    let lease = store
        .acquire_lease(&lease_id, &owner, LEASE_TTL_MS, started_at)
        .await?;
    let scope = QualificationScope {
        epoch: lease.epoch,
        ..scope
    };
    let mut tracker = RunTracker::default();
    let result = observe_lifecycle(
        adapter,
        store,
        &scope,
        expected,
        boundary,
        scenario,
        &mut tracker,
    )
    .await;
    let mut cleanup = cleanup_run(adapter, store, &clock, &scope, &mut tracker).await;
    for _ in 0..3 {
        if cleanup.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        cleanup = cleanup_run(adapter, store, &clock, &scope, &mut tracker).await;
    }
    store
        .release_lease(&lease_id, &owner, scope.epoch, clock.now_ms())
        .await?;
    let cleanup = cleanup.map_err(|error| {
        format!("qualification result {result:?}; verified cleanup failed: {error}")
    })?;
    let remaining_orders = if cleanup.performed {
        Some(
            adapter
                .open_orders(&Symbol::from(scope.market))
                .await?
                .len(),
        )
    } else {
        None
    };
    println!(
        "{}",
        serde_json::json!({
            "network": "testnet",
            "market": "BTC",
            "scenario": scenario,
            "entryQuantity": tracker.entry_quantity.to_string(),
            "evidence": result.as_ref().ok(),
            "remainingPosition": cleanup.performed.then(|| cleanup.remaining_position.to_string()),
            "remainingOrders": remaining_orders,
            "remainingOwnedOrders": cleanup.performed.then_some(cleanup.remaining_owned_orders),
            "cleanupClosedQuantity": cleanup.closed_quantity.to_string(),
        })
    );
    result?;
    if remaining_orders != Some(0) {
        return Err("qualification requires verified cleanup with zero open orders".into());
    }
    Ok(())
}

async fn observe_lifecycle(
    adapter: &HyperliquidAdapter,
    store: &MongoStore,
    scope: &QualificationScope<'_>,
    expected: Option<ExitReason>,
    boundary: Option<i64>,
    scenario: &str,
    tracker: &mut RunTracker,
) -> Result<serde_json::Value, String> {
    let clock = SystemClock;
    let symbol = Symbol::from(scope.market);
    let fees = adapter.fees().await.map_err(|error| error.to_string())?;
    let (book, _) = adapter
        .top_of_book_quote(2.0)
        .await
        .map_err(|error| error.to_string())?;
    let now = clock.now_ms();
    let close = now.div_euclid(ENTRY_INTERVAL) * ENTRY_INTERVAL;
    let capital = Decimal::from(25);
    let stop_fraction = if expected == Some(ExitReason::Stop) {
        0.00015
    } else {
        0.008
    };
    let target_fraction = if expected == Some(ExitReason::Target) {
        0.0005
    } else {
        0.015
    };
    let direction = match std::env::var("QUALIFY_DIRECTION").as_deref() {
        Ok("short") if matches!(scenario, "stop" | "target") => Direction::Short,
        Ok("long") | Err(_) => Direction::Long,
        _ => return Err("invalid qualification direction".into()),
    };
    let (stop, target, side) = match direction {
        Direction::Long => (
            book.bid.as_f64() * (1.0 - stop_fraction),
            book.ask.as_f64() * (1.0 + target_fraction),
            "LONG",
        ),
        Direction::Short => (
            book.ask.as_f64() * (1.0 + stop_fraction),
            book.bid.as_f64() * (1.0 - target_fraction),
            "SHORT",
        ),
    };
    let config = RiskConfig {
        market: scope.market.into(),
        max_daily_trades: 1,
        max_daily_loss: 0.05,
        max_drawdown_pct: 0.0,
        max_spread_bps: 0.0,
        max_atr_pct: 0.0,
        cooldown_candles: 1,
        fee_bps: fees.taker.as_f64() * 10_000.0,
        slippage_bps: 2.0,
        stop_gap_bps: risk_engine::DEFAULT_STOP_GAP_BPS,
        thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        risk_per_trade: 0.02,
        leverage: 1.0,
        min_order_value_usd: 10.0,
        max_margin_utilization: 1.0,
        max_account_notional_usd: 30.0,
        paper_capital_usd: capital.as_f64(),
    };
    let signal = RiskSignal {
        id: format!("{}:{}:{side}", scope.market, close - ENTRY_INTERVAL),
        market: scope.market.into(),
        direction,
        candle_open_time: close - ENTRY_INTERVAL,
        candle_close_time: close,
        entry_interval_ms: ENTRY_INTERVAL,
        atr: None,
        stop_loss: StopLoss::Price(stop),
        take_profit: Some(TakeProfit::Price(target)),
    };
    let fault = RejectProtection(adapter);
    let venue: &dyn QualificationVenue = if scenario == "emergency" {
        &fault
    } else {
        adapter
    };
    let entry = run_exchange_entry(
        venue,
        store,
        &clock,
        scope,
        tracker,
        &ExchangeEntry {
            signal: &signal,
            config: &config,
            capital,
            portfolio_limits: AccountRiskLimits {
                max_notional_usd: 30.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.05,
            },
            entries_paused: false,
            operator_paused: None,
        },
    )
    .await;
    if let Err(error) = &entry {
        if !tracker.entry_confirmed {
            return Err(error.clone());
        }
        eprintln!("Entry fill confirmed and protection awaiting reconciliation: {error}");
    }
    if scenario == "emergency" && entry.is_ok() {
        return Err("emergency scenario expected unverified protection".into());
    }
    if scenario == "replace_rejected" {
        entry?;
        return verify_rejected_replacement(adapter, store, scope, &symbol, &fault).await;
    }
    eprintln!(
        "Watching lifecycle for {} BTC (stop {stop:.1}, target {target:.1})",
        tracker.entry_quantity
    );
    let wait = std::env::var("QUALIFY_WAIT_SECONDS")
        .ok()
        .map(|value| value.parse::<i64>())
        .transpose()
        .map_err(|error| error.to_string())?
        .unwrap_or(600);
    if !(15..=600).contains(&wait) {
        return Err("qualification wait must be between 15 and 600 seconds".into());
    }
    let deadline = boundary.map_or(now + wait * 1_000, |at| at + 90_000);
    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());
    let mut last_error = None;
    let mut observation_gap = None;
    while clock.now_ms() < deadline {
        let current = clock.now_ms();
        if let Some(at) =
            boundary.filter(|at| current >= at.saturating_sub(15_000) && current < *at)
        {
            let until = at + 10_000;
            let backfill_delay =
                u64::try_from(until - current).map_err(|error| error.to_string())?;
            tokio::select! {
                _ = &mut shutdown => return Err("qualification interrupted".into()),
                _ = tokio::time::sleep(Duration::from_millis(backfill_delay)) => {},
            }
            observation_gap = Some((current, clock.now_ms()));
        }
        let status = maintain_exchange(venue, store, &clock, scope, &config, capital, true).await;
        if let Err(error) = status {
            if last_error.as_ref() != Some(&error) {
                eprintln!("Exchange reconciliation pending: {error}");
                last_error = Some(error);
            }
        }
        let check_at = clock.now_ms();
        let checkpoint = store
            .load_checkpoint(scope, check_at)
            .await?
            .ok_or("shared runtime checkpoint unavailable")?;
        if let Some(exit) = checkpoint
            .risk
            .events
            .last()
            .filter(|event| event.event_type == EventType::Close)
        {
            if Some(exit.reason) != expected {
                return Err(format!(
                    "position closed before the required evidence ({:?})",
                    exit.reason
                ));
            }
            if scenario == "emergency"
                && !checkpoint.safety.risk_intents.values().any(|intent| {
                    intent.trade_id == exit.trade_id && intent.emergency && !intent.is_unresolved()
                })
            {
                return Err("no confirmed durable emergency intent for the close".into());
            }
            return Ok(serde_json::json!({
                "exitReason": exit.reason,
                "fillTime": exit.timestamp,
                "filledQuantity": exit.quantity.to_string(),
                "price": exit.price.to_string(),
                "fee": exit.fee.to_string(),
                "priceSource": exit.exit_price_source,
                "injectedProtectionRejection": scenario == "emergency",
            }));
        }
        if let Some(at) = boundary.filter(|at| *at <= check_at) {
            let start = Timestamp(u64::try_from(at).map_err(|error| error.to_string())?);
            if let Some(payment) = checkpoint.risk.funding.iter().find(|payment| {
                payment.settled_at >= start && payment.settled_at.0 <= start.0.saturating_add(5_000)
            }) {
                let end = Timestamp(u64::try_from(check_at).map_err(|error| error.to_string())?);
                let payments = adapter
                    .funding_charges(&symbol, start, end)
                    .await
                    .map_err(|error| error.to_string())?;
                let matching = payments
                    .iter()
                    .filter(|charge| {
                        charge.charge_time == payment.settled_at && charge.amount == payment.amount
                    })
                    .count();
                if matching != 1 || checkpoint.risk.funding_complete_through < payment.settled_at {
                    return Err("persisted payment does not match venue funding".into());
                }
                let gap =
                    observation_gap.ok_or("funding was not observed after the planned gap")?;
                let retry =
                    maintain_exchange(venue, store, &clock, scope, &config, capital, true).await;
                let restored = store
                    .load_checkpoint(scope, clock.now_ms())
                    .await?
                    .ok_or("missing checkpoint after funding redelivery")?;
                if restored
                    .risk
                    .funding
                    .iter()
                    .filter(|entry| entry.id == payment.id)
                    .count()
                    != 1
                {
                    return Err(format!(
                        "funding reconciliation did not preserve exactly one payment: {retry:?}"
                    ));
                }
                let position = adapter
                    .position_size(&symbol)
                    .await
                    .map_err(|error| error.to_string())?;
                if position.is_zero() {
                    return Err(
                        "required payment was recovered after the position had closed".into(),
                    );
                }
                return Ok(serde_json::json!({
                    "settledAt": payment.settled_at,
                    "signedAmount": payment.amount.to_string(),
                    "fundingCompleteThrough": checkpoint.risk.funding_complete_through,
                    "positionOpen": true,
                    "positionQuantity": position.to_string(),
                    "observationGapMs": gap.1 - gap.0,
                }));
            }
        }
        tokio::select! {
            _ = &mut shutdown => return Err("qualification interrupted".into()),
            _ = tokio::time::sleep(Duration::from_secs(2)) => {},
        }
    }
    Err("required venue evidence did not arrive before the deadline".into())
}

async fn verify_rejected_replacement(
    adapter: &HyperliquidAdapter,
    store: &MongoStore,
    scope: &QualificationScope<'_>,
    symbol: &Symbol,
    venue: &RejectProtection<'_>,
) -> Result<serde_json::Value, String> {
    let now = SystemClock.now_ms();
    store.authorize_exchange_mutation(scope, now).await?;
    let checkpoint = store
        .load_checkpoint(scope, now)
        .await?
        .ok_or("missing exchange checkpoint")?;
    let position = checkpoint
        .risk
        .events
        .last()
        .and_then(|event| event.position.as_ref())
        .ok_or("replacement requires a verified open trade")?;
    let intent = checkpoint
        .safety
        .intents
        .values()
        .find(|intent| intent.trade_id == position.trade_id)
        .ok_or("replacement requires a durable entry")?;
    let old_stop = ClientOrderId::new(&intent.stop_client_order_id);
    let target = ClientOrderId::new(
        intent
            .target_client_order_id
            .as_deref()
            .ok_or("target missing")?,
    );
    let new_stop = ClientOrderId::new(hyperliquid::client_order_id(&format!(
        "{}:test-replacement",
        position.trade_id
    )));
    let before = adapter
        .open_orders(symbol)
        .await
        .map_err(|error| error.to_string())?;
    let failure = modify_protective_stop(
        venue,
        &checkpoint.safety,
        &StopModificationRequest {
            symbol,
            direction: VenueDirection::Long,
            quantity: position.quantity,
            size_decimals: position.size_decimals.ok_or("size precision missing")?,
            trade_id: &position.trade_id,
            old_stop: &old_stop,
            new_stop: &new_stop,
            target: Some(&target),
            new_stop_price: (position.stop + position.entry_price) / Decimal::from(2),
            owner: scope.owner,
            fencing_epoch: scope.epoch,
            now_ms: now,
        },
    )
    .await
    .err()
    .filter(|error| error.contains("injected protection rejection"))
    .ok_or("replacement did not reach the injected rejection")?;
    let after = adapter
        .open_orders(symbol)
        .await
        .map_err(|error| error.to_string())?;
    let remaining = adapter
        .position_size(symbol)
        .await
        .map_err(|error| error.to_string())?;
    for id in [&old_stop, &target] {
        let valid = before
            .iter()
            .find(|order| &order.client_order_id == id)
            .is_some_and(|order| order.size >= position.quantity && after.contains(order));
        if !valid {
            return Err("existing stop or target coverage changed".into());
        }
    }
    if remaining != position.quantity || after.iter().any(|order| order.client_order_id == new_stop)
    {
        return Err("replacement rejection did not preserve the position and protections".into());
    }
    Ok(serde_json::json!({
        "injectedProtectionRejection": failure,
        "oldStopPreserved": true,
        "targetPreserved": true,
        "protectedQuantity": remaining.to_string(),
    }))
}
