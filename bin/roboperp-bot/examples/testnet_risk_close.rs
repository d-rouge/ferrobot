//! Testnet qualification of a live full risk-policy `Close` action.
//!
//! Opens a tiny protected SHORT position with a deliberately tight protective
//! stop and real fees/spread evidence so the shared risk policy selects a full
//! reduce-only close on actual book observations. Persists the safety/risk
//! state, executes the close, journals and reconciles it, then cleans up only
//! this run's identifiers/exposure.
//!
//! Testnet only. Never prints the private key.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use domain::model::{
    ClientOrderId, Direction, ProtectionLeg, ProtectionRequest, Symbol, Timestamp,
};
use domain::trace::Mode;
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient, Provider};
use hyperliquid::HyperliquidAdapter;
use journal::{EventType, ExitPriceSource, ExitReason, JournalEvent, OpenPosition};
use risk_engine::{
    executable_close_price, Direction as RiskDirection, PerpetualRisk, PositionRiskDecision,
    RiskConfig, RiskDecision, RiskQuote, RiskSignal, RiskTrigger, StopLoss,
};
use roboperp_bot::risk_runtime::{OpenRiskObservations, RiskRuntime};
use safety::{OwnershipLease, RuntimeState};
use secrecy::SecretString;
use telemetry::PgStore;

const BOT: &str = "roboperp-testnet-close";
const LEASE_TTL_MS: i64 = 300_000;
const ENTRY_INTERVAL: i64 = 900_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn resolve_fill(
    adapter: &HyperliquidAdapter,
    cloid: &ClientOrderId,
) -> Result<domain::model::ClientOrderFill, String> {
    for _ in 0..20 {
        match adapter.find_order_fills(cloid.clone(), Timestamp(0)).await {
            Ok(Some(fill)) => return Ok(fill),
            Ok(None) => {}
            Err(error) => return Err(format!("fill lookup failed: {error}")),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err("fills were not indexed for client order id".into())
}

async fn open_orders(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<Vec<domain::model::OpenOrderSnapshot>, ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::open_orders(adapter, symbol).await
}

async fn position_size(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
) -> Result<Decimal, ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::position_size(adapter, symbol).await
}

async fn cancel_ids(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    ids: &[ClientOrderId],
) -> Result<(), ExchangeError> {
    <HyperliquidAdapter as ExecutionClient>::cancel_by_client_order_ids(adapter, symbol, ids).await
}

struct Cleanup {
    closed_quantity: Decimal,
    remaining_position: Decimal,
    remaining_owned_orders: usize,
}

async fn cleanup(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    protection_ids: &[ClientOrderId],
    safety: &RuntimeState,
    owner: &str,
    epoch: u64,
) -> Result<Cleanup, String> {
    safety
        .authorize_action(owner, epoch, now_ms())
        .map_err(|error| format!("cleanup lease auth failed: {error}"))?;
    if !protection_ids.is_empty() {
        cancel_ids(adapter, symbol, protection_ids)
            .await
            .map_err(|error| format!("cleanup cancel failed: {error}"))?;
    }
    let position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("cleanup position failed: {error}"))?;
    let mut closed_quantity = Decimal::ZERO;
    if position != Decimal::ZERO {
        let (quote, _) = adapter
            .top_of_book_quote(500.0)
            .await
            .map_err(|error| format!("cleanup quote failed: {error}"))?;
        let side = if position > Decimal::ZERO {
            Direction::Short
        } else {
            Direction::Long
        };
        safety
            .authorize_action(owner, epoch, now_ms())
            .map_err(|error| format!("cleanup close lease auth failed: {error}"))?;
        let cloid = ClientOrderId::new(hyperliquid::client_order_id(&format!(
            "close-cleanup:{owner}:{}",
            now_ms()
        )));
        adapter
            .execute_ioc(symbol, side, &quote, position.abs(), true, cloid.clone())
            .await
            .map_err(|error| format!("cleanup close failed: {error}"))?;
        closed_quantity = resolve_fill(adapter, &cloid).await?.quantity;
    }
    let remaining_position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("final position failed: {error}"))?;
    let remaining_orders = open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("final orders failed: {error}"))?;
    let remaining_owned_orders = remaining_orders
        .iter()
        .filter(|order| protection_ids.contains(&order.client_order_id))
        .count();
    if remaining_position != Decimal::ZERO || remaining_owned_orders > 0 {
        return Err(format!(
            "unresolved cleanup position={remaining_position} owned_orders={remaining_owned_orders}"
        ));
    }
    Ok(Cleanup {
        closed_quantity,
        remaining_position,
        remaining_owned_orders,
    })
}

struct CloseReport {
    decision: String,
    entry_quantity: Decimal,
    entry_price: Decimal,
    close_quantity: Decimal,
    close_price: Decimal,
    close_fee: Decimal,
    journal_events: usize,
    accounting_equity: Decimal,
    remaining_position: Decimal,
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (account, secret) = read_secrets()?;
    let adapter = HyperliquidAdapter::new(account.clone(), SecretString::new(secret), true, "BTC")?
        .with_slippage_bps(100.0)?;
    let symbol = Symbol::from("BTC");
    let uri = std::env::var("ROBOPER_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://127.0.0.1:5432/roboperp_risk_test".to_string());
    let store = PgStore::connect(&uri).await?;
    let owner = format!("close-{}", std::process::id());
    let scope_id = format!("{BOT}:testnet:BTC:exchange:{account}");
    let started = now_ms();
    let acquired = store
        .acquire_lease(&scope_id, &owner, LEASE_TTL_MS, started)
        .await?;
    let mut safety = RuntimeState::default();
    safety.record_heartbeat(started)?;
    safety.set_lease(OwnershipLease {
        owner: owner.clone(),
        fencing_epoch: acquired.epoch,
        expires_at_ms: started + LEASE_TTL_MS,
    });
    store
        .save_safety_state(&scope_id, &serde_json::to_value(&safety)?, started)
        .await?;
    let mut protection_ids: Vec<ClientOrderId> = Vec::new();
    let mut preflight_verified = false;
    let outcome = run_body(
        &adapter,
        &symbol,
        &store,
        &scope_id,
        &owner,
        acquired.epoch,
        &account,
        &mut safety,
        &mut protection_ids,
        &mut preflight_verified,
    )
    .await;
    let cleanup_result = if preflight_verified {
        cleanup(
            &adapter,
            &symbol,
            &protection_ids,
            &safety,
            &owner,
            acquired.epoch,
        )
        .await
    } else {
        Ok(Cleanup {
            closed_quantity: Decimal::ZERO,
            remaining_position: Decimal::ZERO,
            remaining_owned_orders: 0,
        })
    };
    let _ = store
        .release_lease(&scope_id, &owner, acquired.epoch, now_ms())
        .await;
    match (outcome, cleanup_result) {
        (Ok(report), Ok(cleanup)) => {
            let payload = serde_json::json!({
                "state": "report",
                "entriesAllowed": false,
                "asOf": now_ms(),
                "qualification": {
                    "kind": "verified_testnet",
                    "scenario": "risk_policy_full_close",
                    "decision": report.decision,
                    "entryQuantity": report.entry_quantity.to_string(),
                    "entryPrice": report.entry_price.to_string(),
                    "closeQuantity": report.close_quantity.to_string(),
                    "closePrice": report.close_price.to_string(),
                    "closeFee": report.close_fee.to_string(),
                    "journalEvents": report.journal_events,
                    "accountingEquity": report.accounting_equity.to_string(),
                    "remainingPosition": report.remaining_position.to_string(),
                    "cleanup": {
                        "performed": true,
                        "closedQuantity": cleanup.closed_quantity.to_string(),
                        "remainingPosition": cleanup.remaining_position.to_string(),
                        "remainingOwnedOrders": cleanup.remaining_owned_orders,
                    }
                }
            });
            store.publish_runtime_state(BOT, &payload, now_ms()).await?;
            println!(
                "verified_testnet risk close complete: decision={} entry={}@{} close={}@{} fee={} journal_events={} equity={} remaining={}",
                report.decision,
                report.entry_quantity,
                report.entry_price,
                report.close_quantity,
                report.close_price,
                report.close_fee,
                report.journal_events,
                report.accounting_equity,
                report.remaining_position
            );
            println!("{payload}");
            Ok(())
        }
        (Err(error), Ok(_)) => Err(format!("risk close path failed: {error}").into()),
        (Ok(_), Err(error)) => Err(format!("cleanup failed: {error}").into()),
        (Err(error), Err(cleanup)) => {
            Err(format!("risk close failed: {error}; cleanup failed: {cleanup}").into())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_body(
    adapter: &HyperliquidAdapter,
    symbol: &Symbol,
    store: &PgStore,
    scope_id: &str,
    owner: &str,
    epoch: u64,
    account: &str,
    safety: &mut RuntimeState,
    protection_ids: &mut Vec<ClientOrderId>,
    preflight_verified: &mut bool,
) -> Result<CloseReport, String> {
    let position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("preflight position failed: {error}"))?;
    let orders = open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("preflight orders failed: {error}"))?;
    if position != Decimal::ZERO || !orders.is_empty() {
        return Err(
            "testnet BTC already has a position or open orders; aborting before writes".into(),
        );
    }
    *preflight_verified = true;
    let (quote, quote_ts) = adapter
        .top_of_book_quote(100.0)
        .await
        .map_err(|error| format!("quote failed: {error}"))?;
    let size_decimals = adapter
        .prepare_market(symbol, Decimal::from(5))
        .await
        .map_err(|error| format!("prepare market failed: {error}"))?;
    let fees = <HyperliquidAdapter as Provider>::fees(adapter)
        .await
        .map_err(|error| format!("fees lookup failed: {error}"))?;
    let account_state = adapter
        .get_account_state()
        .await
        .map_err(|error| format!("account state failed: {error}"))?;
    let equity = account_state.equity;
    let available = adapter
        .available_usd()
        .await
        .map_err(|error| format!("available failed: {error}"))?;
    if equity <= Decimal::ZERO {
        return Err("account equity unavailable".into());
    }
    let fee_bps = fees.taker.as_f64() * 10_000.0;
    let config = RiskConfig {
        market: "BTC".into(),
        max_daily_trades: 4,
        max_daily_loss: 0.05,
        max_drawdown_pct: 0.0,
        max_spread_bps: 0.0,
        max_atr_pct: 0.0,
        cooldown_candles: 2,
        fee_bps,
        slippage_bps: 2.0,
        stop_gap_bps: risk_engine::DEFAULT_STOP_GAP_BPS,
        thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        risk_per_trade: 0.005,
        leverage: 5.0,
        min_order_value_usd: 10.0,
        max_margin_utilization: 1.0,
        max_account_notional_usd: 0.0,
        paper_capital_usd: equity.as_f64(),
    };
    let quote_ts_ms = i64::try_from(quote_ts.0).unwrap_or_else(|_| now_ms());
    let close_ms = quote_ts_ms / ENTRY_INTERVAL * ENTRY_INTERVAL;
    let candle_open = close_ms - ENTRY_INTERVAL;
    let mut runtime = RiskRuntime::new_with_account(
        BOT,
        account,
        "testnet",
        "BTC",
        Mode::Exchange,
        config.clone(),
        30_000,
        equity,
        PerpetualRisk::CONTRACT.id,
    )
    .map_err(|error| error.0)?;
    runtime
        .open_day(quote_ts_ms, equity, Decimal::ZERO, equity)
        .map_err(|error| error.0)?;
    runtime
        .mark_funding_complete_through(Timestamp(quote_ts_ms.max(0) as u64))
        .map_err(|error| error.0)?;
    let mid = quote
        .bid
        .checked_add(quote.ask)
        .and_then(|sum| sum.checked_div(Decimal::from(2)))
        .ok_or("invalid mid")?;
    let spread = quote.ask.checked_sub(quote.bid).ok_or("invalid spread")?;
    let stop_buffer = spread
        .checked_mul(Decimal::new(25, 2))
        .map(|value| value.max(Decimal::from(8)))
        .ok_or("stop buffer overflow")?;
    let stop_price = mid.checked_add(stop_buffer).ok_or("stop overflow")?;
    let signal = RiskSignal {
        id: format!("BTC:{candle_open}:SHORT"),
        market: "BTC".into(),
        direction: RiskDirection::Short,
        candle_open_time: candle_open,
        candle_close_time: close_ms,
        entry_interval_ms: ENTRY_INTERVAL,
        atr: None,
        stop_loss: StopLoss::Price(stop_price.as_f64()),
        take_profit: None,
    };
    let risk_quote = RiskQuote {
        market: Some("BTC".into()),
        sz_decimals: Some(size_decimals),
        timestamp: quote_ts_ms,
        bid: quote.bid.as_f64(),
        ask: quote.ask.as_f64(),
        bid_size: quote.bid_size.as_f64(),
        ask_size: quote.ask_size.as_f64(),
    };
    let assessment = runtime
        .review_entry(
            &signal,
            &risk_quote,
            quote_ts_ms,
            None,
            available,
            false,
            false,
        )
        .map_err(|error| error.0)?;
    let RiskDecision::Allowed { plan } = assessment.decision else {
        return Err(format!(
            "risk blocked short entry: {:?}",
            assessment.decision
        ));
    };
    let quantity =
        Decimal::try_from(plan.quantity).map_err(|_| "invalid plan quantity".to_string())?;
    let stop = Decimal::try_from(plan.stop).map_err(|_| "invalid plan stop".to_string())?;
    if quantity <= Decimal::ZERO || stop <= Decimal::ZERO {
        return Err("invalid entry plan".into());
    }
    let trade_id = signal.id.clone();
    let run_tag = now_ms();
    let cloid = |suffix: &str| {
        ClientOrderId::new(hyperliquid::client_order_id(&format!(
            "{trade_id}:{suffix}:{run_tag}"
        )))
    };
    let entry_cloid = cloid("entry");
    let _entry_fill = adapter
        .execute_ioc(
            symbol,
            Direction::Short,
            &quote,
            quantity,
            false,
            entry_cloid.clone(),
        )
        .await
        .map_err(|error| format!("entry IOC failed: {error}"))?;
    let entry = resolve_fill(adapter, &entry_cloid).await?;
    let entry_price = entry.price;
    let entry_quantity = entry.quantity;
    let entry_fee = entry.fee;
    if entry_quantity <= Decimal::ZERO || entry_price <= Decimal::ZERO {
        return Err("empty short entry fill".into());
    }
    let stop_cloid = cloid("stop");
    protection_ids.push(stop_cloid.clone());
    safety
        .authorize_action(owner, epoch, now_ms())
        .map_err(|error| format!("protect lease auth failed: {error}"))?;
    <HyperliquidAdapter as ExecutionClient>::place_protection_orders(
        adapter,
        symbol,
        Direction::Short,
        entry_quantity,
        ProtectionRequest {
            stop: ProtectionLeg {
                price: stop,
                client_order_id: Some(stop_cloid.clone()),
            },
            target: None,
        },
        size_decimals,
        &trade_id,
    )
    .await
    .map_err(|error| format!("short protection failed: {error}"))?;
    let entry_time = now_ms().max(quote_ts_ms + 1);
    let open_event = JournalEvent {
        bot_name: BOT.into(),
        network: "testnet".into(),
        mode: Mode::Exchange,
        event_id: format!("{trade_id}:OPEN"),
        trade_id: trade_id.clone(),
        event_type: EventType::Open,
        market: "BTC".into(),
        direction: Direction::Short,
        timestamp: Timestamp(entry_time as u64),
        quote_timestamp: Timestamp(quote_ts_ms.max(0) as u64),
        signal_candle_time: Timestamp(candle_open.max(0) as u64),
        bid: quote.bid,
        ask: quote.ask,
        price: entry_price,
        quantity: entry_quantity,
        spread: quote.ask - quote.bid,
        slippage: (quote.bid - entry_price).max(Decimal::ZERO),
        fee: entry_fee,
        balance: equity.checked_sub(entry_fee).ok_or("balance overflow")?,
        stop,
        target: None,
        reason: ExitReason::Signal,
        realized_pnl: None,
        funding: Some(Decimal::ZERO),
        exit_price_source: None,
        exit_evidence: None,
        trigger_candle: None,
        position: Some(OpenPosition {
            trade_id: trade_id.clone(),
            market: "BTC".into(),
            direction: Direction::Short,
            quantity: entry_quantity,
            entry_price,
            entry_fee,
            size_decimals: Some(size_decimals),
            stop,
            target: None,
            opened_at: Timestamp(entry_time as u64),
            signal_candle_time: Timestamp(candle_open.max(0) as u64),
            protection_generation: Some(0),
            funding_settled_through: None,
            protection_evaluated_through: None,
        }),
    };
    runtime.append_event(open_event).map_err(|error| error.0)?;
    let protection_time = now_ms().max(entry_time + 1);
    let protection_orders = open_orders(adapter, symbol)
        .await
        .map_err(|error| format!("order lookup failed: {error}"))?;
    let stop_order = protection_orders
        .iter()
        .find(|order| order.client_order_id == stop_cloid)
        .ok_or("short stop not verified after placement")?;
    let stop_trigger = stop_order.trigger_price.unwrap_or(stop);
    if !stop_order.reduce_only || !stop_order.is_trigger || stop_order.size < entry_quantity {
        return Err("short stop coverage unverified".into());
    }
    let (exit_quote, exit_ts) = adapter
        .risk_book_quote()
        .await
        .map_err(|error| format!("risk quote failed: {error}"))?;
    let exit_ts_ms = i64::try_from(exit_ts.0).unwrap_or_else(|_| now_ms());
    let decision_time = now_ms().max(protection_time).max(exit_ts_ms);
    let funding = adapter
        .funding_charges(
            symbol,
            Timestamp(quote_ts_ms.max(0) as u64),
            Timestamp(decision_time.max(0) as u64),
        )
        .await
        .map_err(|error| format!("funding sync failed: {error}"))?;
    runtime
        .reconcile_funding_history(
            &funding,
            Timestamp(quote_ts_ms.max(0) as u64),
            Timestamp(decision_time.max(0) as u64),
            decision_time,
        )
        .map_err(|error| error.0)?;
    let executable = executable_close_price(
        &exit_quote,
        RiskDirection::Short,
        entry_quantity,
        config.slippage_bps,
        config.thin_book_bps,
    )
    .map_err(|error| error.0)?;
    let mark = exit_quote
        .bid
        .checked_add(exit_quote.ask)
        .and_then(|sum| sum.checked_div(Decimal::from(2)))
        .ok_or("invalid mark")?;
    let observations = OpenRiskObservations {
        event_id: format!("risk-close-live-{decision_time}"),
        trigger: RiskTrigger::Book,
        now_ms: decision_time,
        quote_as_of_ms: exit_ts_ms.min(decision_time),
        protection_as_of_ms: protection_time.min(decision_time),
        mark_price: mark,
        executable_close_price: executable,
        stop_trigger,
        stop_covered_quantity: stop_order.size,
        next_funding_debit_per_unit: Decimal::ZERO,
        action_pending: false,
    };
    let decision = runtime
        .review_open_position_with_funding(&observations, None)
        .map_err(|error| error.0)?;
    let decision_label = format!("{decision:?}");
    let PositionRiskDecision::Close { request } = decision else {
        return Err(format!("expected full risk Close, got {decision_label}"));
    };
    let risk_cloid_text = hyperliquid::client_order_id(&format!(
        "{}:risk:{}:{run_tag}",
        request.trade_id, request.decision_id
    ));
    let risk_cloid = ClientOrderId::new(risk_cloid_text.clone());
    let risk_intent = safety
        .prepare_authorized_risk_action(
            owner,
            epoch,
            decision_time,
            &request.trade_id,
            &request.decision_id,
            "BTC",
            Direction::Short,
            request.quantity,
            &risk_cloid_text,
        )
        .map_err(|error| error.to_string())?;
    store
        .save_safety_state(
            scope_id,
            &serde_json::to_value(&*safety).map_err(|e| e.to_string())?,
            decision_time,
        )
        .await
        .map_err(|error| format!("persist safety before close failed: {error}"))?;
    store
        .save_risk_state(
            scope_id,
            &serde_json::to_value(runtime.persisted_state()).map_err(|e| e.to_string())?,
            decision_time,
        )
        .await
        .map_err(|error| format!("persist risk before close failed: {error}"))?;
    let close_fill = adapter
        .execute_ioc(
            symbol,
            Direction::Long,
            &exit_quote,
            request.quantity,
            true,
            risk_cloid.clone(),
        )
        .await
        .map_err(|error| format!("risk close submission failed: {error}"))?;
    let close = resolve_fill(adapter, &risk_cloid).await?;
    let close_time = now_ms().max(decision_time + 1);
    safety
        .record_risk_fill_authorized(
            owner,
            epoch,
            close_time,
            &risk_intent.intent_id,
            close_fill.order_id,
            close.quantity,
            close.price,
            close.fee,
        )
        .map_err(|error| error.to_string())?;
    store
        .save_safety_state(
            scope_id,
            &serde_json::to_value(&*safety).map_err(|e| e.to_string())?,
            close_time,
        )
        .await
        .map_err(|error| format!("persist safety after close failed: {error}"))?;
    if close.quantity < entry_quantity {
        return Err(format!(
            "risk close filled partially: {} of {}",
            close.quantity, entry_quantity
        ));
    }
    let gross = entry_price
        .checked_sub(close.price)
        .and_then(|diff| diff.checked_mul(entry_quantity))
        .ok_or("gross pnl overflow")?;
    let realized = gross
        .checked_sub(entry_fee)
        .and_then(|value| value.checked_sub(close.fee))
        .ok_or("realized pnl overflow")?;
    let balance = equity
        .checked_sub(entry_fee)
        .and_then(|value| value.checked_add(gross))
        .and_then(|value| value.checked_sub(close.fee))
        .ok_or("balance overflow")?;
    let close_event = JournalEvent {
        bot_name: BOT.into(),
        network: "testnet".into(),
        mode: Mode::Exchange,
        event_id: format!("{trade_id}:close:risk:{}", request.decision_id),
        trade_id: trade_id.clone(),
        event_type: EventType::Close,
        market: "BTC".into(),
        direction: Direction::Short,
        timestamp: Timestamp(close_time as u64),
        quote_timestamp: Timestamp(exit_ts_ms.max(0) as u64),
        signal_candle_time: Timestamp(candle_open.max(0) as u64),
        bid: exit_quote.bid,
        ask: exit_quote.ask,
        price: close.price,
        quantity: entry_quantity,
        spread: exit_quote.ask - exit_quote.bid,
        slippage: (close.price - exit_quote.ask).max(Decimal::ZERO),
        fee: close.fee,
        balance,
        stop,
        target: None,
        reason: ExitReason::Risk,
        realized_pnl: Some(realized),
        funding: Some(Decimal::ZERO),
        exit_price_source: Some(ExitPriceSource::VenueFill),
        exit_evidence: Some(journal::ExitEvidence {
            quote_source: domain::trace::QuoteSource::Book,
            client_order_id: Some(close.client_order_id.0.clone()),
            order_ids: close.order_ids.clone(),
            fill_ids: close.fill_ids.clone(),
            candle_available: false,
            strategy_candle_close: None,
            funding_complete_through: runtime.persisted_state().funding_complete_through,
        }),
        trigger_candle: None,
        position: None,
    };
    runtime.append_event(close_event).map_err(|error| error.0)?;
    let close_funding = adapter
        .funding_charges(
            symbol,
            Timestamp(decision_time.max(0) as u64),
            Timestamp(close_time.max(0) as u64),
        )
        .await
        .map_err(|error| format!("close funding sync failed: {error}"))?;
    runtime
        .reconcile_funding_history(
            &close_funding,
            Timestamp(decision_time.max(0) as u64),
            Timestamp(close_time.max(0) as u64),
            close_time,
        )
        .map_err(|error| error.0)?;
    let accounting = runtime
        .accounting(close_time, None)
        .map_err(|error| error.0)?;
    store
        .save_risk_state(
            scope_id,
            &serde_json::to_value(runtime.persisted_state()).map_err(|e| e.to_string())?,
            close_time,
        )
        .await
        .map_err(|error| format!("persist risk after close failed: {error}"))?;
    let remaining_position = position_size(adapter, symbol)
        .await
        .map_err(|error| format!("final position failed: {error}"))?;
    Ok(CloseReport {
        decision: decision_label,
        entry_quantity,
        entry_price,
        close_quantity: close.quantity,
        close_price: close.price,
        close_fee: close.fee,
        journal_events: runtime.persisted_state().events.len(),
        accounting_equity: accounting.equity,
        remaining_position,
    })
}

fn read_secrets() -> Result<(String, String), Box<dyn std::error::Error>> {
    let path = std::env::current_dir()?.join("secrets/testnet.key");
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    let mut address = None;
    let mut secret = None;
    for line in text.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            continue;
        };
        match key.trim() {
            "TESTNET_ACCOUNT_ADDRESS" => address = Some(value.trim().to_string()),
            "TESTNET_SECRET" => secret = Some(value.trim().to_string()),
            _ => {}
        }
    }
    let address = address.ok_or("TESTNET_ACCOUNT_ADDRESS missing")?;
    let secret = secret.ok_or("TESTNET_SECRET missing")?;
    Ok((address, secret))
}
