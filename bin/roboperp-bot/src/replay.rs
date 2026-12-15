//! Deterministic replay: strategy → risk → paper venue → journal → trace.
//!
//! Consumes a deterministic fixture (closed candles, book levels, funding,
//! settings) and emits the canonical `trace/v1` NDJSON stream for the gap
//! harness (`ARCHITECTURE.md` §15). This is the engine-under-test half of the
//! parity comparator; the reference oracle is the NestJS `sampleBot` running
//! the same fixture.

use std::str::FromStr;

use sha2::{Digest, Sha256};

use domain::trace::{
    AccountSource, CandleSnapshot, CapitalEpochKind, CapitalEpochPayload, ClosePayload, CursorId,
    Direction, Engine, ErrorClass, ErrorClassificationPayload, ErrorShape, EventBody,
    ExitPriceSource, FillPayload, FundingPayload, MarketId, Mode, OpenPayload,
    PortfolioDecisionPayload, PortfolioDecisionReason, PriceSource, QuoteSource, ReconState,
    ReconStatePayload, ReducePayload, SignalPayload, StrategyId, Timeframe, TimestampMs,
    TraceEvent,
};
use domain::Decimal;

use paper_venue::{BookLevel, Candle, FundingEntry, LedgerPosition};
use risk_engine::{
    evaluate as risk_evaluate, Direction as RiskDirection, RiskConfig, RiskDecision, RiskQuote,
    RiskSignal, RiskState, StopLoss, TakeProfit,
};
use strategies::{
    descriptor_hash, Analysis, Candle as StrategyCandle, EmaAtrPullback, EMA_ATR_DEFAULTS,
    STRATEGY_ID,
};

/// 5-minute candle duration in milliseconds.
const CANDLE_MS: i64 = EmaAtrPullback::ENTRY_INTERVAL_MS;
/// The deterministic clock anchor, aligned to the 5m grid.
const BASE: i64 = 1_800_000_000_000;
const MARKET: &str = "BTC";
const FIXTURE_VOLUME: f64 = 1.0;
const STOP_ATR_MULTIPLIER: f64 = 1.2;
const TARGET_R_MULTIPLIER: f64 = 1.5;

fn dec_str(value: &str) -> Decimal {
    Decimal::from_str(value).unwrap_or_default()
}

fn dec(value: f64) -> Decimal {
    // `f64::to_string` is the shortest round-trip representation, matching the
    // oracle's JS `String(number)` for this value range; parsing it into a
    // Decimal preserves the exact string in the trace.
    Decimal::from_str(&value.to_string()).unwrap_or_default()
}

fn ts(ms: i64) -> TimestampMs {
    TimestampMs(ms as u64)
}

fn market() -> MarketId {
    MarketId(MARKET.to_string())
}

/// The reference client-order-id: `0x` + first 32 hex chars of SHA-256(value).
fn client_order_id(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use core::fmt::Write;
        let _ = write!(hex, "{byte:02x}");
    }
    format!("0x{}", &hex[..32])
}

/// A deterministic uptrend/downtrend candle series anchored at `base`.
fn series_from(base: i64, length: usize, duration: i64, direction: f64) -> Vec<StrategyCandle> {
    (0..length)
        .map(|index| {
            let close = 100.0 + direction * index as f64 * 0.1;
            let open_time = base - (length - index) as i64 * duration;
            StrategyCandle {
                open_time,
                close_time: open_time + duration,
                open: close,
                high: close + 1.0,
                low: close - 1.0,
                close,
                volume: Some(FIXTURE_VOLUME),
            }
        })
        .collect()
}

fn candle_snapshot(market: &str, timeframe: &str, candle: &StrategyCandle) -> CandleSnapshot {
    CandleSnapshot {
        market: MarketId(market.to_string()),
        timeframe: Timeframe(timeframe.to_string()),
        open_time: ts(candle.open_time),
        close_time: ts(candle.close_time),
        open: dec(candle.open),
        high: dec(candle.high),
        low: dec(candle.low),
        close: dec(candle.close),
        volume: candle.volume.map(dec).unwrap_or_default(),
        source: PriceSource("fixture".to_string()),
        observed_at: ts(candle.close_time),
    }
}

fn to_risk_direction(direction: strategies::Direction) -> RiskDirection {
    match direction {
        strategies::Direction::Long => RiskDirection::Long,
        strategies::Direction::Short => RiskDirection::Short,
    }
}

fn to_domain_direction(direction: strategies::Direction) -> Direction {
    match direction {
        strategies::Direction::Long => Direction::Long,
        strategies::Direction::Short => Direction::Short,
    }
}

/// Run the deterministic replay and emit `trace/v1` NDJSON to stdout.
pub fn run_replay() -> Result<Vec<TraceEvent>, Box<dyn std::error::Error>> {
    let events = build_events()?;
    for event in &events {
        println!("{}", serde_json::to_string(event)?);
    }
    Ok(events)
}

/// Build the deterministic replay trace (strategy → risk → paper venue → journal).
pub fn build_events() -> Result<Vec<TraceEvent>, Box<dyn std::error::Error>> {
    let mut events: Vec<TraceEvent> = Vec::new();
    let mut id = 0u64;
    let cursor = |n: i64| CursorId(format!("{MARKET}|5m|{n}"));

    // 1. Capital seed epoch (the only allocation).
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(0),
        EventBody::CapitalEpoch(CapitalEpochPayload {
            epoch: 1,
            epoch_kind: CapitalEpochKind::Seed,
            amount: dec_str("10000"),
            anchored_balance: dec_str("0"),
            created_at: ts(1_699_000_000_000),
        }),
    ));

    // 2. Build the trend + entry series and resolve the signal.
    let trend = series_from(BASE, 200, 900_000, 1.0);
    let mut entry_series = series_from(BASE, 120, CANDLE_MS, 1.0);
    let prior_high = entry_series
        .get(118)
        .map(|candle| candle.high)
        .ok_or_else(|| "entry series too short".to_string())?;
    if let Some(candle) = entry_series.get_mut(118) {
        candle.low = 100.0;
    }
    let new_close = prior_high + 1.0;
    if let Some(candle) = entry_series.get_mut(119) {
        candle.close = new_close;
        candle.high = candle.close + 1.0;
    }

    let strategy = EmaAtrPullback::new(EMA_ATR_DEFAULTS, MARKET)?;
    let analysis: Analysis = strategy.analyze(&trend, &entry_series, BASE)?;
    let signal = match &analysis.signal {
        Some(signal) => signal.clone(),
        None => return Err("fixture produced no signal".into()),
    };

    // 3. Pre-trade risk sizing.
    let risk_signal = RiskSignal {
        id: signal.id.clone(),
        market: signal.market.clone(),
        direction: to_risk_direction(signal.direction),
        candle_open_time: signal.candle.open_time,
        candle_close_time: signal.candle.close_time,
        entry_interval_ms: CANDLE_MS,
        atr: Some(signal.indicators.atr),
        stop_loss: StopLoss::Distance(signal.indicators.atr * STOP_ATR_MULTIPLIER),
        take_profit: Some(TakeProfit::RiskMultiple(TARGET_R_MULTIPLIER)),
    };
    let quote = RiskQuote {
        market: Some(MARKET.to_string()),
        sz_decimals: Some(5),
        timestamp: BASE,
        bid: 100.0,
        ask: 101.0,
        bid_size: 50.0,
        ask_size: 50.0,
    };
    let state = RiskState {
        balance: 10_000.0,
        position: None,
        opened_at: Vec::new(),
        closed_trades: Vec::new(),
        processed_signals: Vec::new(),
        last_closed_at: None,
        peak_balance: None,
        capital_usd: None,
    };
    let config = RiskConfig {
        market: MARKET.to_string(),
        max_daily_trades: 4,
        max_daily_loss: 0.01,
        max_drawdown_pct: 0.0,
        max_spread_bps: 0.0,
        max_atr_pct: 0.0,
        cooldown_candles: 2,
        fee_bps: 4.5,
        slippage_bps: 2.0,
        stop_gap_bps: 2.0,
        thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        risk_per_trade: 0.0025,
        leverage: 1.0,
        min_order_value_usd: 10.0,
        max_margin_utilization: 1.0,
        max_account_notional_usd: 0.0,
        paper_capital_usd: 10_000.0,
    };
    let plan = match risk_evaluate(&risk_signal, &quote, &state, &config)? {
        RiskDecision::Allowed { plan } => plan,
        RiskDecision::Blocked { reason } => return Err(format!("risk blocked: {reason}").into()),
    };

    // Signal (eval) and portfolio decision (risk) events.
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal.candle.open_time),
        EventBody::Signal(SignalPayload {
            strategy_id: StrategyId(STRATEGY_ID.to_string()),
            descriptor_hash: descriptor_hash(),
            market: market(),
            direction: to_domain_direction(signal.direction),
            entry_price: dec(plan.price),
            stop: dec(plan.stop),
            target: dec(plan.target.ok_or("v1 fixture requires a fixed target")?),
            candle: candle_snapshot(MARKET, "5m", &signal.candle),
            emitted_at: ts(signal.candle.close_time),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal.candle.open_time),
        EventBody::PortfolioDecision(PortfolioDecisionPayload {
            allowed: true,
            reason: PortfolioDecisionReason::Ok,
            account_value: dec_str("10000"),
            margin_used: dec(plan.quantity * plan.price / 1.0),
            notional: dec(plan.quantity * plan.price),
            unrealized_pnl: dec_str("0"),
            open_positions: 0,
            in_flight_reservations: dec_str("0"),
            source: AccountSource::Journal,
            decided_at: ts(BASE),
        }),
    ));

    // 4. Paper entry: walk the book inside the slippage band.
    let entry_cloid = client_order_id(&format!("{}:entry", signal.id));
    let stop_cloid = client_order_id(&format!("{}:stop", signal.id));
    let target_cloid = client_order_id(&format!("{}:target", signal.id));
    let fill_quote = paper_venue::MarketQuote {
        market: MARKET.to_string(),
        size_decimals: Some(5),
        timestamp: BASE,
        bid: 100.0,
        ask: 101.0,
        bid_size: 50.0,
        ask_size: 50.0,
        bid_levels: None,
        ask_levels: Some(vec![
            BookLevel {
                price: 101.0,
                size: 1.0,
            },
            BookLevel {
                price: 101.01,
                size: 10.0,
            },
        ]),
    };
    let entry = paper_venue::execute_ioc(
        Direction::Long,
        &fill_quote,
        plan.quantity,
        config.slippage_bps / 10_000.0,
        config.fee_bps / 10_000.0,
        1,
        entry_cloid.clone(),
    )
    .map_err(|e| e.0)?;

    // Entry fill + OPEN events.
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal.candle.open_time),
        EventBody::Fill(FillPayload {
            mode: Mode::Paper,
            market: market(),
            order_id: entry.order_id,
            client_order_id: Some(entry_cloid.clone()),
            price: dec(entry.price),
            quantity: dec(entry.quantity),
            fee: dec(entry.fee),
            realized_pnl: None,
            price_source: ExitPriceSource::VenueFill,
            filled_at: ts(BASE),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal.candle.open_time),
        EventBody::Open(OpenPayload {
            mode: Mode::Paper,
            market: market(),
            direction: to_domain_direction(signal.direction),
            quantity: dec(entry.quantity),
            entry_price: dec(entry.price),
            fee: dec(entry.fee),
            notional: dec(entry.price * entry.quantity),
            leverage: dec_str("1"),
            signal_id: signal.id.clone(),
            quote_source: QuoteSource::Book,
            entry_15m: candle_snapshot(
                MARKET,
                "15m",
                trend
                    .last()
                    .ok_or_else(|| "trend series empty".to_string())?,
            ),
            entry_5m: candle_snapshot(MARKET, "5m", &signal.candle),
            opened_at: ts(BASE),
        }),
    ));

    // 5. Partial protective exit (REDUCE) at +1h5m, then full exit (CLOSE) at +2h5m.
    let slippage_rate = config.slippage_bps / 10_000.0;
    let fee_rate = config.fee_bps / 10_000.0;
    let partial_ratio = 0.5;

    let position = LedgerPosition {
        trade_id: signal.id.clone(),
        market: MARKET.to_string(),
        direction: to_domain_direction(signal.direction),
        quantity: entry.quantity,
        entry_price: entry.price,
        opened_at: BASE,
        size_decimals: Some(5),
        stop: plan.stop,
        target: plan.target,
        protection_generation: Some(0),
        protection_evaluated_through: None,
        stop_client_order_id: stop_cloid.clone(),
        target_client_order_id: Some(target_cloid.clone()),
    };

    // First trigger: a gap through the stop partially fills (generation 0).
    let trigger1 = Candle {
        open_time: BASE + 3_600_000,
        close_time: BASE + 3_900_000,
        open: 90.0,
        high: 91.0,
        low: 89.0,
        close: 90.5,
    };
    let reduce_fill = paper_venue::trigger_fill(
        &position,
        &trigger1,
        slippage_rate,
        fee_rate,
        partial_ratio,
        2,
    )
    .map_err(|e| e.0)?
    .ok_or_else(|| "fixture produced no partial exit".to_string())?;

    // Funding for the full position through the reduce.
    let charges1 = paper_venue::funding_charges(
        Direction::Long,
        entry.quantity,
        BASE,
        BASE,
        BASE + 3_900_000,
        &[FundingEntry {
            time: BASE + 3_600_000,
            funding_rate: 0.0001,
        }],
        &[Candle {
            open_time: BASE + 3_300_000,
            close_time: BASE + 3_600_000,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
        }],
    )
    .map_err(|e| e.0)?;
    let funding1: f64 = charges1.iter().map(|charge| charge.amount).sum();

    // REDUCE accounting (mirrors the journal replay).
    let attributed_entry_fee = entry.fee * (reduce_fill.sz / entry.quantity);
    let reduce_realized_pnl =
        reduce_fill.closed_pnl - attributed_entry_fee - reduce_fill.fee - funding1;
    let residual_quantity = entry.quantity - reduce_fill.sz;
    let residual_entry_fee = entry.fee - attributed_entry_fee;

    for charge in &charges1 {
        events.push(TraceEvent::new(
            Engine::Roboperp,
            {
                id += 1;
                id
            },
            cursor(charge.timestamp),
            EventBody::Funding(FundingPayload {
                mode: Mode::Paper,
                market: market(),
                charge_time: ts(charge.timestamp),
                amount: dec(charge.amount),
            }),
        ));
    }
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger1.open_time),
        EventBody::Fill(FillPayload {
            mode: Mode::Paper,
            market: market(),
            order_id: reduce_fill.oid,
            client_order_id: Some(reduce_fill.cloid.clone()),
            price: dec(reduce_fill.px),
            quantity: dec(reduce_fill.sz),
            fee: dec(reduce_fill.fee),
            realized_pnl: Some(dec(reduce_fill.closed_pnl)),
            price_source: ExitPriceSource::TradeOhlc,
            filled_at: ts(reduce_fill.time),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger1.open_time),
        EventBody::Reduce(ReducePayload {
            mode: Mode::Paper,
            market: market(),
            direction: to_domain_direction(signal.direction),
            residual_quantity: dec(residual_quantity),
            exit_price: dec(reduce_fill.px),
            fee: dec(reduce_fill.fee),
            realized_pnl: dec(reduce_realized_pnl),
            exit_price_source: ExitPriceSource::TradeOhlc,
            closed_at: ts(reduce_fill.time),
        }),
    ));

    // Residual position (generation 1) exits fully on the next trigger.
    let residual = LedgerPosition {
        trade_id: signal.id.clone(),
        market: MARKET.to_string(),
        direction: to_domain_direction(signal.direction),
        quantity: residual_quantity,
        entry_price: entry.price,
        opened_at: BASE,
        size_decimals: Some(5),
        stop: plan.stop,
        target: plan.target,
        protection_generation: Some(1),
        protection_evaluated_through: Some(BASE + 3_900_000),
        stop_client_order_id: client_order_id(&format!("{}:r1:stop", signal.id)),
        target_client_order_id: Some(client_order_id(&format!("{}:r1:target", signal.id))),
    };
    let trigger2 = Candle {
        open_time: BASE + 7_200_000,
        close_time: BASE + 7_500_000,
        open: 90.0,
        high: 91.0,
        low: 89.0,
        close: 90.5,
    };
    let close_fill = paper_venue::trigger_fill(
        &residual,
        &trigger2,
        slippage_rate,
        fee_rate,
        partial_ratio,
        3,
    )
    .map_err(|e| e.0)?
    .ok_or_else(|| "fixture produced no final exit".to_string())?;

    let charges2 = paper_venue::funding_charges(
        Direction::Long,
        residual.quantity,
        BASE,
        BASE + 3_900_000,
        BASE + 7_500_000,
        &[FundingEntry {
            time: BASE + 7_200_000,
            funding_rate: 0.0001,
        }],
        &[Candle {
            open_time: BASE + 6_900_000,
            close_time: BASE + 7_200_000,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
        }],
    )
    .map_err(|e| e.0)?;
    let funding2: f64 = charges2.iter().map(|charge| charge.amount).sum();

    let close_realized_pnl = close_fill.closed_pnl - residual_entry_fee - close_fill.fee - funding2;

    for charge in &charges2 {
        events.push(TraceEvent::new(
            Engine::Roboperp,
            {
                id += 1;
                id
            },
            cursor(charge.timestamp),
            EventBody::Funding(FundingPayload {
                mode: Mode::Paper,
                market: market(),
                charge_time: ts(charge.timestamp),
                amount: dec(charge.amount),
            }),
        ));
    }
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger2.open_time),
        EventBody::Fill(FillPayload {
            mode: Mode::Paper,
            market: market(),
            order_id: close_fill.oid,
            client_order_id: Some(close_fill.cloid.clone()),
            price: dec(close_fill.px),
            quantity: dec(close_fill.sz),
            fee: dec(close_fill.fee),
            realized_pnl: Some(dec(close_fill.closed_pnl)),
            price_source: ExitPriceSource::TradeOhlc,
            filled_at: ts(close_fill.time),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger2.open_time),
        EventBody::Close(ClosePayload {
            mode: Mode::Paper,
            market: market(),
            direction: to_domain_direction(signal.direction),
            quantity: dec(close_fill.sz),
            exit_price: dec(close_fill.px),
            fee: dec(close_fill.fee),
            realized_pnl: dec(close_realized_pnl),
            funding_total: dec(funding2),
            exit_price_source: ExitPriceSource::TradeOhlc,
            trigger_candle: candle_snapshot(MARKET, "5m", &to_strategy_candle(&trigger2)),
            closed_at: ts(close_fill.time),
        }),
    ));

    // 6. Reconciliation: both venue and journal agree on flat.
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger2.open_time),
        EventBody::ReconState(ReconStatePayload {
            state: ReconState::VerifiedFlat,
            position_size: dec_str("0"),
            open_protective_orders: 0,
            source: AccountSource::Venue,
            observed_at: ts(BASE + 7_500_000),
        }),
    ));

    // 7. Second trade: SHORT entry → stop exit (gap above the stop).
    let base2 = BASE + 3 * 3_600_000;
    let trend2 = series_from(base2, 200, 900_000, -1.0);
    let mut entry_series2 = series_from(base2, 120, CANDLE_MS, -1.0);
    let prior_low = entry_series2
        .get(118)
        .map(|candle| candle.low)
        .ok_or_else(|| "short entry series too short".to_string())?;
    if let Some(candle) = entry_series2.get_mut(118) {
        candle.high = 101.0;
    }
    let short_close = prior_low - 1.0;
    if let Some(candle) = entry_series2.get_mut(119) {
        candle.close = short_close;
        candle.low = candle.close - 1.0;
    }

    let analysis2 = strategy.analyze(&trend2, &entry_series2, base2)?;
    let signal2 = analysis2
        .signal
        .as_ref()
        .cloned()
        .ok_or_else(|| "fixture produced no SHORT signal".to_string())?;

    let risk_signal2 = RiskSignal {
        id: signal2.id.clone(),
        market: signal2.market.clone(),
        direction: to_risk_direction(signal2.direction),
        candle_open_time: signal2.candle.open_time,
        candle_close_time: signal2.candle.close_time,
        entry_interval_ms: CANDLE_MS,
        atr: Some(signal2.indicators.atr),
        stop_loss: StopLoss::Distance(signal2.indicators.atr * STOP_ATR_MULTIPLIER),
        take_profit: Some(TakeProfit::RiskMultiple(TARGET_R_MULTIPLIER)),
    };
    let quote2 = RiskQuote {
        market: Some(MARKET.to_string()),
        sz_decimals: Some(5),
        timestamp: base2,
        bid: 86.0,
        ask: 87.0,
        bid_size: 50.0,
        ask_size: 50.0,
    };
    let plan2 = match risk_evaluate(&risk_signal2, &quote2, &state, &config)? {
        RiskDecision::Allowed { plan } => plan,
        RiskDecision::Blocked { reason } => {
            return Err(format!("risk blocked SHORT: {reason}").into())
        }
    };

    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal2.candle.open_time),
        EventBody::Signal(SignalPayload {
            strategy_id: StrategyId(STRATEGY_ID.to_string()),
            descriptor_hash: descriptor_hash(),
            market: market(),
            direction: to_domain_direction(signal2.direction),
            entry_price: dec(plan2.price),
            stop: dec(plan2.stop),
            target: dec(plan2.target.ok_or("v1 fixture requires a fixed target")?),
            candle: candle_snapshot(MARKET, "5m", &signal2.candle),
            emitted_at: ts(signal2.candle.close_time),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal2.candle.open_time),
        EventBody::PortfolioDecision(PortfolioDecisionPayload {
            allowed: true,
            reason: PortfolioDecisionReason::Ok,
            account_value: dec_str("10000"),
            margin_used: dec(plan2.quantity * plan2.price / 1.0),
            notional: dec(plan2.quantity * plan2.price),
            unrealized_pnl: dec_str("0"),
            open_positions: 0,
            in_flight_reservations: dec_str("0"),
            source: AccountSource::Journal,
            decided_at: ts(base2),
        }),
    ));

    let entry_cloid2 = client_order_id(&format!("{}:entry", signal2.id));
    let fill_quote2 = paper_venue::MarketQuote {
        market: MARKET.to_string(),
        size_decimals: Some(5),
        timestamp: base2,
        bid: 86.0,
        ask: 87.0,
        bid_size: 50.0,
        ask_size: 50.0,
        bid_levels: Some(vec![BookLevel {
            price: 86.0,
            size: 50.0,
        }]),
        ask_levels: None,
    };
    let entry2 = paper_venue::execute_ioc(
        Direction::Short,
        &fill_quote2,
        plan2.quantity,
        slippage_rate,
        fee_rate,
        4,
        entry_cloid2.clone(),
    )
    .map_err(|e| e.0)?;

    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal2.candle.open_time),
        EventBody::Fill(FillPayload {
            mode: Mode::Paper,
            market: market(),
            order_id: entry2.order_id,
            client_order_id: Some(entry_cloid2),
            price: dec(entry2.price),
            quantity: dec(entry2.quantity),
            fee: dec(entry2.fee),
            realized_pnl: None,
            price_source: ExitPriceSource::VenueFill,
            filled_at: ts(base2),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(signal2.candle.open_time),
        EventBody::Open(OpenPayload {
            mode: Mode::Paper,
            market: market(),
            direction: to_domain_direction(signal2.direction),
            quantity: dec(entry2.quantity),
            entry_price: dec(entry2.price),
            fee: dec(entry2.fee),
            notional: dec(entry2.price * entry2.quantity),
            leverage: dec_str("1"),
            signal_id: signal2.id.clone(),
            quote_source: QuoteSource::Book,
            entry_15m: candle_snapshot(
                MARKET,
                "15m",
                trend2
                    .last()
                    .ok_or_else(|| "short trend series empty".to_string())?,
            ),
            entry_5m: candle_snapshot(MARKET, "5m", &signal2.candle),
            opened_at: ts(base2),
        }),
    ));

    let stop_cloid2 = client_order_id(&format!("{}:stop", signal2.id));
    let target_cloid2 = client_order_id(&format!("{}:target", signal2.id));
    let position2 = LedgerPosition {
        trade_id: signal2.id.clone(),
        market: MARKET.to_string(),
        direction: to_domain_direction(signal2.direction),
        quantity: entry2.quantity,
        entry_price: entry2.price,
        opened_at: base2,
        size_decimals: Some(5),
        stop: plan2.stop,
        target: plan2.target,
        protection_generation: Some(0),
        protection_evaluated_through: None,
        stop_client_order_id: stop_cloid2,
        target_client_order_id: Some(target_cloid2),
    };
    let trigger3 = Candle {
        open_time: base2 + CANDLE_MS,
        close_time: base2 + 2 * CANDLE_MS,
        open: plan2.stop + 50.0,
        high: plan2.stop + 55.0,
        low: plan2.stop + 40.0,
        close: plan2.stop + 45.0,
    };
    let exit2 = paper_venue::trigger_fill(&position2, &trigger3, slippage_rate, fee_rate, 1.0, 5)
        .map_err(|e| e.0)?
        .ok_or_else(|| "fixture produced no SHORT exit".to_string())?;
    let exit2_realized = exit2.closed_pnl - entry2.fee - exit2.fee;

    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger3.open_time),
        EventBody::Fill(FillPayload {
            mode: Mode::Paper,
            market: market(),
            order_id: exit2.oid,
            client_order_id: Some(exit2.cloid.clone()),
            price: dec(exit2.px),
            quantity: dec(exit2.sz),
            fee: dec(exit2.fee),
            realized_pnl: Some(dec(exit2.closed_pnl)),
            price_source: ExitPriceSource::TradeOhlc,
            filled_at: ts(exit2.time),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger3.open_time),
        EventBody::Close(ClosePayload {
            mode: Mode::Paper,
            market: market(),
            direction: to_domain_direction(signal2.direction),
            quantity: dec(exit2.sz),
            exit_price: dec(exit2.px),
            fee: dec(exit2.fee),
            realized_pnl: dec(exit2_realized),
            funding_total: dec_str("0"),
            exit_price_source: ExitPriceSource::TradeOhlc,
            trigger_candle: candle_snapshot(MARKET, "5m", &to_strategy_candle(&trigger3)),
            closed_at: ts(exit2.time),
        }),
    ));
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(trigger3.open_time),
        EventBody::ReconState(ReconStatePayload {
            state: ReconState::VerifiedFlat,
            position_size: dec_str("0"),
            open_protective_orders: 0,
            source: AccountSource::Venue,
            observed_at: ts(base2 + 2 * CANDLE_MS),
        }),
    ));

    // 8. A discontinuous candle series is rejected and classified as fatal
    // malformed input (the final trace kind, `ERROR_CLASSIFICATION`).
    let mut discontinuous = series_from(BASE, 3, CANDLE_MS, 1.0);
    if let Some(candle) = discontinuous.get_mut(1) {
        candle.open_time += 1;
    }
    let classification = match strategy.analyze(&trend, &discontinuous, BASE) {
        Err(error) => error,
        Ok(_) => return Err("discontinuous series unexpectedly produced a signal".into()),
    };
    events.push(TraceEvent::new(
        Engine::Roboperp,
        {
            id += 1;
            id
        },
        cursor(BASE),
        EventBody::ErrorClassification(ErrorClassificationPayload {
            label: "strategy evaluation failed".to_string(),
            shape: ErrorShape::MalformedInput,
            classification: ErrorClass::Fatal,
            cause_chain: vec![classification.0],
            candle_consumed: true,
            observed_at: ts(BASE),
        }),
    ));

    for event in &events {
        event.validate()?;
    }
    Ok(events)
}

fn to_strategy_candle(candle: &Candle) -> StrategyCandle {
    StrategyCandle {
        open_time: candle.open_time,
        close_time: candle.close_time,
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: Some(FIXTURE_VOLUME),
    }
}

/// A funding event (kept for completeness; the default fixture spans one candle).
#[allow(dead_code)]
fn funding_payload(market: &str, charge_time: i64, amount: f64) -> FundingPayload {
    FundingPayload {
        mode: Mode::Paper,
        market: MarketId(market.to_string()),
        charge_time: ts(charge_time),
        amount: dec(amount),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn replay_produces_a_valid_trace() {
        let events = build_events().unwrap();
        assert_eq!(events.len(), 20);
        for event in &events {
            event.validate().unwrap();
        }
    }

    #[test]
    fn replay_is_deterministic() {
        let first: Vec<String> = build_events()
            .unwrap()
            .iter()
            .map(|event| serde_json::to_string(event).unwrap())
            .collect();
        let second: Vec<String> = build_events()
            .unwrap()
            .iter()
            .map(|event| serde_json::to_string(event).unwrap())
            .collect();
        assert_eq!(first, second);
    }
}
