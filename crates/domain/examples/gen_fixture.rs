//! Fixture generator: emits the deterministic sample trace as NDJSON.
//!
//! Regenerates the golden traces committed under `traces/v1/`:
//!
//! ```text
//! cargo run -p domain --example gen_fixture -- --engine samplebot > traces/v1/samplebot.ndjson
//! cargo run -p domain --example gen_fixture -- --engine roboperp  > traces/v1/roboperp.ndjson
//! ```
//!
//! The output is the canonical `trace/v1` wire format used by the parity
//! comparator (`cargo xtask gap`).

use domain::trace::*;
use domain::Decimal;

fn dec(coefficient: i64, scale: u32) -> Decimal {
    Decimal::new(coefficient, scale)
}

fn candle(market: &str, timeframe: &str, open_ms: u64) -> CandleSnapshot {
    CandleSnapshot {
        market: MarketId(market.to_string()),
        timeframe: Timeframe(timeframe.to_string()),
        open_time: TimestampMs(open_ms),
        close_time: TimestampMs(open_ms + 299_999),
        open: dec(100, 0),
        high: dec(101, 0),
        low: dec(99, 0),
        close: dec(1005, 1),
        volume: dec(125, 1),
        source: PriceSource("hyperliquid".to_string()),
        observed_at: TimestampMs(open_ms + 300_000),
    }
}

fn events(engine: Engine) -> Vec<TraceEvent> {
    let market = MarketId("BTC-PERP".to_string());
    let cursor = |n: u64| CursorId(format!("BTC-PERP|5m|{n}"));
    vec![
        TraceEvent::new(
            engine,
            1,
            cursor(1),
            EventBody::Open(OpenPayload {
                mode: Mode::Paper,
                market: market.clone(),
                direction: Direction::Long,
                quantity: dec(1, 1),
                entry_price: dec(1005, 1),
                fee: dec(5, 2),
                notional: dec(1005, 2),
                leverage: dec(1, 0),
                signal_id: "s-0001".to_string(),
                quote_source: QuoteSource::Book,
                entry_15m: candle("BTC-PERP", "15m", 1_700_000_000_000),
                entry_5m: candle("BTC-PERP", "5m", 1_700_000_000_000),
                opened_at: TimestampMs(1_700_000_300_000),
            }),
        ),
        TraceEvent::new(
            engine,
            2,
            cursor(2),
            EventBody::Funding(FundingPayload {
                mode: Mode::Paper,
                market: market.clone(),
                charge_time: TimestampMs(1_700_003_600_000),
                amount: dec(-2, 3),
            }),
        ),
        TraceEvent::new(
            engine,
            3,
            cursor(3),
            EventBody::Close(ClosePayload {
                mode: Mode::Paper,
                market: market.clone(),
                direction: Direction::Long,
                quantity: dec(1, 1),
                exit_price: dec(1012, 1),
                fee: dec(5, 2),
                realized_pnl: dec(7, 2),
                funding_total: dec(-2, 3),
                exit_price_source: ExitPriceSource::TradeOhlc,
                trigger_candle: candle("BTC-PERP", "5m", 1_700_006_400_000),
                closed_at: TimestampMs(1_700_006_700_000),
            }),
        ),
        TraceEvent::new(
            engine,
            4,
            cursor(4),
            EventBody::PortfolioDecision(PortfolioDecisionPayload {
                allowed: true,
                reason: PortfolioDecisionReason::Ok,
                account_value: dec(1000, 0),
                margin_used: dec(1005, 2),
                notional: dec(1005, 2),
                unrealized_pnl: dec(7, 2),
                open_positions: 1,
                in_flight_reservations: dec(0, 0),
                source: AccountSource::Venue,
                decided_at: TimestampMs(1_700_006_800_000),
            }),
        ),
        TraceEvent::new(
            engine,
            5,
            cursor(5),
            EventBody::ReconState(ReconStatePayload {
                state: ReconState::VerifiedFlat,
                position_size: dec(0, 0),
                open_protective_orders: 0,
                source: AccountSource::Venue,
                observed_at: TimestampMs(1_700_006_900_000),
            }),
        ),
        TraceEvent::new(
            engine,
            6,
            cursor(6),
            EventBody::Signal(SignalPayload {
                strategy_id: StrategyId("ema-atr-pullback".to_string()),
                descriptor_hash: "h-abc".to_string(),
                market: market.clone(),
                direction: Direction::Short,
                entry_price: dec(1012, 1),
                stop: dec(102, 0),
                target: dec(99, 0),
                candle: candle("BTC-PERP", "5m", 1_700_006_400_000),
                emitted_at: TimestampMs(1_700_006_700_000),
            }),
        ),
        TraceEvent::new(
            engine,
            7,
            cursor(7),
            EventBody::ErrorClassification(ErrorClassificationPayload {
                label: "Hyperliquid request failed (subscribe_candles)".to_string(),
                shape: ErrorShape::Http5xx,
                classification: ErrorClass::Retryable,
                cause_chain: vec!["transport: connection reset".to_string()],
                candle_consumed: false,
                observed_at: TimestampMs(1_700_006_900_000),
            }),
        ),
        TraceEvent::new(
            engine,
            8,
            cursor(8),
            EventBody::Fill(FillPayload {
                mode: Mode::Paper,
                market: market.clone(),
                order_id: 42,
                client_order_id: Some("0xabc".to_string()),
                price: dec(1005, 1),
                quantity: dec(1, 1),
                fee: dec(5, 2),
                realized_pnl: None,
                price_source: ExitPriceSource::VenueFill,
                filled_at: TimestampMs(1_700_000_300_000),
            }),
        ),
        TraceEvent::new(
            engine,
            9,
            cursor(9),
            EventBody::CapitalEpoch(CapitalEpochPayload {
                epoch: 1,
                epoch_kind: CapitalEpochKind::Seed,
                amount: dec(1000, 0),
                anchored_balance: dec(0, 0),
                created_at: TimestampMs(1_699_000_000_000),
            }),
        ),
        TraceEvent::new(
            engine,
            10,
            cursor(10),
            EventBody::Reduce(ReducePayload {
                mode: Mode::Paper,
                market,
                direction: Direction::Long,
                residual_quantity: dec(4, 2),
                exit_price: dec(1012, 1),
                fee: dec(2, 2),
                realized_pnl: dec(3, 2),
                exit_price_source: ExitPriceSource::TradeOhlc,
                closed_at: TimestampMs(1_700_006_700_000),
            }),
        ),
    ]
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut engine = Engine::Samplebot;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--engine" => {
                engine = match args.next().as_deref() {
                    Some("samplebot") => Engine::Samplebot,
                    Some("roboperp") => Engine::Roboperp,
                    Some(other) => return Err(format!("unknown engine: {other}").into()),
                    None => return Err("missing value for --engine".into()),
                };
            }
            other => return Err(format!("unknown arg: {other}").into()),
        }
    }
    for event in events(engine) {
        println!("{}", serde_json::to_string(&event)?);
    }
    Ok(())
}
