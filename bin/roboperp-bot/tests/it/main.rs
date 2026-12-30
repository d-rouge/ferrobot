#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    clippy::indexing_slicing
)]

mod audit;
mod backtest;
mod control;
mod dataset_feed;
mod historical;
mod recorder;
mod strategy_runtime;

use std::io::{BufRead, Write};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use domain::model::{ClientOrderId, Direction, MarketQuote, Symbol, Timestamp};
use domain::trace::Mode;
use domain::Decimal;
use exchange_port::ExecutionClient;
use journal::{EventType, ExitReason, JournalEvent, OpenPosition, ReplayEpoch, RiskJournal};
use paper_venue::{
    Candle, FillError, FundingEntry, LedgerPosition, PaperAccountBasis, PaperConfig,
    PaperExitOutcome, PaperLedger, PaperRiskExitOutcome, PaperVenue,
};
use risk_engine::{
    Direction as RiskDirection, EntryReview, ExitReview, OpenRiskPosition, PerpetualRisk,
    PositionRiskDecision, RiskConfig, RiskDay, RiskDecision, RiskQuote, RiskSignal, RiskState,
    RiskTrigger, StopLoss,
};
use roboperp_bot::paper_runtime::{
    FundingRateEntry, PaperActionOutcome, PaperRuntime, PaperRuntimeConfig,
};
use roboperp_bot::risk_runtime::{OpenRiskObservations, RiskRuntime};
use strategies::{Candle as StrategyCandle, EmaCrossoverExit, ExitPosition, StrategyExitRule};

const NOW: i64 = 1_800_000_000_000;
const ENTRY_INTERVAL: i64 = 900_000;
const PROTECTION_INTERVAL: i64 = 300_000;
const MIDNIGHT: i64 = 1_800_057_600_000;

#[cfg(feature = "lighter-testnet")]
#[test]
fn lighter_cli_rejects_conflicting_deployment_before_loading_credentials() {
    for (name, value) in [("BROKER", "hyperliquid"), ("LIGHTER_NETWORK", "mainnet")] {
        let output = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .env(name, value)
            .args(["--mode", "exchange", "--provider", "lighter", "--testnet"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(name));
    }
}

#[test]
fn exchange_instance_rejects_scope_mismatches_before_loading_credentials() {
    let example =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/exchange.example.json");
    let run = |extra: &[(&str, &str)]| {
        let output = Command::new(env!("CARGO_BIN_EXE_roboperp-bot"))
            .env_clear()
            .env("BOT_ID", "testnet-bot")
            .env("BROKER", "hyperliquid")
            .env("HYPERLIQUID_NETWORK", "testnet")
            .envs(extra.iter().copied())
            .args(["--mode", "exchange", "--start-paused", "--config"])
            .arg(&example)
            .output()
            .unwrap();
        assert!(!output.status.success());
        String::from_utf8(output.stderr).unwrap()
    };
    for (name, value) in [
        ("BOT_ID", "other"),
        ("BROKER", "unsupported"),
        ("HYPERLIQUID_NETWORK", "mainnet"),
    ] {
        let error = run(&[(name, value)]);
        assert!(error.contains(name), "{error}");
    }
    let missing = run(&[]);
    assert!(missing.contains("ROBOPER_HYPERLIQUID_ACCOUNT"), "{missing}");

    // No key or external connection is involved in these file-source checks.
    let path = std::env::temp_dir().join(format!("instance-line-{}", std::process::id()));
    std::fs::write(&path, "test-only-marker\r\n").unwrap();
    let file = ("ROBOPER_HYPERLIQUID_ACCOUNT_FILE", path.to_str().unwrap());
    let loaded = run(&[file]);
    assert!(loaded.contains("ROBOPER_HYPERLIQUID_SECRET"), "{loaded}");
    let conflict = run(&[file, ("ROBOPER_HYPERLIQUID_ACCOUNT", "test-only-marker")]);
    assert!(conflict.contains("set only one"));
    std::fs::write(&path, "test-only-marker\nsecond-line").unwrap();
    let invalid = run(&[file]);
    std::fs::remove_file(path).unwrap();
    assert!(invalid.contains("single nonempty line"));
    for error in [loaded, conflict, invalid] {
        assert!(!error.contains("test-only-marker"));
    }
}

#[test]
fn exchange_policy_rejects_higher_venue_fees_and_adapter_slippage() {
    use exchange_port::Fees;
    use roboperp_bot::exchange_policy::validate_execution_costs;
    let mut config = risk_config();
    config.fee_bps = 45.0;
    config.slippage_bps = 2.0;
    let matching = Fees {
        maker: Decimal::new(-1, 4),
        taker: Decimal::new(45, 4),
    };
    assert!(validate_execution_costs(&config, 2.0, matching).is_ok());

    let higher_taker = Fees {
        taker: Decimal::new(46, 4),
        ..matching
    };
    let error = validate_execution_costs(&config, 2.0, higher_taker).unwrap_err();
    assert!(error.contains("taker fee"), "{error}");

    let error = validate_execution_costs(&config, 2.01, matching).unwrap_err();
    assert!(error.contains("slippage_bps"), "{error}");

    for invalid in [f64::NAN, f64::INFINITY, -0.1] {
        assert!(validate_execution_costs(&config, invalid, matching).is_err());
    }
}

#[test]
fn cli_publishes_and_enforces_the_versioned_risk_contract() {
    let executable = env!("CARGO_BIN_EXE_roboperp-bot");
    let output = Command::new(executable)
        .args(["--mode", "risk-contract"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let contract: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        contract.get("id").and_then(serde_json::Value::as_str),
        Some(PerpetualRisk::CONTRACT.id)
    );
    assert_eq!(
        contract
            .get("trading_day_timezone")
            .and_then(serde_json::Value::as_str),
        Some("UTC")
    );

    let mut child = Command::new(executable)
        .args(["--mode", "risk-review"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for line in [
        serde_json::json!({"contract": PerpetualRisk::CONTRACT.id, "config": risk_config(), "max_data_age_ms": 3000}),
        serde_json::json!({
            "event": "open_day", "at_ms": NOW, "settled_balance": "1010",
            "unrealized_price_pnl": "0", "allocation_ceiling": "1000"
        }),
        serde_json::json!({
            "event": "open_position", "review": {
                "event_id": "funding-cycle", "trigger": "funding_settled", "now_ms": NOW,
                "quote_as_of_ms": NOW, "protection_as_of_ms": NOW, "position": {
                    "trade_id": "swing", "market": "BTC", "direction": "long", "quantity": "1",
                    "entry_price": "100", "net_cash_pnl": "-10", "approved_trade_budget": "10", "size_decimals": 5
                },
                "executable_close_price": "130", "stop_trigger": "90",
                "stop_covered_quantity": "1", "next_funding_debit_per_unit": "0", "action_pending": false
            }
        }),
    ] {
        writeln!(input, "{line}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    let mut events = stdout
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap());
    let day = events.next().unwrap();
    let decision = events.next().unwrap();
    assert_eq!(
        day.get("surplus_at_open")
            .and_then(serde_json::Value::as_str),
        Some("10")
    );
    assert_eq!(
        decision.get("decision").and_then(serde_json::Value::as_str),
        Some("reduce")
    );
    assert_eq!(
        decision
            .pointer("/request/quantity")
            .and_then(serde_json::Value::as_str),
        Some("0.25")
    );
    assert!(events.next().is_none());
}

struct Ledger {
    position: Mutex<Option<LedgerPosition>>,
    now: i64,
    basis: PaperAccountBasis,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            position: Mutex::new(None),
            now: NOW,
            basis: PaperAccountBasis::new(
                Timestamp(NOW as u64),
                Decimal::from(1000),
                Decimal::ZERO,
                Decimal::from(1000),
                Decimal::from(1000),
            )
            .unwrap(),
        }
    }
}

#[async_trait]
impl PaperLedger for Ledger {
    async fn position(&self) -> Option<LedgerPosition> {
        self.position.lock().unwrap().clone()
    }

    async fn closed_candles(&self, count: usize, up_to: i64) -> Result<Vec<Candle>, FillError> {
        Ok((0..count)
            .rev()
            .map(|index| {
                let close = up_to - index as i64 * PROTECTION_INTERVAL;
                Candle {
                    open_time: close - PROTECTION_INTERVAL,
                    close_time: close,
                    open: 100.0,
                    high: 101.0,
                    low: 94.0,
                    close: 95.0,
                }
            })
            .collect())
    }

    async fn funding_history(
        &self,
        _: &str,
        _: i64,
        _: i64,
    ) -> Result<Vec<FundingEntry>, FillError> {
        Ok(Vec::new())
    }

    async fn last_scanned(&self, _: &str) -> Option<i64> {
        None
    }

    async fn advance_cursor(&self, _: &str, _: i64) {}

    fn now(&self) -> i64 {
        self.now
    }

    async fn account_basis(&self) -> Result<PaperAccountBasis, FillError> {
        Ok(self.basis)
    }
}

fn risk_config() -> RiskConfig {
    RiskConfig {
        market: "BTC".into(),
        max_daily_trades: 4,
        max_daily_loss: 0.02,
        max_drawdown_pct: 0.0,
        max_spread_bps: 0.0,
        max_atr_pct: 0.0,
        cooldown_candles: 2,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        stop_gap_bps: 0.0,
        thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        risk_per_trade: 0.01,
        leverage: 3.0,
        min_order_value_usd: 10.0,
        max_margin_utilization: 1.0,
        max_account_notional_usd: 0.0,
        paper_capital_usd: 1000.0,
    }
}

fn paper_config() -> PaperConfig {
    PaperConfig {
        market: "BTC".into(),
        size_decimals: 5,
        capital_usd: 1000.0,
        leverage: 3.0,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        exit_slippage_bps: 0.0,
        partial_exit_ratio: 1.0,
        tick_size: 0.1,
        min_order_value_usd: 10.0,
    }
}

#[tokio::test]
async fn strategy_can_use_a_protective_stop_and_close_at_an_ema_crossover() {
    let open = NOW - 2 * ENTRY_INTERVAL;
    let entry = NOW - ENTRY_INTERVAL;
    let trade_id = format!("BTC:{open}:LONG");
    let policy = PerpetualRisk::new(risk_config(), 3_000).unwrap();
    let assessed = policy
        .review_entry(&EntryReview {
            now_ms: entry,
            signal: RiskSignal {
                id: trade_id.clone(),
                market: "BTC".into(),
                direction: RiskDirection::Long,
                candle_open_time: open,
                candle_close_time: entry,
                entry_interval_ms: ENTRY_INTERVAL,
                atr: None,
                stop_loss: StopLoss::Price(90.0),
                take_profit: None,
            },
            quote: RiskQuote {
                market: Some("BTC".into()),
                sz_decimals: Some(5),
                timestamp: entry,
                bid: 99.0,
                ask: 100.0,
                bid_size: 10.0,
                ask_size: 10.0,
            },
            state: RiskState {
                balance: 800.0,
                position: None,
                opened_at: Vec::new(),
                closed_trades: Vec::new(),
                processed_signals: Vec::new(),
                last_closed_at: None,
                peak_balance: None,
                capital_usd: Some(1000.0),
            },
            day: RiskDay::open(
                entry,
                Decimal::from(800),
                Decimal::ZERO,
                Decimal::from(1000),
            )
            .unwrap(),
            equity: Decimal::from(800),
            net_transfers: Decimal::ZERO,
            unreleased_surplus: Decimal::ZERO,
            venue_available_margin: Decimal::from(800),
            next_funding_debit_per_unit: Decimal::ZERO,
            entries_paused: false,
            action_pending: false,
        })
        .unwrap();
    let RiskDecision::Allowed { plan } = assessed.decision else {
        panic!("expected approved entry")
    };
    assert_eq!(assessed.approved_trade_budget, Some(Decimal::from(8)));

    let ledger = Arc::new(Ledger::default());
    let venue = PaperVenue::new(paper_config(), ledger.clone());
    let symbol = Symbol::from("BTC");
    let quote = MarketQuote {
        bid: Decimal::from(99),
        ask: Decimal::from(100),
        bid_size: Decimal::from(10),
        ask_size: Decimal::from(10),
        bid_levels: None,
        ask_levels: None,
    };
    let opened = venue
        .execute_ioc(
            &symbol,
            Direction::Long,
            &quote,
            Decimal::try_from(plan.quantity).unwrap(),
            false,
            ClientOrderId::new("entry"),
        )
        .await
        .unwrap();
    let protection = venue
        .place_protection_orders(
            &symbol,
            Direction::Long,
            opened.quantity,
            plan.protection_request().unwrap(),
            5,
            &trade_id,
        )
        .await
        .unwrap();
    assert!(protection.target.is_none());
    *ledger.position.lock().unwrap() = Some(LedgerPosition {
        trade_id: trade_id.clone(),
        market: "BTC".into(),
        direction: Direction::Long,
        quantity: plan.quantity,
        entry_price: plan.price,
        opened_at: entry,
        size_decimals: Some(5),
        stop: plan.stop,
        target: plan.target,
        protection_generation: Some(0),
        protection_evaluated_through: None,
        stop_client_order_id: protection.stop.0,
        target_client_order_id: None,
    });
    assert_eq!(venue.open_orders(&symbol).await.unwrap().len(), 1);

    let bars: Vec<_> = [95.0, 100.0, 94.0]
        .into_iter()
        .zip((0..=2).rev())
        .map(|(price, index)| {
            let close_time = NOW - index * ENTRY_INTERVAL;
            StrategyCandle {
                open_time: close_time - ENTRY_INTERVAL,
                close_time,
                open: price,
                high: price,
                low: price,
                close: price,
                volume: None,
            }
        })
        .collect();
    let exit = EmaCrossoverExit::new(1, 2, ENTRY_INTERVAL)
        .unwrap()
        .evaluate(
            ExitPosition {
                trade_id: &trade_id,
                market: "BTC",
                direction: Direction::Long,
                opened_at: Timestamp(entry as u64),
            },
            &bars,
            NOW,
        )
        .unwrap()
        .expect("adverse crossover");
    let quote = MarketQuote {
        bid: Decimal::from(94),
        ask: Decimal::from(95),
        ..quote
    };
    let PaperExitOutcome::StrategyFill(closed) =
        venue.execute_strategy_exit(&exit, &quote).await.unwrap()
    else {
        panic!("stop should remain untriggered")
    };
    assert_eq!(closed.quantity, opened.quantity);
    assert_eq!(closed.price, quote.bid);
    assert_eq!(venue.position_size(&symbol).await.unwrap(), Decimal::ZERO);
}

#[tokio::test]
async fn funding_reduces_risk_between_strategy_candles_and_keeps_stop_on_residual() {
    let decision_time = NOW + PROTECTION_INTERVAL;
    let ledger = Arc::new(Ledger {
        now: decision_time,
        ..Ledger::default()
    });
    // The paper execution feed has closed a 5m bar inside the 15m strategy bar.
    let opened_at = NOW;
    let venue = PaperVenue::new(paper_config(), ledger.clone());
    *ledger.position.lock().unwrap() = Some(LedgerPosition {
        trade_id: "swing".into(),
        market: "BTC".into(),
        direction: Direction::Long,
        quantity: 1.0,
        entry_price: 100.0,
        opened_at,
        size_decimals: Some(5),
        stop: 90.0,
        target: None,
        protection_generation: Some(0),
        protection_evaluated_through: None,
        stop_client_order_id: "stop".into(),
        target_client_order_id: None,
    });
    let policy = PerpetualRisk::new(risk_config(), 3_000).unwrap();
    let mut review = ExitReview {
        event_id: "funding-cycle".into(),
        trigger: RiskTrigger::FundingSettled,
        now_ms: decision_time,
        quote_as_of_ms: decision_time,
        protection_as_of_ms: decision_time,
        position: OpenRiskPosition {
            trade_id: "swing".into(),
            market: "BTC".into(),
            direction: RiskDirection::Long,
            quantity: Decimal::ONE,
            entry_price: Decimal::from(100),
            net_cash_pnl: Decimal::from(-10),
            approved_trade_budget: Decimal::from(10),
            size_decimals: 5,
        },
        executable_close_price: Decimal::from(130),
        stop_trigger: Decimal::from(90),
        stop_covered_quantity: Decimal::ONE,
        next_funding_debit_per_unit: Decimal::ZERO,
        action_pending: false,
    };
    let PositionRiskDecision::Reduce { request } = policy.review_open(&review).unwrap() else {
        panic!("expected risk reduction after funding");
    };
    let quote = MarketQuote {
        bid: Decimal::from(130),
        ask: Decimal::from(131),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    };
    let outcome = venue.execute_risk_exit(&request, &quote).await.unwrap();
    let PaperRiskExitOutcome::Fill(fill) = &outcome else {
        panic!("expected paper risk fill")
    };
    assert_eq!(fill.quantity, Decimal::new(25, 2));
    assert_eq!(
        venue.execute_risk_exit(&request, &quote).await.unwrap(),
        outcome
    );
    let residual = Decimal::ONE - fill.quantity;
    ledger.position.lock().unwrap().as_mut().unwrap().quantity = residual.as_f64();
    let orders = venue.open_orders(&Symbol::from("BTC")).await.unwrap();
    let stop = orders.first().unwrap();
    assert!(stop.reduce_only);
    assert_eq!(stop.size, residual);

    review.event_id = "reconciled-fill".into();
    review.trigger = RiskTrigger::Fill;
    review.position.quantity = residual;
    review.position.net_cash_pnl += fill.realized_pnl.unwrap() - fill.fee.unwrap();
    review.stop_covered_quantity = stop.size;
    assert_eq!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Hold
    );
}

fn journal_event(trade_id: &str, opened_at: i64) -> JournalEvent {
    JournalEvent {
        bot_name: "paperbot".into(),
        network: "testnet".into(),
        mode: Mode::Paper,
        event_id: format!("{trade_id}:open"),
        trade_id: trade_id.into(),
        event_type: EventType::Open,
        market: "BTC".into(),
        direction: Direction::Long,
        timestamp: Timestamp(opened_at as u64),
        quote_timestamp: Timestamp(opened_at as u64),
        signal_candle_time: Timestamp((opened_at - ENTRY_INTERVAL) as u64),
        bid: Decimal::from(99),
        ask: Decimal::from(100),
        price: Decimal::from(100),
        quantity: Decimal::ONE,
        spread: Decimal::ONE,
        slippage: Decimal::ZERO,
        fee: Decimal::ZERO,
        balance: Decimal::from(1000),
        stop: Decimal::from(90),
        target: Some(Decimal::from(110)),
        reason: ExitReason::Signal,
        realized_pnl: None,
        funding: Some(Decimal::ZERO),
        exit_price_source: None,
        exit_evidence: None,
        trigger_candle: None,
        position: Some(OpenPosition {
            trade_id: trade_id.into(),
            market: "BTC".into(),
            direction: Direction::Long,
            quantity: Decimal::ONE,
            entry_price: Decimal::from(100),
            entry_fee: Decimal::ZERO,
            size_decimals: Some(5),
            stop: Decimal::from(90),
            target: Some(Decimal::from(110)),
            opened_at: Timestamp(opened_at as u64),
            signal_candle_time: Timestamp((opened_at - ENTRY_INTERVAL) as u64),
            protection_generation: Some(0),
            funding_settled_through: None,
            protection_evaluated_through: None,
        }),
    }
}

fn closed_trade(trade_id: &str, close_price: i64) -> Vec<JournalEvent> {
    let opened_at = NOW - 2 * ENTRY_INTERVAL;
    let closed_at = NOW - ENTRY_INTERVAL;
    let open = journal_event(trade_id, opened_at);
    let pnl = Decimal::from(close_price - 100);
    let close = JournalEvent {
        event_id: format!("{trade_id}:close"),
        event_type: EventType::Close,
        timestamp: Timestamp(closed_at as u64),
        quote_timestamp: Timestamp(closed_at as u64),
        price: Decimal::from(close_price),
        realized_pnl: Some(pnl),
        balance: Decimal::from(1000) + pnl,
        reason: ExitReason::Target,
        exit_price_source: Some(journal::ExitPriceSource::VenueFill),
        exit_evidence: None,
        trigger_candle: None,
        position: None,
        ..open.clone()
    };
    vec![open, close]
}

async fn assert_sizing_and_preflight_agree(basis: PaperAccountBasis) {
    let venue = PaperVenue::new(
        PaperConfig {
            capital_usd: 123_456.0,
            ..paper_config()
        },
        Arc::new(Ledger {
            basis,
            ..Ledger::default()
        }),
    );
    let available = venue.available_usd().await.unwrap();
    let expected_available = basis.operating_capital();
    assert_eq!(available, expected_available);

    let open = NOW - ENTRY_INTERVAL;
    let quote = RiskQuote {
        market: Some("BTC".into()),
        sz_decimals: Some(5),
        timestamp: NOW,
        bid: 99.0,
        ask: 100.0,
        bid_size: 10.0,
        ask_size: 10.0,
    };
    let policy = PerpetualRisk::new(risk_config(), 3_000).unwrap();
    let day = RiskDay::open(
        NOW,
        basis.settled_balance,
        basis.unrealized_pnl,
        basis.allocation_usd,
    )
    .unwrap();
    let review = EntryReview {
        now_ms: NOW,
        signal: RiskSignal {
            id: format!("BTC:{open}:LONG"),
            market: "BTC".into(),
            direction: RiskDirection::Long,
            candle_open_time: open,
            candle_close_time: NOW,
            entry_interval_ms: ENTRY_INTERVAL,
            atr: None,
            stop_loss: StopLoss::Price(90.0),
            take_profit: None,
        },
        quote: quote.clone(),
        state: RiskState {
            balance: basis.equity.as_f64(),
            position: None,
            opened_at: Vec::new(),
            closed_trades: Vec::new(),
            processed_signals: Vec::new(),
            last_closed_at: None,
            peak_balance: None,
            capital_usd: Some(basis.allocation_usd.as_f64()),
        },
        day,
        equity: basis.equity,
        net_transfers: Decimal::ZERO,
        unreleased_surplus: basis
            .equity
            .checked_sub(basis.allocation_usd)
            .unwrap()
            .max(Decimal::ZERO),
        venue_available_margin: available,
        next_funding_debit_per_unit: Decimal::ZERO,
        entries_paused: false,
        action_pending: false,
    };
    let assessed = policy.review_entry(&review).unwrap();
    let RiskDecision::Allowed { plan } = assessed.decision else {
        panic!("expected approved paper entry: {:?}", assessed.decision);
    };
    venue
        .prepare_market(&Symbol::from("BTC"), Decimal::from(3))
        .await
        .unwrap();
    let market_quote = MarketQuote {
        bid: Decimal::from(99),
        ask: Decimal::from(100),
        bid_size: Decimal::from(10),
        ask_size: Decimal::from(10),
        bid_levels: None,
        ask_levels: None,
    };
    let fill = venue
        .execute_ioc(
            &Symbol::from("BTC"),
            Direction::Long,
            &market_quote,
            Decimal::try_from(plan.quantity).unwrap(),
            false,
            ClientOrderId::new("shared-basis"),
        )
        .await
        .unwrap();
    let required = fill.price * fill.quantity / Decimal::from(3) + fill.fee.unwrap();
    assert!(
        required <= available,
        "plan sized against {available} required {required}"
    );
}

#[tokio::test]
async fn paper_sizing_and_preflight_share_the_reconciled_basis() {
    let as_of = Timestamp(NOW as u64);
    let funding = [];
    let gain_events = closed_trade("gain", 110);
    let gain_journal = RiskJournal {
        bot_name: "paperbot",
        network: "testnet",
        market: "BTC",
        mode: Mode::Paper,
        events: &gain_events,
        funding: &funding,
        funding_complete_through: as_of,
        capital_epochs: &[],
        seed_capital: Decimal::from(1000),
    };
    let gain_accounting = gain_journal.mark_to_market(as_of, None).unwrap();
    let gain_basis = PaperAccountBasis::from_risk_accounting(
        &gain_accounting,
        gain_accounting.journal.capital_usd,
        as_of,
    )
    .unwrap();
    assert_eq!(gain_basis.equity, Decimal::from(1010));
    assert_eq!(gain_basis.operating_capital(), Decimal::from(1000));
    assert_sizing_and_preflight_agree(gain_basis).await;

    let loss_events = closed_trade("loss", 90);
    let loss_journal = RiskJournal {
        events: &loss_events,
        ..gain_journal
    };
    let loss_accounting = loss_journal.mark_to_market(as_of, None).unwrap();
    let loss_basis = PaperAccountBasis::from_risk_accounting(
        &loss_accounting,
        loss_accounting.journal.capital_usd,
        as_of,
    )
    .unwrap();
    assert_eq!(loss_basis.equity, Decimal::from(990));
    assert_sizing_and_preflight_agree(loss_basis).await;

    let epochs = [ReplayEpoch {
        effective_from: Timestamp(0),
        starting_balance_usd: Decimal::from(1200),
    }];
    let changed_journal = RiskJournal {
        events: &[],
        funding: &funding,
        capital_epochs: &epochs,
        ..gain_journal
    };
    let changed_accounting = changed_journal.mark_to_market(as_of, None).unwrap();
    let changed_basis = PaperAccountBasis::from_risk_accounting(
        &changed_accounting,
        changed_accounting.journal.capital_usd,
        as_of,
    )
    .unwrap();
    assert_eq!(changed_basis.equity, Decimal::from(1200));
    assert_eq!(changed_basis.allocation_usd, Decimal::from(1200));
    assert_sizing_and_preflight_agree(changed_basis).await;
}

fn runtime() -> RiskRuntime {
    RiskRuntime::new(
        "paperbot",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        Decimal::from(1000),
        PerpetualRisk::CONTRACT.id,
    )
    .unwrap()
}

fn entry_observations(now: i64) -> (RiskSignal, RiskQuote) {
    let candle_open = now - ENTRY_INTERVAL;
    (
        RiskSignal {
            id: format!("BTC:{candle_open}:LONG"),
            market: "BTC".into(),
            direction: RiskDirection::Long,
            candle_open_time: candle_open,
            candle_close_time: now,
            entry_interval_ms: ENTRY_INTERVAL,
            atr: None,
            stop_loss: StopLoss::Price(90.0),
            take_profit: None,
        },
        RiskQuote {
            market: Some("BTC".into()),
            sz_decimals: Some(5),
            timestamp: now,
            bid: 99.0,
            ask: 100.0,
            bid_size: 10.0,
            ask_size: 10.0,
        },
    )
}

fn close_with_funding(open: &JournalEvent, close_at: i64, funding: Decimal) -> JournalEvent {
    JournalEvent {
        event_id: format!("{}:close", open.trade_id),
        event_type: EventType::Close,
        timestamp: Timestamp(close_at as u64),
        quote_timestamp: Timestamp(close_at as u64),
        price: open.position.as_ref().unwrap().entry_price,
        realized_pnl: Some(-funding),
        balance: Decimal::from(1000) - funding,
        reason: ExitReason::Target,
        funding: Some(funding),
        exit_price_source: Some(journal::ExitPriceSource::VenueFill),
        exit_evidence: None,
        trigger_candle: None,
        position: None,
        ..open.clone()
    }
}

fn run_funding_and_close(
    runtime: &mut RiskRuntime,
    day_open: i64,
    funding_at: i64,
    close_at: i64,
) -> (Decimal, Decimal, RiskDayDecision) {
    runtime
        .record_funding(
            "hour-1",
            "trade",
            Timestamp(funding_at as u64),
            Decimal::from(2),
        )
        .unwrap();
    let now = close_at + 2 * ENTRY_INTERVAL;
    runtime
        .mark_funding_complete_through(Timestamp((now + 1) as u64))
        .unwrap();
    let open = journal_event("trade", day_open);
    runtime
        .append_event(close_with_funding(&open, close_at, Decimal::from(2)))
        .unwrap();
    let accounting = runtime.accounting(now, None).unwrap();
    let day = runtime.day().unwrap();
    let pnl = runtime.daily_pnl(now, accounting.equity).unwrap();
    let daily_limit = day.operating_capital() * Decimal::new(2, 2);
    let (signal, quote) = entry_observations(now);
    let assessment = runtime
        .review_entry(&signal, &quote, now, None, accounting.equity, false, false)
        .unwrap();
    assert_eq!(accounting.equity, Decimal::from(998));
    assert_eq!(
        runtime.approved_budget(&signal.id),
        assessment.approved_trade_budget
    );
    (
        accounting.equity,
        daily_limit + pnl,
        RiskDayDecision {
            decision: format!("{:?}", assessment.decision),
            budget: assessment.approved_trade_budget,
        },
    )
}

struct RiskDayDecision {
    decision: String,
    budget: Option<Decimal>,
}

#[test]
fn risk_runtime_restart_before_funding_matches_continuous_run() {
    let day_open = NOW - 3_600_000;
    let funding_at = day_open + PROTECTION_INTERVAL;
    let close_at = day_open + 2 * PROTECTION_INTERVAL;
    let mut continuous = runtime();
    continuous
        .open_day(
            day_open,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        )
        .unwrap();
    continuous
        .append_event(journal_event("trade", day_open))
        .unwrap();
    continuous
        .mark_funding_complete_through(Timestamp(day_open as u64))
        .unwrap();

    let snapshot = continuous.to_json().unwrap();
    let mut restarted = RiskRuntime::from_json(
        "paperbot",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        PerpetualRisk::CONTRACT.id,
        &snapshot,
    )
    .unwrap();

    let continuous_result = run_funding_and_close(&mut continuous, day_open, funding_at, close_at);
    let restarted_result = run_funding_and_close(&mut restarted, day_open, funding_at, close_at);
    assert_eq!(continuous_result.0, restarted_result.0);
    assert_eq!(continuous_result.1, restarted_result.1);
    assert_eq!(continuous_result.2.decision, restarted_result.2.decision);
    assert_eq!(continuous_result.2.budget, restarted_result.2.budget);
    // Recording the same durable payment twice does not change equity.
    let before = restarted.accounting(close_at + 1, None).unwrap();
    assert!(!restarted
        .record_funding(
            "hour-1",
            "trade",
            Timestamp(funding_at as u64),
            Decimal::from(2)
        )
        .unwrap());
    let after = restarted.accounting(close_at + 1, None).unwrap();
    assert_eq!(before.equity, after.equity);
}

#[test]
fn capital_change_requires_fresh_margin_and_does_not_change_daily_pnl() {
    let start = NOW - 3_600_000;
    let mut runtime = runtime();
    runtime
        .open_day(
            start,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        )
        .unwrap();
    let effective = start + PROTECTION_INTERVAL;
    assert!(runtime
        .apply_capital_change(
            Timestamp(effective as u64),
            Decimal::from(1200),
            effective + 1_000,
            effective,
            Decimal::from(1100),
            5_000,
        )
        .is_err());
    assert_eq!(
        runtime
            .apply_capital_change(
                Timestamp(effective as u64),
                Decimal::from(1200),
                effective + 1_000,
                effective,
                Decimal::from(1200),
                5_000,
            )
            .unwrap(),
        Decimal::from(1200)
    );
    assert!(runtime
        .apply_capital_change(
            Timestamp((effective - 1) as u64),
            Decimal::from(1300),
            effective + 1_000,
            effective,
            Decimal::from(1300),
            5_000,
        )
        .is_err());
    runtime
        .mark_funding_complete_through(Timestamp((effective + 2_000) as u64))
        .unwrap();
    let accounting = runtime.accounting(effective + 2_000, None).unwrap();
    assert_eq!(accounting.equity, Decimal::from(1200));
    assert_eq!(
        runtime
            .daily_pnl(effective + 2_000, accounting.equity)
            .unwrap(),
        Decimal::ZERO
    );
}

#[test]
fn capital_transfers_preserve_trading_pnl_across_restart_and_midnight() {
    let mut runtime = runtime();
    let opening_allocation = Decimal::from(1000);
    let opening = NOW - 3 * ENTRY_INTERVAL;
    runtime
        .open_day(
            opening,
            opening_allocation,
            Decimal::ZERO,
            opening_allocation,
        )
        .unwrap();
    let [open, close] = closed_trade("loss", 90).try_into().unwrap();
    runtime.append_event(open).unwrap();
    runtime.append_event(close).unwrap();
    runtime
        .mark_funding_complete_through(Timestamp((MIDNIGHT + 1) as u64))
        .unwrap();
    let before = runtime.accounting(NOW - 1, None).unwrap();
    let deposit = Decimal::from(200);
    let new_allocation = opening_allocation + deposit;
    runtime
        .apply_capital_change(
            Timestamp(NOW as u64),
            new_allocation,
            NOW,
            NOW,
            new_allocation,
            5_000,
        )
        .unwrap();
    let after = runtime.accounting(NOW, None).unwrap();
    assert_eq!(after.equity - before.equity, deposit);
    assert_eq!(
        runtime.daily_pnl(NOW - 1, before.equity).unwrap(),
        Decimal::from(-10)
    );
    assert_eq!(
        runtime.daily_pnl(NOW, after.equity).unwrap(),
        Decimal::from(-10)
    );
    let next_entry = NOW + ENTRY_INTERVAL;
    let (signal, quote) = entry_observations(next_entry);
    let assessment = runtime
        .review_entry(
            &signal,
            &quote,
            next_entry,
            None,
            new_allocation,
            false,
            false,
        )
        .unwrap();
    let daily_limit = opening_allocation * Decimal::new(2, 2);
    assert_eq!(
        assessment.approved_trade_budget,
        Some(daily_limit + runtime.daily_pnl(next_entry, after.equity).unwrap())
    );

    let mut restarted = RiskRuntime::from_json(
        "paperbot",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        PerpetualRisk::CONTRACT.id,
        &runtime.to_json().unwrap(),
    )
    .unwrap();
    let withdrawal = Decimal::from(50);
    restarted
        .apply_capital_change(
            Timestamp(MIDNIGHT as u64),
            new_allocation - withdrawal,
            MIDNIGHT,
            MIDNIGHT,
            new_allocation,
            5_000,
        )
        .unwrap();
    let overnight = restarted.accounting_before(MIDNIGHT, None).unwrap();
    assert_eq!(overnight.equity, after.equity);
    restarted
        .open_day(
            MIDNIGHT,
            overnight.settled_balance,
            overnight.unrealized_price_pnl,
            new_allocation,
        )
        .unwrap();
    let after = restarted.accounting(MIDNIGHT, None).unwrap();
    assert_eq!(overnight.equity - after.equity, withdrawal);
    assert_eq!(
        restarted.daily_pnl(MIDNIGHT, after.equity).unwrap(),
        Decimal::ZERO
    );
}

#[test]
fn daily_loss_breach_during_operator_pause_survives_recovery_and_restart() {
    let mut runtime = runtime();
    let capital = Decimal::from(1000);
    let opened_at = MIDNIGHT - 5 * ENTRY_INTERVAL;
    let breached_at = opened_at + ENTRY_INTERVAL;
    let recovered_at = breached_at + ENTRY_INTERVAL;
    let next_entry = recovered_at + 2 * ENTRY_INTERVAL;
    runtime
        .open_day(opened_at, capital, Decimal::ZERO, capital)
        .unwrap();
    let open = journal_event("carried", opened_at);
    runtime.append_event(open.clone()).unwrap();
    runtime
        .mark_funding_complete_through(Timestamp(MIDNIGHT as u64))
        .unwrap();

    let (signal, quote) = entry_observations(breached_at);
    let review = runtime
        .review_entry(
            &signal,
            &quote,
            breached_at,
            Some(Decimal::from(75)),
            capital,
            true,
            false,
        )
        .unwrap();
    assert!(matches!(
        review.decision,
        RiskDecision::Blocked {
            reason: "entries_paused"
        }
    ));
    assert!(runtime.day().unwrap().daily_loss_latched());

    let mut restarted = RiskRuntime::from_json(
        "paperbot",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        PerpetualRisk::CONTRACT.id,
        &runtime.to_json().unwrap(),
    )
    .unwrap();
    restarted
        .append_event(close_with_funding(&open, recovered_at, Decimal::ZERO))
        .unwrap();
    let (signal, quote) = entry_observations(next_entry);
    let review = restarted
        .review_entry(&signal, &quote, next_entry, None, capital, false, false)
        .unwrap();
    assert!(matches!(
        review.decision,
        RiskDecision::Blocked {
            reason: "daily_loss_limit"
        }
    ));

    restarted
        .open_day(MIDNIGHT, capital, Decimal::ZERO, capital)
        .unwrap();
    let (signal, quote) = entry_observations(MIDNIGHT);
    let review = restarted
        .review_entry(&signal, &quote, MIDNIGHT, None, capital, false, false)
        .unwrap();
    assert!(matches!(review.decision, RiskDecision::Allowed { .. }));
}

#[test]
fn open_position_review_latches_daily_loss_without_blocking_a_risk_close() {
    let mut runtime = runtime();
    let capital = Decimal::from(1000);
    let review_at = MIDNIGHT + ENTRY_INTERVAL;
    runtime
        .open_day(MIDNIGHT, capital, Decimal::ZERO, capital)
        .unwrap();
    runtime
        .mark_funding_complete_through(Timestamp(review_at as u64))
        .unwrap();
    let (signal, quote) = entry_observations(MIDNIGHT);
    assert!(runtime
        .review_entry(&signal, &quote, MIDNIGHT, None, capital, false, false)
        .unwrap()
        .approved_trade_budget
        .is_some());
    runtime
        .append_event(journal_event(&signal.id, MIDNIGHT))
        .unwrap();
    let observations = OpenRiskObservations {
        event_id: "book-update".into(),
        trigger: RiskTrigger::Book,
        now_ms: review_at,
        quote_as_of_ms: review_at,
        protection_as_of_ms: review_at,
        mark_price: Decimal::from(75),
        executable_close_price: Decimal::from(75),
        stop_trigger: Decimal::from(90),
        stop_covered_quantity: Decimal::ONE,
        next_funding_debit_per_unit: Decimal::ZERO,
        action_pending: false,
    };
    let stale = OpenRiskObservations {
        quote_as_of_ms: review_at - 3_001,
        ..observations.clone()
    };
    assert!(matches!(
        runtime.review_open_position(&stale).unwrap(),
        PositionRiskDecision::Reconcile { .. }
    ));
    assert!(!runtime.day().unwrap().daily_loss_latched());

    let decision = runtime.review_open_position(&observations).unwrap();
    assert!(matches!(decision, PositionRiskDecision::Close { .. }));
    assert!(runtime.day().unwrap().daily_loss_latched());
}

#[test]
fn open_position_without_size_precision_reconciles_instead_of_guessing_five() {
    let mut runtime = runtime();
    let capital = Decimal::from(1000);
    let review_at = MIDNIGHT + ENTRY_INTERVAL;
    runtime
        .open_day(MIDNIGHT, capital, Decimal::ZERO, capital)
        .unwrap();
    runtime
        .mark_funding_complete_through(Timestamp(review_at as u64))
        .unwrap();
    let (signal, quote) = entry_observations(MIDNIGHT);
    assert!(runtime
        .review_entry(&signal, &quote, MIDNIGHT, None, capital, false, false)
        .unwrap()
        .approved_trade_budget
        .is_some());
    let mut legacy = journal_event(&signal.id, MIDNIGHT);
    legacy.position.as_mut().unwrap().size_decimals = None;
    runtime.append_event(legacy).unwrap();
    let observations = OpenRiskObservations {
        event_id: "legacy-book".into(),
        trigger: RiskTrigger::Book,
        now_ms: review_at,
        quote_as_of_ms: review_at,
        protection_as_of_ms: review_at,
        mark_price: Decimal::from(100),
        executable_close_price: Decimal::from(100),
        stop_trigger: Decimal::from(90),
        stop_covered_quantity: Decimal::ONE,
        next_funding_debit_per_unit: Decimal::ZERO,
        action_pending: false,
    };
    assert_eq!(
        runtime.review_open_position(&observations).unwrap(),
        PositionRiskDecision::Reconcile {
            reason: "size_precision_unverified"
        }
    );
}

#[test]
fn funding_at_utc_midnight_belongs_to_the_new_day() {
    let mut runtime = runtime();
    let opened_at = MIDNIGHT - ENTRY_INTERVAL;
    runtime
        .append_event(journal_event("overnight", opened_at))
        .unwrap();
    runtime
        .record_funding(
            "midnight-hour",
            "overnight",
            Timestamp(MIDNIGHT as u64),
            Decimal::from(2),
        )
        .unwrap();
    runtime
        .mark_funding_complete_through(Timestamp((MIDNIGHT + 1) as u64))
        .unwrap();
    let before = runtime
        .accounting_before(MIDNIGHT, Some(Decimal::from(100)))
        .unwrap();
    let after = runtime
        .accounting(MIDNIGHT, Some(Decimal::from(100)))
        .unwrap();
    assert_eq!(before.equity, Decimal::from(1000));
    assert_eq!(after.equity, Decimal::from(998));
    let day = RiskDay::open(
        MIDNIGHT,
        before.settled_balance,
        before.unrealized_price_pnl,
        Decimal::from(1000),
    )
    .unwrap();
    assert_eq!(day.operating_capital(), Decimal::from(1000));
}

#[tokio::test]
#[ignore = "requires local MongoDB (set MONGODB_URI, e.g. mongodb://127.0.0.1:27017/roboperp_risk_test)"]
async fn mongodb_risk_store_persists_state_lease_and_readiness() {
    use telemetry::{
        bot_description, BotLogEntry, ExecutionMode, LogLevel, MongoStore, Network,
        OperationContext,
    };
    let uri = std::env::var("MONGODB_URI")
        .unwrap_or_else(|_| "mongodb://127.0.0.1:27017/roboperp_risk_test".to_string());
    let store = MongoStore::connect(&uri).await.unwrap();
    let suffix = format!("{}-{}", std::process::id(), NOW);
    let bot = format!("risk-test-{suffix}");
    let now = NOW;
    let mut rt = RiskRuntime::new(
        &bot,
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        Decimal::from(1000),
        PerpetualRisk::CONTRACT.id,
    )
    .unwrap();
    rt.open_day(
        now - 3_600_000,
        Decimal::from(1000),
        Decimal::ZERO,
        Decimal::from(1000),
    )
    .unwrap();
    rt.mark_funding_complete_through(Timestamp(now as u64))
        .unwrap();
    rt.save_to_mongo(&store, now).await.unwrap();
    let restored = RiskRuntime::load_from_mongo(
        &bot,
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        Decimal::from(1000),
        PerpetualRisk::CONTRACT.id,
        &store,
    )
    .await
    .unwrap()
    .expect("persisted risk state");
    assert_eq!(restored.persisted_state(), rt.persisted_state());

    let lease_id = format!("{bot}:testnet:BTC:paper");
    let first = store
        .acquire_lease(&lease_id, "owner-a", 60_000, now)
        .await
        .unwrap();
    assert_eq!(first.epoch, 1);
    assert!(store
        .acquire_lease(&lease_id, "owner-b", 60_000, now + 1_000)
        .await
        .is_err());
    assert!(store
        .renew_lease(&lease_id, "owner-a", first.epoch, 60_000, now + 2_000)
        .await
        .unwrap());
    assert!(!store
        .renew_lease(&lease_id, "owner-a", first.epoch + 1, 60_000, now + 2_000)
        .await
        .unwrap());
    store
        .release_lease(&lease_id, "owner-a", first.epoch, now + 3_000)
        .await
        .unwrap();

    let description = serde_json::to_value(bot_description(
        Network::Testnet,
        OperationContext::Perpetual,
        "BTC",
        ExecutionMode::Paper,
    ))
    .unwrap();
    let safety = serde_json::json!({
        "state": "READY_FOR_ENTRIES",
        "entriesAllowed": true,
        "asOf": now,
        "exposure": {"status": "FLAT", "venueSize": 0, "journalSize": 0,
            "protection": {"stop": false, "target": false}, "detail": "flat"},
    });
    store
        .publish_bot_state(&bot, "testnet", "paper", "BTC", &description, &safety, now)
        .await
        .unwrap();
    store
        .publish_connection_health(&bot, &serde_json::json!({"reconnects": 0}), now)
        .await
        .unwrap();
    store
        .append_bot_event(&BotLogEntry {
            bot_name: bot.clone(),
            network: Network::Testnet,
            mode: ExecutionMode::Paper,
            timestamp: now as u64,
            level: LogLevel::Info,
            event: "risk_runtime_persisted".into(),
            payload: serde_json::json!({"scope": rt.scope_id()}),
        })
        .await
        .unwrap();

    // Fenced risk-state compare-and-swap rejects stale revisions/owners and
    // isolates account-scoped state.
    let mut scoped = RiskRuntime::new_with_account(
        &bot,
        "account-x",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        Decimal::from(1000),
        PerpetualRisk::CONTRACT.id,
    )
    .unwrap();
    scoped
        .open_day(
            now - 3_600_000,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        )
        .unwrap();
    assert_eq!(
        scoped
            .save_to_mongo_fenced(&store, "owner-a", 2, now)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        scoped
            .save_to_mongo_fenced(&store, "owner-a", 2, now + 1)
            .await
            .unwrap(),
        2
    );
    let value = serde_json::to_value(scoped.persisted_state()).unwrap();
    assert!(store
        .save_risk_state_fenced(
            &format!("wrong-scope-{suffix}"),
            &value,
            0,
            1,
            "owner-a",
            2,
            now,
        )
        .await
        .is_ok());
    assert!(store
        .save_risk_state_fenced(
            &format!("{bot}:testnet:BTC:paper:account-x"),
            &value,
            1,
            2,
            "owner-a",
            2,
            now
        )
        .await
        .is_err());
    assert!(store
        .save_risk_state_fenced(
            &format!("{bot}:testnet:BTC:paper:account-x"),
            &value,
            2,
            3,
            "owner-b",
            2,
            now
        )
        .await
        .is_err());
    assert!(store
        .save_risk_state_fenced(
            &format!("{bot}:testnet:BTC:paper:account-x"),
            &value,
            2,
            3,
            "owner-a",
            3,
            now
        )
        .await
        .is_err());
    let restored_scoped = RiskRuntime::load_from_mongo_with_account(
        &bot,
        "account-x",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        Decimal::from(1000),
        PerpetualRisk::CONTRACT.id,
        &store,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(restored_scoped.persisted_state(), scoped.persisted_state());

    // Account-wide reservation transaction, retries, release and limits.
    use mock_exchange::MockExchange;
    use risk_engine::{AccountRiskLimits, PortfolioDecision};
    use roboperp_bot::account_guard::{
        release_reservation, reserve_account_risk, AccountGuardRequest, AccountGuardScope,
    };
    async fn no_transfers(_: i64, _: i64) -> Result<Decimal, exchange_port::ExchangeError> {
        Ok(Decimal::ZERO)
    }
    let client = MockExchange::default();
    let mock_now = 1_700_000_000_000_i64;
    let guard_account = format!("acct-guard-{suffix}");
    let guard_scope = AccountGuardScope {
        bot_name: &bot,
        venue: "hyperliquid",
        network: "testnet",
        account: &guard_account,
        scope_id: "guard-scope",
    };
    let limits = AccountRiskLimits {
        max_notional_usd: 1000.0,
        max_margin_utilization: 1.0,
        max_open_positions: 4,
        max_daily_loss_pct: 0.0,
    };
    let request = |id: &'static str, notional: f64| AccountGuardRequest {
        audit: None,
        scope: AccountGuardScope {
            bot_name: &bot,
            venue: guard_scope.venue,
            network: guard_scope.network,
            account: guard_scope.account,
            scope_id: guard_scope.scope_id,
        },
        reservation_id: id,
        notional_usd: notional,
        margin_usd: notional / 10.0,
        limits,
        daily_start_equity_usd: None,
        daily_net_transfers_usd: 0.0,
        now_ms: mock_now,
        max_snapshot_age_ms: 3_000,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        reservation_ttl_ms: 60_000,
        lock_ttl_ms: 5_000,
    };
    let first = reserve_account_risk(&store, &client, &request("r1", 900.0), no_transfers)
        .await
        .unwrap();
    assert_eq!(first.decision, PortfolioDecision::Allowed);
    assert!(first.reservation_installed);
    let retry = reserve_account_risk(&store, &client, &request("r1", 900.0), no_transfers)
        .await
        .unwrap();
    assert_eq!(retry.decision, PortfolioDecision::Allowed);
    assert!(!retry.reservation_installed);
    let stale_retry = AccountGuardRequest {
        now_ms: mock_now + 10_000,
        ..request("r1", 900.0)
    };
    assert_eq!(
        reserve_account_risk(&store, &client, &stale_retry, no_transfers)
            .await
            .unwrap()
            .decision,
        PortfolioDecision::Blocked {
            reason: "account_snapshot_stale"
        }
    );
    let blocked = reserve_account_risk(&store, &client, &request("r2", 200.0), no_transfers)
        .await
        .unwrap();
    assert_eq!(
        blocked.decision,
        PortfolioDecision::Blocked {
            reason: "account_notional_limit"
        }
    );
    assert!(!blocked.reservation_installed);
    assert!(release_reservation(&store, &guard_scope, "r1", mock_now)
        .await
        .unwrap());
    assert!(!release_reservation(&store, &guard_scope, "r1", mock_now)
        .await
        .unwrap());
    let allowed = reserve_account_risk(&store, &client, &request("r2", 200.0), no_transfers)
        .await
        .unwrap();
    assert_eq!(allowed.decision, PortfolioDecision::Allowed);
    assert!(release_reservation(&store, &guard_scope, "r2", mock_now)
        .await
        .unwrap());

    // Both bots can fit individually. Their combined exposure exceeds the
    // account limit even when their account identifiers differ in case.
    let upper_case_account = guard_account.to_ascii_uppercase();
    let race_a = request("race-a", 700.0);
    let mut race_b = request("race-b", 700.0);
    race_b.scope.bot_name = "another-bot";
    race_b.scope.scope_id = "another-scope";
    race_b.scope.account = &upper_case_account;
    let (a, b) = tokio::join!(
        reserve_account_risk(&store, &client, &race_a, no_transfers),
        reserve_account_risk(&store, &client, &race_b, no_transfers),
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_ne!(a.reservation_installed, b.reservation_installed);
    let (winner, loser) = if a.reservation_installed {
        (&race_a, &race_b)
    } else {
        (&race_b, &race_a)
    };
    let refused = reserve_account_risk(&store, &client, loser, no_transfers)
        .await
        .unwrap();
    assert_eq!(
        refused.decision,
        PortfolioDecision::Blocked {
            reason: "account_notional_limit"
        }
    );
    assert!(
        release_reservation(&store, &winner.scope, winner.reservation_id, mock_now)
            .await
            .unwrap()
    );
    assert!(
        reserve_account_risk(&store, &client, winner, no_transfers)
            .await
            .unwrap()
            .reservation_installed
    );
    assert!(
        release_reservation(&store, &winner.scope, winner.reservation_id, mock_now)
            .await
            .unwrap()
    );

    // A holder that wakes after takeover cannot install a reservation or
    // unlock the current owner. This exercises the transactional write fence.
    let account_key = guard_scope.account_key();
    let expired = store
        .acquire_account_risk_lock(&account_key, 1, mock_now)
        .await
        .unwrap()
        .unwrap();
    let current = store
        .acquire_account_risk_lock(&account_key, 1_000, mock_now + 1)
        .await
        .unwrap()
        .unwrap();
    assert!(store
        .insert_account_reservation(
            &expired,
            "guard-scope",
            "old-owner",
            1.0,
            1.0,
            mock_now + 100,
            mock_now + 1
        )
        .await
        .is_err());
    store.release_account_risk_lock(&expired).await.unwrap();
    assert!(store
        .acquire_account_risk_lock(&account_key, 1_000, mock_now + 1)
        .await
        .unwrap()
        .is_none());
    store.release_account_risk_lock(&current).await.unwrap();

    let lease_id = format!("exchange-checkpoint-{suffix}");
    let first = store
        .acquire_lease(&lease_id, "first", 5, now)
        .await
        .unwrap();
    let original =
        serde_json::json!({"risk": {"dailyLossLatched": true}, "safety": {"pending": "reduce"}});
    assert_eq!(
        store
            .save_exchange_checkpoint(&lease_id, "first", first.epoch, 0, &original, now)
            .await
            .unwrap(),
        1
    );
    assert!(store
        .save_exchange_checkpoint(&lease_id, "first", first.epoch, 0, &original, now)
        .await
        .is_err());
    let second = store
        .acquire_lease(&lease_id, "second", 10, now + 5)
        .await
        .unwrap();
    let resumed = store
        .load_exchange_checkpoint(&lease_id, "second", second.epoch, now + 5)
        .await
        .unwrap();
    assert_eq!(resumed.revision, 1);
    assert_eq!(resumed.state.as_ref(), Some(&original));
    assert!(store
        .save_exchange_checkpoint(
            &lease_id,
            "first",
            first.epoch,
            resumed.revision,
            &original,
            now + 5
        )
        .await
        .is_err());
    assert!(!store
        .renew_lease(&lease_id, "first", first.epoch, 10, now + 5)
        .await
        .unwrap());
    assert_eq!(
        store
            .save_exchange_checkpoint(
                &lease_id,
                "second",
                second.epoch,
                resumed.revision,
                &original,
                now + 5
            )
            .await
            .unwrap(),
        2
    );

    // Both bots use the same immutable venue equity baseline for the day.
    let baseline_account = format!("baseline-{suffix}");
    let mut baseline = request("daily-open", 10.0);
    baseline.scope.account = &baseline_account;
    baseline.limits.max_daily_loss_pct = 0.05;
    let baseline_equity = client.account_snapshot().await.unwrap().account_value;
    assert!(
        reserve_account_risk(&store, &client, &baseline, no_transfers)
            .await
            .unwrap()
            .reservation_installed
    );
    client.set_equity(baseline_equity * Decimal::new(9, 1));
    baseline.reservation_id = "daily-later";
    baseline.scope.bot_name = "another-bot";
    assert_eq!(
        reserve_account_risk(&store, &client, &baseline, no_transfers)
            .await
            .unwrap()
            .decision,
        PortfolioDecision::Blocked {
            reason: "account_daily_loss_limit"
        }
    );

    // Venue transfers count only after the stored baseline observation: a
    // withdrawal recorded after it explains the equity drop, and the ledger is
    // queried from the baseline time, not from midnight.
    let window_account = format!("window-{suffix}");
    let mut window = request("window-open", 10.0);
    window.scope.account = &window_account;
    window.limits.max_daily_loss_pct = 0.05;
    client.set_equity(baseline_equity);
    client.set_now(Timestamp(mock_now as u64));
    assert!(
        reserve_account_risk(&store, &client, &window, no_transfers)
            .await
            .unwrap()
            .reservation_installed
    );
    let later = mock_now + 1_000;
    client.set_now(Timestamp(later as u64));
    client.set_equity(baseline_equity * Decimal::new(9, 1));
    window.reservation_id = "window-later";
    window.now_ms = later;
    let queried = std::sync::Mutex::new(None);
    let withdrawal = baseline_equity * Decimal::new(-1, 1);
    let decision = reserve_account_risk(&store, &client, &window, async |start, end| {
        *queried.lock().unwrap() = Some((start, end));
        Ok(withdrawal)
    })
    .await
    .unwrap()
    .decision;
    assert_eq!(decision, PortfolioDecision::Allowed);
    assert_eq!(*queried.lock().unwrap(), Some((mock_now + 1, later)));
    window.reservation_id = "window-unavailable";
    assert_eq!(
        reserve_account_risk(&store, &client, &window, async |_, _| {
            Err(exchange_port::ExchangeError::Transport {
                message: "ledger down".into(),
            })
        })
        .await
        .unwrap()
        .decision,
        PortfolioDecision::Blocked {
            reason: "account_transfers_unavailable"
        }
    );
    client.set_now(Timestamp(mock_now as u64));
    client.set_equity(baseline_equity);

    // Whole-settings concurrency guard and runtime publication preserving settings.
    let settings_bot = format!("settings-{suffix}");
    let original = serde_json::json!({"market": "BTC", "execution": {"mode": "paper"}});
    assert!(store
        .register_bot_settings(&settings_bot, &original, now)
        .await
        .unwrap());
    let mut replacement = original.clone();
    replacement["risk"] = serde_json::json!({"riskPerTrade": 0.01});
    assert!(store
        .update_bot_settings_guarded(&settings_bot, &original, &replacement, now + 1)
        .await
        .unwrap());
    assert!(!store
        .update_bot_settings_guarded(&settings_bot, &original, &replacement, now + 2)
        .await
        .unwrap());
    let runtime = serde_json::json!({"entriesAllowed":true,"connectionHealth":domain::model::ConnectionSnapshot{as_of_ms:now, reconnects:3,..Default::default()}});
    store
        .publish_runtime_state(&settings_bot, &runtime, now + 3)
        .await
        .unwrap();
    let router = roboperp_bot::controller_http::ControllerRouter::new(
        &settings_bot,
        replacement.clone(),
        None,
        None,
    )
    .with_description(
        Network::Testnet,
        OperationContext::Perpetual,
        "BTC",
        Some(&store),
    )
    .await;
    router.update_effective_state(runtime.clone());
    let (_, health) = router.handle("GET", "/health", None, now + 4).await;
    assert_eq!(health["connectionHealth"], runtime["connectionHealth"]);
    let document = store
        .load_bot_document(&settings_bot)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(document["connectionHealth"], health["connectionHealth"]);
    assert_eq!(document["description"], health["description"]);
    assert_eq!(document["description"], description);
    assert_eq!(document["capabilities"]["executionMode"], "paper");
    assert_eq!(document["network"], "testnet");
    assert_eq!(document["settings"], replacement);
    assert_eq!(
        document["settings"]["risk"]["riskPerTrade"],
        serde_json::json!(0.01)
    );
    assert_eq!(
        document["runtime"]["entriesAllowed"],
        serde_json::json!(true)
    );
}

#[test]
fn funding_history_reconciles_dedupes_and_rejects_conflicts_and_gaps() {
    let mut runtime = runtime();
    let base = NOW;
    runtime
        .open_day(
            base,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        )
        .unwrap();
    runtime
        .append_event(journal_event("overnight", base))
        .unwrap();
    let t1 = base + PROTECTION_INTERVAL;
    let t2 = base + 2 * PROTECTION_INTERVAL;
    let charges = [
        domain::model::FundingCharge {
            charge_time: Timestamp(t1 as u64),
            amount: Decimal::from(2),
        },
        domain::model::FundingCharge {
            charge_time: Timestamp(t2 as u64),
            amount: Decimal::from(3),
        },
    ];
    // A history window that starts after the verified watermark is a gap.
    runtime
        .mark_funding_complete_through(Timestamp(base as u64))
        .unwrap();
    assert!(runtime
        .reconcile_funding_history(&charges, Timestamp(t1 as u64), Timestamp(t2 as u64), t2)
        .is_err());
    assert_eq!(
        runtime
            .reconcile_funding_history(&charges, Timestamp(base as u64), Timestamp(t2 as u64), t2)
            .unwrap(),
        2
    );
    assert_eq!(runtime.persisted_state().funding.len(), 2);
    assert_eq!(
        runtime.persisted_state().funding[0].id,
        RiskRuntime::funding_payment_id(Timestamp(t1 as u64))
    );
    assert_eq!(runtime.persisted_state().funding[0].trade_id, "overnight");
    assert_eq!(
        runtime
            .reconcile_funding_history(&charges, Timestamp(base as u64), Timestamp(t2 as u64), t2)
            .unwrap(),
        0
    );
    let conflicting = [domain::model::FundingCharge {
        charge_time: Timestamp(t1 as u64),
        amount: Decimal::from(9),
    }];
    assert!(runtime
        .reconcile_funding_history(
            &conflicting,
            Timestamp(base as u64),
            Timestamp(t1 as u64),
            t2
        )
        .is_err());
    assert_eq!(runtime.persisted_state().funding.len(), 2);
}

#[test]
fn opening_snapshot_is_immutable_per_utc_day_and_late_open_cannot_replace_active_day() {
    let mut runtime = runtime();
    let day = MIDNIGHT;
    let opened = runtime
        .open_day(day, Decimal::from(1000), Decimal::ZERO, Decimal::from(1000))
        .unwrap();
    let next = MIDNIGHT + 86_400_000;
    let opened_next = runtime
        .open_day(next, Decimal::from(990), Decimal::ZERO, Decimal::from(1000))
        .unwrap();
    assert_ne!(opened.calendar_day_utc(), opened_next.calendar_day_utc());
    // Reopening a day with different figures returns the immutable snapshot.
    let reopened = runtime
        .open_day(day, Decimal::from(500), Decimal::ZERO, Decimal::from(500))
        .unwrap();
    assert_eq!(reopened, opened);
    // A late open for the older day cannot replace the active day.
    let late = runtime.open_day(
        day + 1_000,
        Decimal::from(500),
        Decimal::ZERO,
        Decimal::from(500),
    );
    assert!(late.is_err() || late.unwrap().calendar_day_utc() == opened.calendar_day_utc());
    assert_eq!(
        runtime.day().unwrap().calendar_day_utc(),
        opened_next.calendar_day_utc()
    );
    // Restoring under a different policy version fails closed.
    let wrong_policy = RiskRuntime::from_json(
        "paperbot",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        "perpetual-bot-risk/v2",
        &runtime.to_json().unwrap(),
    );
    assert!(wrong_policy.is_err());
}

// ---------------------------------------------------------------------------
// Event-driven paper runtime acceptance tests
// ---------------------------------------------------------------------------

const PAPER_BASE: i64 = NOW;
const PAPER_ENTRY_OPEN: i64 = PAPER_BASE;
const PAPER_ENTRY_CLOSE: i64 = PAPER_BASE + ENTRY_INTERVAL;

fn paper_runtime_config() -> PaperRuntimeConfig {
    PaperRuntimeConfig {
        bot_name: "paperbot".into(),
        account: "paper-account".into(),
        network: "testnet".into(),
        market: "BTC".into(),
        risk: RiskConfig {
            fee_bps: 0.0,
            slippage_bps: 0.0,
            stop_gap_bps: 0.0,
            thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
            max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
            risk_per_trade: 0.01,
            max_daily_loss: 0.02,
            leverage: 3.0,
            min_order_value_usd: 10.0,
            max_margin_utilization: 1.0,
            max_drawdown_pct: 0.0,
            max_spread_bps: 0.0,
            max_atr_pct: 0.0,
            max_daily_trades: 4,
            cooldown_candles: 2,
            max_account_notional_usd: 0.0,
            paper_capital_usd: 1000.0,
            market: "BTC".into(),
        },
        paper: PaperConfig {
            fee_bps: 0.0,
            slippage_bps: 0.0,
            exit_slippage_bps: 0.0,
            ..paper_config()
        },
        max_data_age_ms: 600_000,
        seed_capital: Decimal::from(1000),
        schedule: risk_engine::RiskSchedule {
            watchdog_interval_ms: 30_000,
            funding_lead_ms: 60_000,
        },
        entry_interval_ms: ENTRY_INTERVAL,
        strategy_exit: None,
    }
}

#[test]
fn paper_runtime_rejects_invalid_strategy_exit_on_start_and_restore() {
    let base = paper_runtime_config();
    let snapshot = PaperRuntime::new(base.clone()).unwrap().to_json().unwrap();
    let mut configured = base;
    configured.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 3,
        slow_period: 2,
        interval_ms: ENTRY_INTERVAL,
    });
    assert!(matches!(
        PaperRuntime::new(configured.clone()),
        Err(error) if error.contains("Invalid EMA crossover parameters")
    ));
    assert!(matches!(
        PaperRuntime::from_json(configured, &snapshot),
        Err(error) if error.contains("Invalid EMA crossover parameters")
    ));
}

fn paper_quote(bid: i64, ask: i64) -> MarketQuote {
    MarketQuote {
        bid: Decimal::from(bid),
        ask: Decimal::from(ask),
        bid_size: Decimal::from(10),
        ask_size: Decimal::from(10),
        bid_levels: None,
        ask_levels: None,
    }
}

fn paper_signal(open_time: i64, close_time: i64) -> RiskSignal {
    RiskSignal {
        id: format!("BTC:{open_time}:LONG"),
        market: "BTC".into(),
        direction: RiskDirection::Long,
        candle_open_time: open_time,
        candle_close_time: close_time,
        entry_interval_ms: ENTRY_INTERVAL,
        atr: None,
        stop_loss: StopLoss::Price(90.0),
        take_profit: None,
    }
}

async fn open_paper_trade(runtime: &PaperRuntime) -> PaperActionOutcome {
    runtime
        .feed_candle(
            "15m",
            Candle {
                open_time: PAPER_ENTRY_OPEN,
                close_time: PAPER_ENTRY_CLOSE,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
            },
            PAPER_ENTRY_CLOSE,
        )
        .unwrap();
    let signal = paper_signal(PAPER_ENTRY_OPEN, PAPER_ENTRY_CLOSE);
    let result = runtime
        .on_signal(
            "entry-1",
            &signal,
            &paper_quote(99, 100),
            PAPER_ENTRY_CLOSE,
            None,
        )
        .await
        .unwrap();
    result.outcome
}

fn feed_strategy_exit_warmup(runtime: &PaperRuntime) {
    for index in 0..2 {
        let open = PAPER_ENTRY_CLOSE - (2 - index) * PROTECTION_INTERVAL;
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: open + PROTECTION_INTERVAL,
                    open: 100.0,
                    high: 101.0,
                    low: 99.0,
                    close: 100.0,
                },
                open + PROTECTION_INTERVAL,
            )
            .unwrap();
    }
}

#[tokio::test]
async fn hostile_paper_signal_extreme_candle_times_return_errors() {
    let runtime = PaperRuntime::new(paper_runtime_config()).unwrap();
    for (open, close) in [(i64::MIN, i64::MAX), (i64::MIN, 0)] {
        let mut signal = paper_signal(PAPER_ENTRY_OPEN, PAPER_ENTRY_CLOSE);
        signal.candle_open_time = open;
        signal.candle_close_time = close;
        assert!(runtime
            .on_signal("hostile", &signal, &paper_quote(99, 100), i64::MAX, None)
            .await
            .is_err());
    }
}

#[tokio::test]
async fn configured_strategy_exit_blocks_entries_until_its_history_is_ready() {
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config).unwrap();
    assert!(matches!(open_paper_trade(&runtime).await,
        PaperActionOutcome::Blocked { reason } if reason == "strategy_exit_warmup"));
    assert!(runtime.position().is_none());
    feed_strategy_exit_warmup(&runtime);
    let result = runtime
        .on_signal(
            "entry-after-warmup",
            &paper_signal(PAPER_ENTRY_OPEN, PAPER_ENTRY_CLOSE),
            &paper_quote(99, 100),
            PAPER_ENTRY_CLOSE,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        result.outcome,
        PaperActionOutcome::EntryFilled { .. }
    ));
}

#[tokio::test]
async fn paper_strategy_exit_is_journaled_and_deduplicated_after_restart() {
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    feed_strategy_exit_warmup(&runtime);
    assert!(matches!(
        open_paper_trade(&runtime).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    runtime.set_entries_paused(true, Some("manual"));
    for (index, price) in [95.0, 100.0, 94.0].into_iter().enumerate() {
        let open = PAPER_ENTRY_CLOSE + index as i64 * PROTECTION_INTERVAL;
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: open + PROTECTION_INTERVAL,
                    open: price,
                    high: price + 1.0,
                    low: price - 1.0,
                    close: price,
                },
                open + PROTECTION_INTERVAL,
            )
            .unwrap();
    }
    let at = PAPER_ENTRY_CLOSE + 3 * PROTECTION_INTERVAL;
    let quote = paper_quote(94, 95);
    let action = runtime
        .on_book("strategy-exit", &quote, at, None)
        .await
        .unwrap();
    let PaperActionOutcome::StrategyClose {
        ref fill,
        ref journal_event_id,
    } = action.outcome
    else {
        panic!("expected strategy close, got {:?}", action.outcome);
    };
    let journal = runtime.journal_events();
    let event = journal
        .iter()
        .find(|event| &event.event_id == journal_event_id)
        .unwrap();
    assert_eq!(event.reason, ExitReason::Strategy);
    assert_eq!(event.price, fill.price);
    assert_eq!(event.quantity, fill.quantity);
    assert!(event.trigger_candle.is_none());
    assert_eq!(
        event.exit_evidence.as_ref().unwrap().strategy_candle_close,
        Some(Timestamp(at as u64))
    );
    assert!(runtime.position().is_none());
    let restored = PaperRuntime::from_json(config, &runtime.to_json().unwrap()).unwrap();
    assert_eq!(
        restored
            .on_book("strategy-exit", &quote, at, None)
            .await
            .unwrap(),
        action
    );
    assert_eq!(restored.journal_events(), journal);
}

#[tokio::test]
async fn strategy_exit_waits_for_a_book_observed_after_the_decision_data() {
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config).unwrap();
    feed_strategy_exit_warmup(&runtime);
    assert!(matches!(
        open_paper_trade(&runtime).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    for (index, price) in [95.0, 100.0, 94.0].into_iter().enumerate() {
        let open = PAPER_ENTRY_CLOSE + index as i64 * PROTECTION_INTERVAL;
        let close = open + PROTECTION_INTERVAL;
        let received = if index == 2 { close + 1_000 } else { close };
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: close,
                    open: price,
                    high: price + 1.0,
                    low: price - 1.0,
                    close: price,
                },
                received,
            )
            .unwrap();
    }
    let close = PAPER_ENTRY_CLOSE + 3 * PROTECTION_INTERVAL;
    let stale = runtime
        .on_book("older-book", &paper_quote(94, 95), close, None)
        .await
        .unwrap();
    assert!(matches!(stale.outcome, PaperActionOutcome::Hold));
    assert!(runtime.position().is_some());
    let fresh = runtime
        .on_book("fresh-book", &paper_quote(94, 95), close + 1_000, None)
        .await
        .unwrap();
    assert!(matches!(
        fresh.outcome,
        PaperActionOutcome::StrategyClose { .. }
    ));
}

#[tokio::test]
async fn partial_paper_strategy_exit_resumes_from_journal_after_restart() {
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    feed_strategy_exit_warmup(&runtime);
    assert!(matches!(
        open_paper_trade(&runtime).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    for (index, price) in [95.0, 100.0, 94.0].into_iter().enumerate() {
        let open = PAPER_ENTRY_CLOSE + index as i64 * PROTECTION_INTERVAL;
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: open + PROTECTION_INTERVAL,
                    open: price,
                    high: price + 1.0,
                    low: price - 1.0,
                    close: price,
                },
                open + PROTECTION_INTERVAL,
            )
            .unwrap();
    }
    let at = PAPER_ENTRY_CLOSE + 3 * PROTECTION_INTERVAL;
    let mut thin_quote = paper_quote(94, 95);
    thin_quote.bid_size = Decimal::new(4, 1);
    let first = runtime
        .on_book("strategy-partial", &thin_quote, at, None)
        .await
        .unwrap();
    let PaperActionOutcome::StrategyReduce {
        residual_quantity,
        ref fill,
        ..
    } = first.outcome
    else {
        panic!("expected partial strategy exit, got {:?}", first.outcome);
    };
    assert_eq!(fill.quantity + residual_quantity, Decimal::ONE);
    let snapshot = runtime.to_json().unwrap();
    let mut corrupted: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
    corrupted["pending_strategy_exit"]["last_fill"]["fee"] = serde_json::json!("99");
    assert!(PaperRuntime::from_json(config.clone(), &corrupted.to_string()).is_err());
    let restored = PaperRuntime::from_json(config, &snapshot).unwrap();
    assert_eq!(
        restored
            .on_book("strategy-partial", &thin_quote, at, None)
            .await
            .unwrap(),
        first
    );
    let closed = restored
        .on_book("strategy-resume", &paper_quote(94, 95), at + 1, None)
        .await
        .unwrap();
    assert!(
        matches!(closed.outcome, PaperActionOutcome::StrategyClose { .. }),
        "{:?}",
        closed.outcome
    );
    assert!(restored.position().is_none());
    assert_eq!(
        restored
            .journal_events()
            .iter()
            .filter(|event| event.reason == ExitReason::Strategy)
            .count(),
        2
    );
}

#[tokio::test]
async fn protective_stop_precedes_a_pending_paper_strategy_exit_after_restart() {
    let mut config = paper_runtime_config();
    config.strategy_exit = Some(roboperp_bot::paper_runtime::PaperStrategyExitConfig {
        fast_period: 1,
        slow_period: 2,
        interval_ms: PROTECTION_INTERVAL,
    });
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    feed_strategy_exit_warmup(&runtime);
    assert!(matches!(
        open_paper_trade(&runtime).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    for (index, price) in [95.0, 100.0, 94.0].into_iter().enumerate() {
        let open = PAPER_ENTRY_CLOSE + index as i64 * PROTECTION_INTERVAL;
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: open,
                    close_time: open + PROTECTION_INTERVAL,
                    open: price,
                    high: price + 1.0,
                    low: price - 1.0,
                    close: price,
                },
                open + PROTECTION_INTERVAL,
            )
            .unwrap();
    }
    let at = PAPER_ENTRY_CLOSE + 3 * PROTECTION_INTERVAL;
    let mut thin_quote = paper_quote(94, 95);
    thin_quote.bid_size = Decimal::new(4, 1);
    assert!(matches!(
        runtime
            .on_book("strategy-partial", &thin_quote, at, None)
            .await
            .unwrap()
            .outcome,
        PaperActionOutcome::StrategyReduce { .. }
    ));
    let restored = PaperRuntime::from_json(config.clone(), &runtime.to_json().unwrap()).unwrap();
    let stop_at = at + PROTECTION_INTERVAL;
    restored
        .feed_candle(
            "5m",
            Candle {
                open_time: at,
                close_time: stop_at,
                open: 94.0,
                high: 95.0,
                low: 89.0,
                close: 90.0,
            },
            stop_at,
        )
        .unwrap();
    let stopped = restored
        .on_book("stop-first", &paper_quote(89, 90), stop_at, None)
        .await
        .unwrap();
    assert!(
        matches!(
            stopped.outcome,
            PaperActionOutcome::ProtectiveSettled { .. }
        ),
        "{:?}",
        stopped.outcome
    );
    assert!(restored.position().is_none());
    assert_eq!(
        restored.journal_events().last().unwrap().reason,
        ExitReason::Stop
    );
    assert!(PaperRuntime::from_json(config, &restored.to_json().unwrap()).is_ok());
}

#[tokio::test]
async fn paper_funding_payment_reduces_risk_and_dedupes_after_restart() {
    let config = paper_runtime_config();
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    let PaperActionOutcome::EntryFilled { fill, .. } = open_paper_trade(&runtime).await else {
        panic!("expected paper entry fill");
    };
    assert_eq!(fill.price, Decimal::from(100));
    assert_eq!(fill.fee, Decimal::ZERO);
    assert_eq!(runtime.position().unwrap().quantity, Decimal::ONE);

    let funding_at = PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL;
    runtime
        .feed_candle(
            "5m",
            Candle {
                open_time: PAPER_ENTRY_CLOSE,
                close_time: funding_at,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
            },
            funding_at,
        )
        .unwrap();
    runtime
        .feed_funding_entry(FundingRateEntry {
            time: funding_at,
            rate: Decimal::new(5, 2),
        })
        .unwrap();
    let result = runtime
        .on_funding_settled("funding-1", funding_at, None)
        .await
        .unwrap();
    let PaperActionOutcome::RiskReduce {
        ref fill,
        ref journal_event_id,
        residual_quantity,
        ..
    } = result.outcome
    else {
        panic!(
            "expected journaled paper reduction, got {:?}",
            result.outcome
        );
    };
    assert_eq!(fill.reason, "RISK");
    assert_eq!(fill.price_source, "venue_fill");
    assert!(residual_quantity > Decimal::ZERO);
    assert!(residual_quantity < Decimal::ONE);
    let events = runtime.journal_events();
    let risk_event = events
        .iter()
        .find(|event| event.event_id == *journal_event_id)
        .expect("risk journal event");
    assert_eq!(risk_event.reason, ExitReason::Risk);
    assert_eq!(risk_event.price, fill.price);
    assert_eq!(risk_event.quantity, fill.quantity);
    assert_eq!(risk_event.fee, fill.fee);
    assert_eq!(
        risk_event.exit_price_source,
        Some(journal::ExitPriceSource::VenueFill)
    );
    assert!(risk_event.trigger_candle.is_none());
    let evidence = risk_event.exit_evidence.as_ref().unwrap();
    assert_eq!(evidence.quote_source, domain::trace::QuoteSource::Book);
    assert_eq!(evidence.order_ids, vec![fill.order_id]);
    assert!(evidence.fill_ids.is_empty());
    assert_eq!(
        risk_event.quote_timestamp,
        Timestamp(PAPER_ENTRY_CLOSE as u64)
    );
    assert!(evidence.funding_complete_through >= risk_event.timestamp);
    // The durable settled payment was recorded once at its actual time.
    assert_eq!(runtime.persisted_risk().funding.len(), 1);

    let events_before = events.len();
    let fills_before = runtime.journal_events().len();
    let snapshot = runtime.to_json().unwrap();
    let restarted = PaperRuntime::from_json(config, &snapshot).unwrap();
    let duplicate = restarted
        .on_funding_settled("funding-1", funding_at, None)
        .await
        .unwrap();
    assert_eq!(duplicate, result);
    assert_eq!(restarted.journal_events().len(), events_before);
    assert_eq!(restarted.journal_events().len(), fills_before);
}

#[tokio::test]
async fn paper_waits_for_late_funding_after_a_book_review_and_restart() {
    let config = paper_runtime_config();
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    assert!(matches!(
        open_paper_trade(&runtime).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    let settlement = PAPER_BASE + 3_600_000;
    for close in ((PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL)..=settlement)
        .step_by(PROTECTION_INTERVAL as usize)
    {
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: close - PROTECTION_INTERVAL,
                    close_time: close,
                    open: 100.0,
                    high: 101.0,
                    low: 99.0,
                    close: 100.0,
                },
                close,
            )
            .unwrap();
    }
    let settlement_reported_at = settlement + 26;
    let book_time = settlement + 40;
    let book = runtime
        .on_book("book", &paper_quote(99, 100), book_time, None)
        .await
        .unwrap();
    assert!(matches!(book.outcome, PaperActionOutcome::Reconcile { .. }));
    assert_eq!(
        runtime.persisted_risk().funding_complete_through,
        Timestamp((settlement - 1) as u64)
    );
    assert_eq!(
        runtime.next_wakeup(book_time).unwrap().trigger,
        RiskTrigger::FundingCheck
    );
    let first = runtime
        .on_funding_settled("funding", book_time, None)
        .await
        .unwrap();
    assert!(matches!(
        first.outcome,
        PaperActionOutcome::Reconcile { .. }
    ));

    let checkpoint = runtime.to_json().unwrap();
    let restored = PaperRuntime::from_json(config.clone(), &checkpoint).unwrap();
    assert_eq!(
        restored
            .missing_funding_hour(book_time + 3_600_000)
            .unwrap(),
        Some(settlement)
    );
    restored
        .feed_funding_entry(FundingRateEntry {
            time: settlement_reported_at,
            rate: Decimal::new(5, 2),
        })
        .unwrap();
    assert_eq!(restored.missing_funding_hour(book_time).unwrap(), None);
    let settled_time = book_time + 10;
    let result = restored
        .on_funding_settled("funding", settled_time, None)
        .await
        .unwrap();
    assert!(matches!(
        result.outcome,
        PaperActionOutcome::RiskReduce { .. }
    ));
    let persisted = restored.persisted_risk();
    assert_eq!(persisted.funding.len(), 1);
    assert_eq!(
        persisted.funding.first().unwrap().settled_at,
        Timestamp(settlement_reported_at as u64)
    );
    assert_eq!(
        restored
            .on_funding_settled("funding", settled_time, None)
            .await
            .unwrap(),
        result
    );
    assert_eq!(restored.journal_events().len(), persisted.events.len());

    // Older builds could save the received rate with an already advanced
    // watermark but without having applied the payment.
    let mut legacy: serde_json::Value = serde_json::from_str(&checkpoint).unwrap();
    legacy["risk"]["funding_complete_through"] = serde_json::json!(book_time);
    legacy["funding_rates"] = serde_json::json!([{"time": settlement_reported_at, "rate": "0.05"}]);
    let legacy = PaperRuntime::from_json(config, &legacy.to_string()).unwrap();
    let recovered = legacy
        .on_funding_settled("funding", settled_time, None)
        .await
        .unwrap();
    assert_eq!(recovered.outcome, result.outcome);
    assert_eq!(legacy.persisted_risk().funding, persisted.funding);
}

#[tokio::test]
async fn paper_keeps_a_protective_fill_when_funding_arrives_after_the_trade_closes() {
    let runtime = PaperRuntime::new(paper_runtime_config()).unwrap();
    assert!(matches!(
        open_paper_trade(&runtime).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    let settlement = PAPER_BASE + 3_600_000;
    let exit_at = settlement + PROTECTION_INTERVAL;
    let entry = runtime.position().unwrap();
    for close in
        ((PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL)..=exit_at).step_by(PROTECTION_INTERVAL as usize)
    {
        runtime
            .feed_candle(
                "5m",
                Candle {
                    open_time: close - PROTECTION_INTERVAL,
                    close_time: close,
                    open: 100.0,
                    high: 101.0,
                    low: if close == exit_at { 89.0 } else { 99.0 },
                    close: 100.0,
                },
                close,
            )
            .unwrap();
    }
    let stopped = runtime.on_protection_event("stop", exit_at).await.unwrap();
    assert!(matches!(
        stopped.outcome,
        PaperActionOutcome::ProtectiveSettled { .. }
    ));
    assert!(runtime.position().is_none());
    assert!(runtime.persisted_risk().funding.is_empty());
    let events = runtime.journal_events();
    let exit = events.last().unwrap();
    assert!(
        exit.exit_evidence
            .as_ref()
            .unwrap()
            .funding_complete_through
            < exit.timestamp
    );
    let documents = telemetry::AuditDocuments {
        risk_states: vec![
            serde_json::json!({"_id": runtime.scope_id(), "state": runtime.persisted_risk()}),
        ],
        ..Default::default()
    };
    let date = chrono::DateTime::from_timestamp_millis(PAPER_BASE)
        .unwrap()
        .date_naive();
    let audit = roboperp_bot::audit::build_input(
        &documents,
        "paperbot",
        Some("testnet"),
        Some("paper"),
        &date.to_string(),
        PAPER_BASE,
        exit_at + 1,
        exit_at + 1,
    )
    .unwrap();
    let recorded = audit
        .events
        .iter()
        .find(|event| event.event_id == exit.event_id)
        .unwrap();
    assert!(recorded.funding_unavailable);
    assert!(!recorded.candle_unavailable);
    assert_eq!(recorded.exit_evidence, exit.exit_evidence);
    assert_eq!(
        runtime.next_wakeup(exit_at).unwrap().trigger,
        RiskTrigger::FundingCheck
    );

    let rate = Decimal::new(5, 2);
    runtime
        .feed_funding_entry(FundingRateEntry {
            time: settlement,
            rate,
        })
        .unwrap();
    let resolved = runtime
        .on_funding_settled("funding-after-stop", exit_at + 1, None)
        .await
        .unwrap();
    assert!(matches!(resolved.outcome, PaperActionOutcome::NoPosition));
    let risk = runtime.persisted_risk();
    let [payment] = risk.funding.as_slice() else {
        panic!("expected one payment")
    };
    assert_eq!(payment.trade_id, entry.trade_id);
    assert_eq!(payment.amount, entry.quantity * Decimal::from(100) * rate);
}

#[tokio::test]
async fn paper_rollover_uses_capital_and_equity_from_the_same_cutoff() {
    let paper = PaperRuntime::new(paper_runtime_config()).unwrap();
    let opening = Decimal::from(1000);
    let new_allocation = Decimal::from(1200);
    let prior = MIDNIGHT - ENTRY_INTERVAL;
    paper
        .on_book("before", &paper_quote(99, 100), prior, None)
        .await
        .unwrap();
    paper
        .apply_capital_change(
            Timestamp(MIDNIGHT as u64),
            new_allocation,
            MIDNIGHT,
            MIDNIGHT,
            new_allocation,
            5_000,
        )
        .unwrap();
    paper
        .on_book("rollover", &paper_quote(99, 100), MIDNIGHT, None)
        .await
        .unwrap();
    let config = paper_runtime_config();
    let restored = RiskRuntime::restore(
        &config.bot_name,
        &config.network,
        &config.market,
        Mode::Paper,
        config.risk,
        config.max_data_age_ms,
        PerpetualRisk::CONTRACT.id,
        paper.persisted_risk(),
    )
    .unwrap();
    let accounting = restored.accounting(MIDNIGHT, None).unwrap();
    assert_eq!(restored.day().unwrap().allocation_ceiling(), opening);
    assert_eq!(accounting.equity, new_allocation);
    assert_eq!(
        restored.daily_pnl(MIDNIGHT, accounting.equity).unwrap(),
        Decimal::ZERO
    );
}

#[tokio::test]
async fn paper_book_event_between_protection_boundaries_can_close_risk() {
    let runtime = PaperRuntime::new(paper_runtime_config()).unwrap();
    open_paper_trade(&runtime).await;
    let decision_time = PAPER_ENTRY_CLOSE + 60_000;
    assert_eq!(decision_time % PROTECTION_INTERVAL, 60_000);
    let result = runtime
        .on_book("book-between", &paper_quote(80, 81), decision_time, None)
        .await
        .unwrap();
    let PaperActionOutcome::RiskClose {
        ref fill,
        ref journal_event_id,
        ..
    } = result.outcome
    else {
        panic!("expected book risk close, got {:?}", result.outcome);
    };
    assert_eq!(fill.reason, "RISK");
    assert!(runtime.position().is_none());
    let events = runtime.journal_events();
    let close = events
        .iter()
        .find(|event| event.event_id == *journal_event_id)
        .expect("close event");
    assert_eq!(close.event_type, EventType::Close);
    assert_eq!(close.reason, ExitReason::Risk);
    assert_eq!(close.timestamp, Timestamp(decision_time as u64));
    assert_eq!(close.quantity, Decimal::ONE);
}

#[tokio::test]
async fn paper_protective_fill_at_decision_time_journals_ohlc_evidence() {
    let runtime = PaperRuntime::new(paper_runtime_config()).unwrap();
    open_paper_trade(&runtime).await;
    let decision_time = PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL;
    runtime
        .feed_candle(
            "5m",
            Candle {
                open_time: PAPER_ENTRY_CLOSE,
                close_time: decision_time,
                open: 99.0,
                high: 101.0,
                low: 89.0,
                close: 95.0,
            },
            decision_time,
        )
        .unwrap();
    let result = runtime
        .on_book("stop-event", &paper_quote(99, 100), decision_time, None)
        .await
        .unwrap();
    let PaperActionOutcome::ProtectiveSettled {
        ref fill,
        ref journal_event_id,
        residual_quantity,
    } = result.outcome
    else {
        panic!("expected protective fill, got {:?}", result.outcome);
    };
    assert_eq!(residual_quantity, Decimal::ZERO);
    assert_eq!(fill.reason, "STOP");
    assert_eq!(fill.price_source, "trade_ohlc");
    let candle = fill
        .trigger_candle
        .as_ref()
        .expect("trigger candle evidence");
    assert_eq!(candle.close_time.0 as i64, decision_time);
    let events = runtime.journal_events();
    let close = events
        .iter()
        .find(|event| event.event_id == *journal_event_id)
        .expect("protective close");
    assert_eq!(close.reason, ExitReason::Stop);
    assert_eq!(
        close.exit_price_source,
        Some(journal::ExitPriceSource::TradeOhlc)
    );
    assert!(close.trigger_candle.is_some());
    let evidence = close.exit_evidence.as_ref().unwrap();
    assert!(evidence.candle_available);
    assert_eq!(evidence.client_order_id, fill.client_order_id);
    assert_eq!(evidence.order_ids, vec![fill.order_id]);
    assert_eq!(evidence.fill_ids.len(), 1);
    assert!(journal_event_id.ends_with(&format!(":{}", evidence.fill_ids[0])));
    let saved: serde_json::Value = serde_json::from_str(&runtime.to_json().unwrap()).unwrap();
    assert_eq!(saved["entry_intents"][&close.trade_id]["state"], "closed");
    assert!(runtime.position().is_none());
}

#[tokio::test]
async fn paper_partial_protective_fill_journals_reduce_with_ohlc_evidence() {
    let mut config = paper_runtime_config();
    config.paper.partial_exit_ratio = 0.5;
    let runtime = PaperRuntime::new(config).unwrap();
    open_paper_trade(&runtime).await;
    let opened = runtime.position().expect("open paper trade").quantity;
    let decision_time = PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL;
    runtime
        .feed_candle(
            "5m",
            Candle {
                open_time: PAPER_ENTRY_CLOSE,
                close_time: decision_time,
                open: 99.0,
                high: 101.0,
                low: 89.0,
                close: 95.0,
            },
            decision_time,
        )
        .unwrap();
    let result = runtime
        .on_book("partial-stop", &paper_quote(99, 100), decision_time, None)
        .await
        .unwrap();
    let PaperActionOutcome::ProtectionFill {
        ref journal_event_id,
        residual_quantity,
        ..
    } = result.outcome
    else {
        panic!("expected partial protective fill, got {:?}", result.outcome);
    };
    assert!(residual_quantity > Decimal::ZERO && residual_quantity < opened);
    let events = runtime.journal_events();
    let reduce = events
        .iter()
        .find(|event| event.event_id == *journal_event_id)
        .expect("protective reduce");
    assert_eq!(reduce.event_type, EventType::Reduce);
    assert_eq!(
        reduce.exit_price_source,
        Some(journal::ExitPriceSource::TradeOhlc)
    );
    let candle = reduce
        .trigger_candle
        .as_ref()
        .expect("trigger candle evidence");
    assert_eq!(candle.close_time.0 as i64, decision_time);
    assert_eq!(candle.close_time.0, reduce.timestamp.0);
    assert_eq!(
        runtime.position().map(|position| position.quantity),
        Some(residual_quantity)
    );
}

#[tokio::test]
async fn paper_pause_blocks_entries_but_not_protection() {
    let runtime = PaperRuntime::new(paper_runtime_config()).unwrap();
    open_paper_trade(&runtime).await;
    runtime.set_entries_paused(true, Some("operator"));
    assert!(runtime.entries_paused());
    let next_open = PAPER_ENTRY_CLOSE;
    let next_close = next_open + ENTRY_INTERVAL;
    runtime
        .feed_candle(
            "15m",
            Candle {
                open_time: next_open,
                close_time: next_close,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
            },
            next_close,
        )
        .unwrap();
    let blocked = runtime
        .on_signal(
            "entry-2",
            &paper_signal(next_open, next_close),
            &paper_quote(99, 100),
            next_close,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        blocked.outcome,
        PaperActionOutcome::Blocked { ref reason } if reason == "entries_paused"
    ));
    // The existing position's protection still runs while paused.
    let stop_time = next_close + PROTECTION_INTERVAL;
    runtime
        .feed_candle(
            "5m",
            Candle {
                open_time: next_close,
                close_time: stop_time,
                open: 99.0,
                high: 101.0,
                low: 88.0,
                close: 95.0,
            },
            stop_time,
        )
        .unwrap();
    let result = runtime
        .on_book("paused-stop", &paper_quote(99, 100), stop_time, None)
        .await
        .unwrap();
    assert!(matches!(
        result.outcome,
        PaperActionOutcome::ProtectiveSettled { .. }
    ));
    assert!(runtime.position().is_none());
}

#[tokio::test]
async fn paper_intent_links_the_authoritative_fee_to_the_open_across_restart() {
    let mut config = paper_runtime_config();
    config.paper.fee_bps = 4.5;
    config.risk.fee_bps = config.paper.fee_bps;
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    let PaperActionOutcome::EntryFilled { trade_id, fill, .. } = open_paper_trade(&runtime).await
    else {
        panic!("expected paper fill");
    };
    assert!(fill.fee > Decimal::ZERO);
    let restored = PaperRuntime::from_json(config.clone(), &runtime.to_json().unwrap()).unwrap();
    let events = restored.journal_events();
    let open = events.first().unwrap();
    let mut saved: serde_json::Value = serde_json::from_str(&restored.to_json().unwrap()).unwrap();
    let intent: safety::EntryIntent =
        serde_json::from_value(saved["entry_intents"][&trade_id].clone()).unwrap();
    assert_eq!(intent.journal_event_id.as_ref(), Some(&open.event_id));
    assert_eq!(intent.exchange_order_id, Some(fill.order_id));
    assert_eq!(intent.filled_price, Some(open.price));
    assert_eq!(intent.filled_quantity, Some(open.quantity));
    assert_eq!(intent.filled_fee, Some(open.fee));
    assert_eq!(open.fee, fill.fee);
    assert_eq!(intent.state, safety::IntentState::Protected);

    saved["entry_intents"][&trade_id]["filled_fee"] = serde_json::json!("0");
    assert!(PaperRuntime::from_json(config.clone(), &saved.to_string()).is_err());
    saved.as_object_mut().unwrap().remove("entry_intents");
    let legacy = PaperRuntime::from_json(config, &saved.to_string()).unwrap();
    let saved: serde_json::Value = serde_json::from_str(&legacy.to_json().unwrap()).unwrap();
    assert!(saved.get("entry_intents").is_none());
    assert_eq!(legacy.journal_events(), events);
}

#[tokio::test]
async fn paper_entry_duplicate_event_is_idempotent_after_restart() {
    let config = paper_runtime_config();
    let runtime = PaperRuntime::new(config.clone()).unwrap();
    let outcome = open_paper_trade(&runtime).await;
    let PaperActionOutcome::EntryFilled { .. } = outcome else {
        panic!("expected entry");
    };
    let events_before = runtime.journal_events().len();
    let snapshot = runtime.to_json().unwrap();
    let restarted = PaperRuntime::from_json(config, &snapshot).unwrap();
    let signal = paper_signal(PAPER_ENTRY_OPEN, PAPER_ENTRY_CLOSE);
    let duplicate = restarted
        .on_signal(
            "entry-1",
            &signal,
            &paper_quote(99, 100),
            PAPER_ENTRY_CLOSE,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        duplicate.outcome,
        PaperActionOutcome::EntryFilled { .. }
    ));
    assert_eq!(restarted.journal_events().len(), events_before);
}

// ---------------------------------------------------------------------------
// Scoped testnet qualification path (mocked venue)
// ---------------------------------------------------------------------------

mod qualification_mocks {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicI64, Ordering};

    use exchange_port::ExchangeError;
    use roboperp_bot::qualification::{
        cleanup_run, qualify, run_exchange_entry, Clock, ExchangeEntry, QualificationCheckpoint,
        QualificationOutcomeKind, QualificationPersistence, QualificationReport,
        QualificationScope, QualificationVenue, RunTracker,
    };
    use roboperp_bot::risk_runtime::PersistedRiskState;

    pub struct TestClock {
        now: AtomicI64,
        step_ms: i64,
    }

    impl TestClock {
        pub fn new(now: i64) -> Self {
            Self {
                now: AtomicI64::new(now),
                step_ms: 1_000,
            }
        }

        pub fn fixed(now: i64) -> Self {
            Self {
                now: AtomicI64::new(now),
                step_ms: 0,
            }
        }
    }

    impl Clock for TestClock {
        fn now_ms(&self) -> i64 {
            self.now.fetch_add(self.step_ms, Ordering::SeqCst)
        }
    }

    #[derive(Default)]
    pub struct SharedLog(pub Mutex<Vec<String>>);

    impl SharedLog {
        pub fn record(&self, event: &str) {
            self.0.lock().unwrap().push(event.to_string());
        }
        pub fn snapshot(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    pub struct MockVenueState {
        pub position: Decimal,
        pub orders: Vec<domain::model::OpenOrderSnapshot>,
        pub quote: MarketQuote,
        pub risk_quote: Option<MarketQuote>,
        pub quote_time: Timestamp,
        pub equity: Decimal,
        pub available: Decimal,
        pub net_transfers: Decimal,
        pub fail_net_transfers: bool,
        pub fills: BTreeMap<String, domain::model::ClientOrderFill>,
        pub next_order_id: u64,
        pub mutations: Vec<String>,
        pub fail_position: bool,
        pub fail_orders: bool,
        pub ambiguous_entry: bool,
        pub ambiguous_reduction: bool,
        pub reduction_fill_limit: Option<Decimal>,
        pub withhold_reduction_fill: bool,
        pub protective_fills: Vec<domain::model::ProtectiveFill>,
        pub funding: Vec<domain::model::FundingCharge>,
        pub renew_and_disconnect: bool,
        pub reject_protection: bool,
        pub foreign_order_on_entry: bool,
        pub log: Arc<SharedLog>,
    }

    pub struct MockVenue {
        pub execution: Option<mock_exchange::MockExchange>,
        pub state: Arc<Mutex<MockVenueState>>,
    }

    impl MockVenue {
        pub fn new(log: Arc<SharedLog>) -> Self {
            Self {
                execution: None,
                state: Arc::new(Mutex::new(MockVenueState {
                    position: Decimal::ZERO,
                    orders: Vec::new(),
                    quote: paper_quote(99, 100),
                    risk_quote: None,
                    quote_time: Timestamp(NOW as u64),
                    equity: Decimal::from(1000),
                    available: Decimal::from(1000),
                    net_transfers: Decimal::ZERO,
                    fail_net_transfers: false,
                    fills: BTreeMap::new(),
                    next_order_id: 1,
                    mutations: Vec::new(),
                    fail_position: false,
                    fail_orders: false,
                    ambiguous_entry: false,
                    ambiguous_reduction: false,
                    reduction_fill_limit: None,
                    withhold_reduction_fill: false,
                    protective_fills: Vec::new(),
                    funding: Vec::new(),
                    renew_and_disconnect: false,
                    reject_protection: false,
                    foreign_order_on_entry: false,
                    log,
                })),
            }
        }
        pub fn foreign_order() -> domain::model::OpenOrderSnapshot {
            domain::model::OpenOrderSnapshot {
                client_order_id: ClientOrderId::new("foreign-order"),
                order_id: 9_999,
                coin: "BTC".into(),
                side: domain::model::OrderSide::Sell,
                size: Decimal::ONE,
                reduce_only: true,
                is_trigger: true,
                trigger_price: Some(Decimal::from(80)),
                is_position_tpsl: true,
            }
        }
    }

    #[async_trait]
    impl QualificationVenue for MockVenue {
        fn broker(&self) -> &'static str {
            "mock-exchange"
        }
        fn scoped_symbol(&self, scope: &QualificationScope<'_>) -> Result<Symbol, String> {
            Ok(Symbol::from(scope.market))
        }
        fn client_order_id(&self, intent: &str) -> String {
            hyperliquid::client_order_id(intent)
        }
        async fn renewal_due(
            &self,
            _: &domain::model::ProtectionOrderIds,
            _: Decimal,
        ) -> Result<bool, ExchangeError> {
            Ok(self.state.lock().unwrap().renew_and_disconnect)
        }
        fn qualification_kind(&self) -> QualificationOutcomeKind {
            QualificationOutcomeKind::Simulated
        }

        async fn position_size(&self, _symbol: &Symbol) -> Result<Decimal, ExchangeError> {
            let state = self.state.lock().unwrap();
            if state.fail_position {
                return Err(ExchangeError::Transport {
                    message: "position lookup down".into(),
                });
            }
            Ok(state.position)
        }

        async fn open_orders(
            &self,
            _symbol: &Symbol,
        ) -> Result<Vec<domain::model::OpenOrderSnapshot>, ExchangeError> {
            let state = self.state.lock().unwrap();
            if state.fail_orders {
                return Err(ExchangeError::Transport {
                    message: "order lookup down".into(),
                });
            }
            Ok(state.orders.clone())
        }

        async fn top_of_book_quote(
            &self,
            _symbol: &Symbol,
            _slippage_bps: f64,
        ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
            let state = self.state.lock().unwrap();
            Ok((state.quote.clone(), state.quote_time))
        }

        async fn risk_book_quote(
            &self,
            _symbol: &Symbol,
        ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
            let state = self.state.lock().unwrap();
            Ok((
                state.risk_quote.as_ref().unwrap_or(&state.quote).clone(),
                state.quote_time,
            ))
        }

        async fn prepare_market(
            &self,
            _symbol: &Symbol,
            _leverage: Decimal,
        ) -> Result<u8, ExchangeError> {
            let mut state = self.state.lock().unwrap();
            state.mutations.push("prepare_market".into());
            Ok(5)
        }

        async fn account_snapshot(&self) -> Result<domain::model::AccountSnapshot, ExchangeError> {
            let state = self.state.lock().unwrap();
            Ok(domain::model::AccountSnapshot {
                account_value: state.equity,
                margin_used: Decimal::ZERO,
                notional: state.position.abs() * state.quote.ask,
                unrealized_pnl: Decimal::ZERO,
                open_positions: u32::from(!state.position.is_zero()),
                as_of: state.quote_time,
                source: domain::trace::AccountSource::Venue,
            })
        }

        async fn net_transfers_between(
            &self,
            start_ms: i64,
            end_ms: i64,
        ) -> Result<Decimal, ExchangeError> {
            if start_ms < 0 || end_ms < start_ms {
                return Err(ExchangeError::InvalidOrder {
                    message: "invalid transfer window".into(),
                });
            }
            let state = self.state.lock().unwrap();
            if state.fail_net_transfers {
                return Err(ExchangeError::Transport {
                    message: "venue ledger unavailable".into(),
                });
            }
            Ok(state.net_transfers)
        }

        fn audit_limit_price(
            &self,
            symbol: &Symbol,
            direction: Direction,
            quote: &MarketQuote,
        ) -> Option<Decimal> {
            let _ = symbol;
            Some(if direction == Direction::Long {
                quote.ask
            } else {
                quote.bid
            })
        }
        async fn entry_limit_price(
            &self,
            _: &Symbol,
            direction: Direction,
            quote: &MarketQuote,
        ) -> Result<Decimal, ExchangeError> {
            Ok(match direction {
                Direction::Long => quote.ask,
                Direction::Short => quote.bid,
            })
        }

        async fn protection_trigger_price(
            &self,
            _: &Symbol,
            _: Direction,
            price: Decimal,
        ) -> Result<Decimal, ExchangeError> {
            Ok(price)
        }

        async fn get_account_state(&self) -> Result<domain::model::AccountState, ExchangeError> {
            let state = self.state.lock().unwrap();
            Ok(domain::model::AccountState {
                equity: state.equity,
                available_margin: state.available,
                used_margin: Decimal::ZERO,
                withdrawable: state.available,
                unrealized_pnl: Decimal::ZERO,
                open_positions: Vec::new(),
            })
        }

        async fn get_instrument_info(
            &self,
            _symbol: &Symbol,
        ) -> Result<domain::model::InstrumentInfo, ExchangeError> {
            Ok(domain::model::InstrumentInfo {
                tick_size: Decimal::new(1, 2),
                step_size: Decimal::new(1, 5),
                size_decimals: 5,
                min_order_size: Decimal::new(1, 5),
                max_leverage: Decimal::from(10),
                min_order_value_usd: Decimal::from(10),
            })
        }

        async fn execute_ioc(
            &self,
            _symbol: &Symbol,
            direction: Direction,
            quote: &MarketQuote,
            quantity: Decimal,
            reduce_only: bool,
            client_order_id: ClientOrderId,
        ) -> Result<domain::model::Fill, ExchangeError> {
            if let Some(exchange) = &self.execution {
                let fill = exchange
                    .execute_ioc(
                        _symbol,
                        direction,
                        quote,
                        quantity,
                        reduce_only,
                        client_order_id.clone(),
                    )
                    .await?;
                let mut state = self.state.lock().unwrap();
                state.mutations.push(format!(
                    "ioc:{}:reduce_only={reduce_only}",
                    client_order_id.0
                ));
                if direction == Direction::Long {
                    state.position += fill.quantity;
                } else {
                    state.position -= fill.quantity;
                }
                if !reduce_only && state.ambiguous_entry {
                    return Err(ExchangeError::Ambiguous {
                        message: "private-lost-reply".into(),
                    });
                }
                return Ok(fill);
            }
            let mut state = self.state.lock().unwrap();
            state.mutations.push(format!(
                "ioc:{}:reduce_only={reduce_only}:qty={quantity}",
                client_order_id.0
            ));
            state
                .log
                .record(&format!("execute_ioc:{}", client_order_id.0));
            let order_id = state.next_order_id;
            state.next_order_id += 1;
            let price = match direction {
                Direction::Long => quote.ask,
                Direction::Short => quote.bid,
            };
            let quantity = if reduce_only {
                quantity
                    .min(state.position.abs())
                    .min(state.reduction_fill_limit.unwrap_or(quantity))
            } else {
                quantity
            };
            let realized = if reduce_only {
                if state.position > Decimal::ZERO {
                    state.position -= quantity;
                } else if state.position < Decimal::ZERO {
                    state.position += quantity;
                }
                Some(Decimal::ZERO)
            } else {
                match direction {
                    Direction::Long => state.position += quantity,
                    Direction::Short => state.position -= quantity,
                }
                None
            };
            let fill = domain::model::Fill {
                order_id,
                client_order_id: Some(client_order_id.clone()),
                price,
                quantity,
                fee: Some(Decimal::ZERO),
                realized_pnl: realized,
            };
            let last_filled_at = Some(state.quote_time);
            state.fills.insert(
                client_order_id.0.clone(),
                domain::model::ClientOrderFill {
                    fill_ids: Vec::new(),
                    client_order_id: client_order_id.clone(),
                    order_ids: vec![order_id],
                    price,
                    quantity,
                    fee: Decimal::ZERO,
                    realized_pnl: realized,
                    last_filled_at,
                },
            );
            if !reduce_only && state.foreign_order_on_entry {
                state.orders.push(MockVenue::foreign_order());
            }
            if (!reduce_only && state.ambiguous_entry) || (reduce_only && state.ambiguous_reduction)
            {
                return Err(ExchangeError::Ambiguous {
                    message: "simulated lost acknowledgement".into(),
                });
            }
            Ok(fill)
        }

        async fn find_order_fills(
            &self,
            client_order_id: ClientOrderId,
            _start_time: Timestamp,
        ) -> Result<Option<domain::model::ClientOrderFill>, ExchangeError> {
            if let Some(exchange) = &self.execution {
                let mut fill = exchange
                    .find_order_fills(client_order_id, _start_time)
                    .await?;
                if let Some(fill) = &mut fill {
                    fill.last_filled_at = Some(self.state.lock().unwrap().quote_time);
                }
                return Ok(fill);
            }
            let state = self.state.lock().unwrap();
            let fill = state.fills.get(&client_order_id.0);
            Ok(fill
                .filter(|fill| !state.withhold_reduction_fill || fill.realized_pnl.is_none())
                .cloned())
        }

        async fn definitively_unfilled(
            &self,
            _: &Symbol,
            _: &ClientOrderId,
        ) -> Result<bool, ExchangeError> {
            Ok(false)
        }

        async fn protective_fills(
            &self,
            _: &Symbol,
            _: Timestamp,
            ids: &[ClientOrderId],
        ) -> Result<Vec<domain::model::ProtectiveFill>, ExchangeError> {
            Ok(self
                .state
                .lock()
                .unwrap()
                .protective_fills
                .iter()
                .filter(|fill| ids.contains(&fill.client_order_id))
                .cloned()
                .collect())
        }

        async fn funding_charges(
            &self,
            _: &Symbol,
            from: Timestamp,
            through: Timestamp,
        ) -> Result<Vec<domain::model::FundingCharge>, ExchangeError> {
            Ok(self
                .state
                .lock()
                .unwrap()
                .funding
                .iter()
                .filter(|payment| (from..=through).contains(&payment.charge_time))
                .cloned()
                .collect())
        }

        async fn midnight_mark(&self, _: &Symbol, _: Timestamp) -> Result<Decimal, ExchangeError> {
            Ok(Decimal::from(100))
        }

        async fn place_protection_orders(
            &self,
            _symbol: &Symbol,
            direction: Direction,
            quantity: Decimal,
            request: domain::model::ProtectionRequest,
            _size_decimals: u8,
            trade_id: &str,
        ) -> Result<domain::model::ProtectionOrderIds, ExchangeError> {
            let mut state = self.state.lock().unwrap();
            state.mutations.push(format!("protect:{trade_id}"));
            state.log.record("place_protection");
            if state.reject_protection {
                return Err(ExchangeError::InvalidOrder {
                    message: "protection was rejected".into(),
                });
            }
            let stop_id = request.stop.client_order_id.unwrap();
            let target = request
                .target
                .map(|leg| (leg.client_order_id.unwrap(), leg.price));
            let side = if direction == Direction::Long {
                domain::model::OrderSide::Sell
            } else {
                domain::model::OrderSide::Buy
            };
            for (id, price) in std::iter::once((&stop_id, request.stop.price))
                .chain(target.as_ref().map(|(id, price)| (id, *price)))
            {
                let order_id = state.next_order_id;
                state.next_order_id += 1;
                state.orders.push(domain::model::OpenOrderSnapshot {
                    client_order_id: id.clone(),
                    order_id,
                    coin: "BTC".into(),
                    side,
                    size: quantity,
                    reduce_only: true,
                    is_trigger: true,
                    trigger_price: Some(price),
                    is_position_tpsl: true,
                });
            }
            if state.renew_and_disconnect {
                state.renew_and_disconnect = false;
                state.fail_orders = true;
            }
            Ok(domain::model::ProtectionOrderIds {
                stop: stop_id,
                target: target.map(|(id, _)| id),
            })
        }

        async fn cancel_by_client_order_ids(
            &self,
            _symbol: &Symbol,
            client_order_ids: &[ClientOrderId],
        ) -> Result<(), ExchangeError> {
            let mut state = self.state.lock().unwrap();
            let ids: Vec<String> = client_order_ids.iter().map(|id| id.0.clone()).collect();
            state.mutations.push(format!("cancel:{ids:?}"));
            state.log.record("cancel_by_client_order_ids");
            state
                .orders
                .retain(|order| !client_order_ids.contains(&order.client_order_id));
            Ok(())
        }
    }

    pub struct MockPersistence {
        pub log: Arc<SharedLog>,
        pub checkpoint: Mutex<Option<QualificationCheckpoint>>,
        pub daily_start_equity: Mutex<Option<f64>>,
    }

    #[async_trait]
    impl QualificationPersistence for MockPersistence {
        async fn reserve_entry(
            &self,
            venue: &dyn QualificationVenue,
            request: &roboperp_bot::account_guard::AccountGuardRequest<'_>,
        ) -> Result<risk_engine::PortfolioDecision, String> {
            self.log.record("reserve_entry");
            let snapshot = venue
                .account_snapshot()
                .await
                .map_err(|error| error.to_string())?;
            let as_of = i64::try_from(snapshot.as_of.0).unwrap();
            // Mirror the account guard: a configured baseline is adjusted by
            // the venue transfers recorded after it; without one the current
            // snapshot is the baseline and no transfer applies.
            let configured_start = *self.daily_start_equity.lock().unwrap();
            let (start_equity, transfers) = match configured_start {
                Some(start) => match venue.net_transfers_between(0, as_of).await {
                    Ok(transfers) => (start, transfers.as_f64()),
                    Err(_) => {
                        return Ok(risk_engine::PortfolioDecision::Blocked {
                            reason: "account_transfers_unavailable",
                        })
                    }
                },
                None => (snapshot.account_value.as_f64(), 0.0),
            };
            Ok(risk_engine::evaluate_account_risk_at(
                &risk_engine::PortfolioSnapshot {
                    account_value_usd: snapshot.account_value.as_f64(),
                    margin_used_usd: snapshot.margin_used.as_f64(),
                    notional_usd: snapshot.notional.as_f64(),
                    unrealized_pnl_usd: snapshot.unrealized_pnl.as_f64(),
                    open_positions: snapshot.open_positions,
                    source: snapshot.source,
                    as_of: i64::try_from(snapshot.as_of.0).unwrap(),
                },
                &risk_engine::ReservationTotals::default(),
                request.notional_usd,
                request.margin_usd,
                &request.limits,
                Some(start_equity),
                transfers,
                request.now_ms,
                request.max_snapshot_age_ms,
                request.max_clock_skew_ms,
            ))
        }

        async fn release_entry(
            &self,
            _: &roboperp_bot::account_guard::AccountGuardScope<'_>,
            _: &str,
            _: i64,
        ) -> Result<(), String> {
            self.log.record("release_entry");
            Ok(())
        }

        async fn authorize_exchange_mutation(
            &self,
            _: &QualificationScope<'_>,
            _: i64,
        ) -> Result<(), String> {
            Ok(())
        }

        async fn load_checkpoint(
            &self,
            _: &QualificationScope<'_>,
            _: i64,
        ) -> Result<Option<QualificationCheckpoint>, String> {
            Ok(self.checkpoint.lock().unwrap().clone())
        }

        async fn save_checkpoint(
            &self,
            _: &QualificationScope<'_>,
            expected_revision: u64,
            safety: &safety::RuntimeState,
            risk: &PersistedRiskState,
            _: i64,
        ) -> Result<u64, String> {
            self.log.record("save_checkpoint");
            let mut stored = self.checkpoint.lock().unwrap();
            assert_eq!(
                stored.as_ref().map_or(0, |snapshot| snapshot.revision),
                expected_revision
            );
            let revision = expected_revision + 1;
            *stored = Some(QualificationCheckpoint {
                revision,
                safety: safety.clone(),
                risk: risk.clone(),
            });
            Ok(revision)
        }
    }

    fn scope<'a>(owner: &'a str) -> QualificationScope<'a> {
        QualificationScope {
            audit: None,
            bot: "paperbot",
            account: "testnet-account",
            network: "testnet",
            market: "BTC",
            owner,
            epoch: 3,
        }
    }

    #[tokio::test]
    async fn qualification_preflight_rejects_existing_state_with_zero_mutations() {
        for case in ["position", "order", "position_lookup", "order_lookup"] {
            let log = Arc::new(SharedLog::default());
            let venue = MockVenue::new(log.clone());
            {
                let mut state = venue.state.lock().unwrap();
                match case {
                    "position" => state.position = Decimal::ONE,
                    "order" => state.orders.push(MockVenue::foreign_order()),
                    "position_lookup" => state.fail_position = true,
                    "order_lookup" => state.fail_orders = true,
                    _ => {}
                }
            }
            let persistence = MockPersistence {
                log,
                checkpoint: Mutex::new(None),
                daily_start_equity: Mutex::new(None),
            };
            let clock = TestClock::new(NOW);
            let mut tracker = RunTracker::default();
            let result = qualify(
                &venue,
                &persistence,
                &clock,
                &scope("owner"),
                None,
                &mut tracker,
            )
            .await;
            assert!(result.is_err(), "case {case} must fail preflight");
            assert!(!tracker.preflight_verified);
            let cleanup = cleanup_run(&venue, &persistence, &clock, &scope("owner"), &mut tracker)
                .await
                .unwrap();
            assert!(!cleanup.performed, "case {case} must not clean up");
            let state = venue.state.lock().unwrap();
            assert!(
                state.mutations.is_empty(),
                "case {case} mutated venue: {:?}",
                state.mutations
            );
        }
    }

    #[tokio::test]
    async fn qualification_ambiguous_entry_cleanup_reconciles_only_run_identifiers() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        {
            let mut state = venue.state.lock().unwrap();
            state.ambiguous_entry = true;
            state.foreign_order_on_entry = true;
        }
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let clock = TestClock::new(NOW);
        let mut tracker = RunTracker::default();
        let result = qualify(
            &venue,
            &persistence,
            &clock,
            &scope("owner"),
            None,
            &mut tracker,
        )
        .await;
        assert!(result.is_err());
        assert!(tracker.preflight_verified);
        assert!(tracker.attempted_entry_cloid.as_deref().is_some());
        let filled = venue.state.lock().unwrap().position;
        assert!(filled > Decimal::ZERO);
        // Simulate an owned order still visible during cleanup as well as an
        // unrelated order. Only the former should be cancelled after closing.
        {
            let mut state = venue.state.lock().unwrap();
            let mut owned = MockVenue::foreign_order();
            owned.client_order_id =
                ClientOrderId::new(tracker.attempted_entry_cloid.clone().unwrap());
            state.orders.push(owned);
        }

        let cleanup = cleanup_run(&venue, &persistence, &clock, &scope("owner"), &mut tracker)
            .await
            .unwrap();
        assert!(cleanup.performed);
        assert_eq!(cleanup.closed_quantity, filled);
        assert_eq!(cleanup.remaining_position, Decimal::ZERO);
        let state = venue.state.lock().unwrap();
        assert_eq!(state.position, Decimal::ZERO);
        // Foreign exposure/order was not touched.
        assert!(state
            .orders
            .iter()
            .any(|order| order.client_order_id.0 == "foreign-order"));
        let cancels: Vec<&String> = state
            .mutations
            .iter()
            .filter(|mutation| mutation.starts_with("cancel:"))
            .collect();
        assert_eq!(cancels.len(), 1);
        assert!(!cancels[0].contains("foreign-order"));
        assert!(state
            .mutations
            .iter()
            .any(|mutation| mutation.contains("reduce_only=true:qty=")));
    }

    #[tokio::test]
    async fn qualification_cleanup_rejects_an_opposite_position_even_at_the_same_size() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        venue.state.lock().unwrap().ambiguous_entry = true;
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let clock = TestClock::new(NOW);
        let mut tracker = RunTracker::default();
        let scope = scope("owner");
        assert!(
            qualify(&venue, &persistence, &clock, &scope, None, &mut tracker)
                .await
                .is_err()
        );
        let (opposite, previous_mutations) = {
            let mut state = venue.state.lock().unwrap();
            assert!(state.position > Decimal::ZERO);
            state.position = -state.position;
            (state.position, state.mutations.clone())
        };
        let result = cleanup_run(&venue, &persistence, &clock, &scope, &mut tracker).await;
        assert!(result
            .unwrap_err()
            .contains("cleanup exposure does not match"));
        let state = venue.state.lock().unwrap();
        assert_eq!(state.position, opposite);
        assert_eq!(state.mutations, previous_mutations);
    }

    #[tokio::test]
    async fn qualification_cleanup_never_flattens_unverified_exposure() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        {
            let mut state = venue.state.lock().unwrap();
            state.position = Decimal::from(5);
        }
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let clock = TestClock::new(NOW);
        let mut tracker = RunTracker {
            preflight_verified: true,
            attempted_entry_cloid: Some("run-entry".into()),
            ..RunTracker::default()
        };
        let cleanup =
            cleanup_run(&venue, &persistence, &clock, &scope("owner"), &mut tracker).await;
        assert!(cleanup.is_err());
        let state = venue.state.lock().unwrap();
        assert_eq!(state.position, Decimal::from(5));
        assert!(state.mutations.iter().all(
            |mutation| !mutation.starts_with("ioc:") || !mutation.contains("reduce_only=true")
        ));
    }

    #[tokio::test]
    #[ignore = "requires an isolated local MongoDB replica set"]
    async fn exchange_runtime_recovers_lost_reduction_and_protective_fill_after_takeover() {
        use risk_engine::AccountRiskLimits;
        use roboperp_bot::qualification::{
            maintain_exchange, run_exchange_entry, ExchangeEntry, QualificationPersistence,
        };
        let uri = std::env::var("MONGODB_URI").expect("isolated MongoDB URI");
        let store = telemetry::MongoStore::connect(&uri).await.unwrap();
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log);
        let bot = format!("exchange-recovery-{}", std::process::id());
        let account = format!("{bot}-account");
        let original = QualificationScope {
            bot: &bot,
            account: &account,
            ..scope("first")
        };
        let acquired = store
            .acquire_lease(&original.scope_id(), original.owner, 60_000, NOW)
            .await
            .unwrap();
        let original = QualificationScope {
            epoch: acquired.epoch,
            ..original.clone()
        };
        let mut signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        signal.stop_loss = StopLoss::Distance(10.0);
        signal.take_profit = Some(risk_engine::TakeProfit::RiskMultiple(2.0));
        let mut config = risk_config();
        config.leverage = 1.0;
        let mut entry = ExchangeEntry {
            signal: &signal,
            config: &config,
            capital: Decimal::from(1000),
            portfolio_limits: AccountRiskLimits {
                max_notional_usd: 1.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.05,
            },
            entries_paused: false,
            operator_paused: None,
        };
        let mut tracker = RunTracker::default();
        let refused = run_exchange_entry(
            &venue,
            &store,
            &TestClock::fixed(NOW),
            &original,
            &mut tracker,
            &entry,
        )
        .await;
        assert!(refused.unwrap_err().contains("account_notional_limit"));
        assert!(venue.state.lock().unwrap().mutations.is_empty());
        entry.portfolio_limits.max_notional_usd = 1_000.0;
        let report = run_exchange_entry(
            &venue,
            &store,
            &TestClock::fixed(NOW),
            &original,
            &mut tracker,
            &entry,
        )
        .await
        .unwrap();
        assert!(report.residual_stop_covered);
        let at_risk = NOW + 1_000;
        {
            let mut state = venue.state.lock().unwrap();
            state.ambiguous_reduction = true;
            state.withhold_reduction_fill = true;
            state.reduction_fill_limit = Some(report.entry_quantity / Decimal::from(2));
            state.quote = paper_quote(80, 81);
            state.quote.bid_size = Decimal::new(1, 5);
            state.risk_quote = Some(MarketQuote {
                bid_size: report.entry_quantity,
                bid_levels: Some(vec![
                    domain::model::BookLevel {
                        price: state.quote.bid,
                        size: state.quote.bid_size,
                    },
                    domain::model::BookLevel {
                        price: Decimal::from(79),
                        size: report.entry_quantity,
                    },
                ]),
                ..state.quote.clone()
            });
            state.quote_time = Timestamp(at_risk as u64);
        }
        let first = maintain_exchange(
            &venue,
            &store,
            &TestClock::fixed(at_risk),
            &original,
            &config,
            entry.capital,
            true,
        )
        .await;
        assert!(first.unwrap_err().contains("risk fill reconciliation"));
        let checkpoint = store
            .load_checkpoint(&original, at_risk)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.risk.events.len(), 1);
        assert!(checkpoint.safety.has_unresolved_action());
        {
            let mut venue = venue.state.lock().unwrap();
            let residual = venue.position;
            assert!(residual > Decimal::ZERO && residual < report.entry_quantity);
            let stop = venue.orders.first().unwrap().clone();
            venue.protective_fills.push(domain::model::ProtectiveFill {
                tid: 55,
                client_order_id: stop.client_order_id,
                order_id: stop.order_id,
                price: Decimal::from(79),
                size: residual,
                fee: Decimal::new(1, 2),
                closed_pnl: Decimal::ZERO,
                time: Timestamp((at_risk + 50) as u64),
                price_source: domain::trace::ExitPriceSource::VenueFill,
                trigger_candle: None,
            });
            venue.position = Decimal::ZERO;
            venue.orders.clear();
            venue.withhold_reduction_fill = false;
        }
        let takeover = at_risk + 60_001;
        let switched = QualificationScope {
            market: "ETH",
            owner: "switch",
            ..original.clone()
        };
        let switch_lease = store
            .acquire_lease(&switched.scope_id(), switched.owner, 60_000, takeover)
            .await
            .unwrap();
        let switched = QualificationScope {
            epoch: switch_lease.epoch,
            ..switched
        };
        assert!(store
            .authorize_exchange_mutation(&switched, takeover)
            .await
            .unwrap_err()
            .contains("previous execution scope must be reconciled flat"));
        let lease = store
            .acquire_lease(&original.scope_id(), "second", 60_000, takeover)
            .await
            .unwrap();
        let second = QualificationScope {
            owner: "second",
            epoch: lease.epoch,
            ..original.clone()
        };
        let mutations_before = venue.state.lock().unwrap().mutations.clone();
        let stale = maintain_exchange(
            &venue,
            &store,
            &TestClock::fixed(takeover),
            &original,
            &config,
            entry.capital,
            false,
        )
        .await;
        assert!(stale.unwrap_err().contains("current ownership lease"));
        assert_eq!(venue.state.lock().unwrap().mutations, mutations_before);
        for _ in 0..2 {
            let status = maintain_exchange(
                &venue,
                &store,
                &TestClock::fixed(takeover),
                &second,
                &config,
                entry.capital,
                true,
            )
            .await
            .unwrap();
            assert_eq!(status["entriesAllowed"], false);
        }
        let recovered = store
            .load_checkpoint(&second, takeover)
            .await
            .unwrap()
            .unwrap();
        let [open, risk, stop] = recovered.risk.events.as_slice() else {
            panic!("unexpected recovered ledger: {:?}", recovered.risk.events)
        };
        assert_eq!(open.event_type, EventType::Open);
        assert_eq!(open.stop, open.price - Decimal::from(10));
        assert_eq!(open.target, Some(open.price + Decimal::from(20)));
        assert_eq!(
            (risk.event_type, risk.reason),
            (EventType::Reduce, ExitReason::Risk)
        );
        assert_eq!(
            (stop.event_type, stop.reason),
            (EventType::Close, ExitReason::Stop)
        );
        assert_eq!(risk.quantity + stop.quantity, open.quantity);
        assert_eq!(stop.fee, Decimal::new(1, 2));
        let intent = recovered
            .safety
            .intents
            .values()
            .find(|i| i.trade_id == open.trade_id)
            .unwrap();
        assert_eq!(intent.journal_event_id.as_ref(), Some(&open.event_id));
        assert_eq!(intent.filled_fee, Some(open.fee));
        let evidence = stop.exit_evidence.as_ref().unwrap();
        assert_eq!(
            evidence.quote_source,
            domain::trace::QuoteSource::FillDerived
        );
        assert_eq!(evidence.fill_ids, vec![55]);
        assert!(!evidence.candle_available);
        assert_eq!(
            risk.exit_evidence.as_ref().unwrap().quote_source,
            domain::trace::QuoteSource::Book
        );
        assert_eq!(
            recovered.risk.last_closed_at,
            Some(Timestamp((at_risk + 50) as u64))
        );
        assert!(!recovered.safety.has_unresolved_action());
        assert_eq!(venue.state.lock().unwrap().mutations, mutations_before);
        store
            .release_lease(&second.scope_id(), second.owner, second.epoch, takeover)
            .await
            .unwrap();
        store
            .authorize_exchange_mutation(&switched, takeover)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn exchange_runtime_restores_late_midnight_funding_and_replaces_residual_protection() {
        use risk_engine::AccountRiskLimits;
        use roboperp_bot::qualification::{maintain_exchange, run_exchange_entry, ExchangeEntry};
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let scope = scope("operator");
        let midnight = NOW.div_euclid(86_400_000) * 86_400_000;
        let time_open = midnight - ENTRY_INTERVAL;
        let mut signal = paper_signal(time_open - ENTRY_INTERVAL, time_open);
        signal.take_profit = Some(risk_engine::TakeProfit::RiskMultiple(2.0));
        let config = risk_config();
        let entry = ExchangeEntry {
            signal: &signal,
            config: &config,
            capital: Decimal::from(1000),
            portfolio_limits: AccountRiskLimits {
                max_notional_usd: 1000.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.05,
            },
            entries_paused: false,
            operator_paused: None,
        };
        venue.state.lock().unwrap().quote_time = Timestamp(time_open as u64);
        let mut tracker = RunTracker::default();
        let opened = run_exchange_entry(
            &venue,
            &persistence,
            &TestClock::fixed(time_open),
            &scope,
            &mut tracker,
            &entry,
        )
        .await
        .unwrap();
        {
            let mut observed = venue.state.lock().unwrap();
            let stop = observed.orders.first().unwrap().clone();
            let amount = opened.entry_quantity / Decimal::from(2);
            observed.position -= amount;
            observed
                .protective_fills
                .push(domain::model::ProtectiveFill {
                    tid: 500,
                    client_order_id: stop.client_order_id,
                    order_id: stop.order_id,
                    price: Decimal::from(90),
                    size: amount,
                    fee: Decimal::ZERO,
                    closed_pnl: Decimal::ZERO,
                    time: Timestamp((midnight + 1_000) as u64),
                    price_source: domain::trace::ExitPriceSource::VenueFill,
                    trigger_candle: None,
                });
            observed.quote_time = Timestamp((midnight + 2_000) as u64);
        }
        let clock = TestClock::fixed(midnight + 2_000);
        let first = maintain_exchange(
            &venue,
            &persistence,
            &clock,
            &scope,
            &config,
            entry.capital,
            true,
        )
        .await;
        assert!(first
            .unwrap_err()
            .contains("awaiting authoritative payment"));
        let original_stop = tracker.protective_cloids.first().unwrap().clone();
        {
            let observed = venue.state.lock().unwrap();
            let [stop, target] = observed.orders.as_slice() else {
                panic!("expected verified protection on the residual")
            };
            assert_ne!(stop.client_order_id.0, original_stop);
            assert_eq!(stop.size, observed.position);
            assert_eq!(target.size, observed.position);
        }
        venue
            .state
            .lock()
            .unwrap()
            .funding
            .push(domain::model::FundingCharge {
                charge_time: Timestamp(midnight as u64),
                amount: Decimal::ONE,
            });
        let (old_open, old_residual) = {
            let lock = persistence.checkpoint.lock().unwrap();
            let events = &lock.as_ref().unwrap().risk.events;
            (
                events.first().unwrap().clone(),
                events.last().unwrap().position.clone().unwrap(),
            )
        };
        let status = maintain_exchange(
            &venue,
            &persistence,
            &clock,
            &scope,
            &config,
            entry.capital,
            true,
        )
        .await
        .unwrap();
        assert_eq!(
            status["dayBaseline"]["openingEquity"],
            old_open.balance.to_string()
        );
        assert!(status["dayBaseline"]["remainingRiskBudget"].is_string());
        {
            let observed = venue.state.lock().unwrap();
            assert!(observed
                .orders
                .iter()
                .all(|order| order.client_order_id.0 != original_stop));
            let new_stop = observed.orders.first().unwrap();
            assert_eq!(new_stop.size, old_residual.quantity);
        }
        let recovered = persistence.checkpoint.lock().unwrap().clone().unwrap();
        let risk = &recovered.risk;
        assert_eq!(risk.funding.len(), 1);
        assert_eq!(
            risk.funding.first().unwrap().settled_at,
            Timestamp(midnight as u64)
        );
        assert_eq!(
            risk.events
                .iter()
                .filter(|event| event.reason == ExitReason::Stop)
                .count(),
            1
        );
        assert_eq!(
            risk.events.first().unwrap().trade_id,
            risk.funding.first().unwrap().trade_id
        );
        let target_time = midnight + 3_000;
        {
            let mut observed = venue.state.lock().unwrap();
            let target_id = recovered
                .safety
                .intents
                .values()
                .next()
                .unwrap()
                .target_client_order_id
                .as_ref()
                .unwrap();
            let target = observed
                .orders
                .iter()
                .find(|order| &order.client_order_id.0 == target_id)
                .unwrap()
                .clone();
            let closed_quantity = observed.position;
            observed
                .protective_fills
                .push(domain::model::ProtectiveFill {
                    tid: 501,
                    client_order_id: target.client_order_id,
                    order_id: target.order_id,
                    price: target.trigger_price.unwrap(),
                    size: closed_quantity,
                    fee: Decimal::new(1, 2),
                    closed_pnl: Decimal::ZERO,
                    time: Timestamp(target_time as u64),
                    price_source: domain::trace::ExitPriceSource::VenueFill,
                    trigger_candle: None,
                });
            observed.position = Decimal::ZERO;
            observed.orders.clear();
        }
        let clock = TestClock::fixed(target_time);
        for _ in 0..2 {
            maintain_exchange(
                &venue,
                &persistence,
                &clock,
                &scope,
                &config,
                entry.capital,
                true,
            )
            .await
            .unwrap();
        }
        let settled = persistence.checkpoint.lock().unwrap().clone().unwrap();
        let close = settled.risk.events.last().unwrap();
        assert_eq!(
            (close.event_type, close.reason),
            (EventType::Close, ExitReason::Target)
        );
        assert_eq!(settled.risk.events.len(), risk.events.len() + 1);
        assert_eq!(settled.risk.funding, risk.funding);
    }

    #[tokio::test]
    async fn exchange_runtime_closes_confirmed_exposure_when_protection_is_rejected() {
        use risk_engine::AccountRiskLimits;
        use roboperp_bot::qualification::{maintain_exchange, run_exchange_entry, ExchangeEntry};
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        venue.state.lock().unwrap().reject_protection = true;
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let scope = scope("operator");
        let signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        let config = risk_config();
        let mut tracker = RunTracker::default();
        let clock = TestClock::fixed(NOW);
        let entry = ExchangeEntry {
            signal: &signal,
            config: &config,
            capital: Decimal::from(1000),
            portfolio_limits: AccountRiskLimits {
                max_notional_usd: 1_000.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.0,
            },
            entries_paused: false,
            operator_paused: None,
        };
        let result =
            run_exchange_entry(&venue, &persistence, &clock, &scope, &mut tracker, &entry).await;
        assert!(result.unwrap_err().contains("coverage remains unverified"));
        assert!(venue.state.lock().unwrap().position > Decimal::ZERO);
        maintain_exchange(
            &venue,
            &persistence,
            &clock,
            &scope,
            &config,
            entry.capital,
            true,
        )
        .await
        .unwrap();
        let position = venue.state.lock().unwrap().position;
        assert_eq!(position, Decimal::ZERO);
        let checkpoint = persistence.checkpoint.lock().unwrap();
        let [open, close] = checkpoint.as_ref().unwrap().risk.events.as_slice() else {
            panic!("expected exactly one emergency exit")
        };
        assert_eq!(close.reason, ExitReason::Emergency);
        assert_eq!(close.quantity, open.quantity);
    }

    #[tokio::test]
    async fn qualification_report_is_clearly_simulated_and_persists_intent_before_ioc() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        let persistence = MockPersistence {
            log: log.clone(),
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let clock = TestClock::new(NOW);
        let mut tracker = RunTracker::default();
        let report = qualify(
            &venue,
            &persistence,
            &clock,
            &scope("owner"),
            None,
            &mut tracker,
        )
        .await
        .unwrap();
        assert_eq!(report.kind, QualificationOutcomeKind::Simulated);
        assert_eq!(report.kind.as_str(), "simulated");
        assert!(report.residual_stop_covered);
        let events = log.snapshot();
        let first_save = events
            .iter()
            .position(|event| event == "save_checkpoint")
            .expect("intent persisted");
        let first_ioc = events
            .iter()
            .position(|event| event.starts_with("execute_ioc:"))
            .expect("submitted ioc");
        assert!(
            first_save < first_ioc,
            "intent must persist before IOC: {events:?}"
        );
        let cleanup = cleanup_run(&venue, &persistence, &clock, &scope("owner"), &mut tracker)
            .await
            .unwrap();
        assert!(cleanup.performed);
        assert_eq!(venue.state.lock().unwrap().position, Decimal::ZERO);
    }

    #[tokio::test]
    async fn exchange_runtime_reduces_or_closes_when_position_exceeds_band_and_displayed_depth() {
        use risk_engine::AccountRiskLimits;
        use roboperp_bot::qualification::{maintain_exchange, run_exchange_entry, ExchangeEntry};
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let scope = scope("operator");
        let signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        let mut config = risk_config();
        config.slippage_bps = 2.0;
        config.thin_book_bps = 200.0;
        let entry = ExchangeEntry {
            signal: &signal,
            config: &config,
            capital: Decimal::from(1000),
            portfolio_limits: AccountRiskLimits {
                max_notional_usd: 5_000.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.0,
            },
            entries_paused: false,
            operator_paused: None,
        };
        let mut tracker = RunTracker::default();
        let opened = run_exchange_entry(
            &venue,
            &persistence,
            &TestClock::fixed(NOW),
            &scope,
            &mut tracker,
            &entry,
        )
        .await
        .unwrap();
        assert!(opened.entry_quantity > Decimal::ZERO);

        // Displayed closing liquidity covers only a quarter of the open size
        // and price is near the trade loss budget. The pessimistic estimate on
        // the uncovered 3/4 pushes review_open into Close/Reduce instead of
        // skipping review as Reconcile.
        let at_thin = NOW + 1_000;
        let quarter = (opened.entry_quantity / Decimal::from(4)).round_dp(5);
        {
            let mut state = venue.state.lock().unwrap();
            state.reduction_fill_limit = Some(quarter);
            state.quote = MarketQuote {
                bid: Decimal::new(905, 1),
                ask: Decimal::from(91),
                bid_size: quarter,
                ask_size: Decimal::ONE,
                bid_levels: Some(vec![domain::model::BookLevel {
                    price: Decimal::new(905, 1),
                    size: quarter,
                }]),
                ask_levels: None,
            };
            state.risk_quote = Some(state.quote.clone());
            state.quote_time = Timestamp(at_thin as u64);
        }
        maintain_exchange(
            &venue,
            &persistence,
            &TestClock::fixed(at_thin),
            &scope,
            &config,
            entry.capital,
            true,
        )
        .await
        .unwrap();

        let residual = opened.entry_quantity - quarter;
        assert_eq!(venue.state.lock().unwrap().position, residual);
        {
            let checkpoint = persistence.checkpoint.lock().unwrap();
            let events = &checkpoint.as_ref().unwrap().risk.events;
            assert_eq!(events.len(), 2);
            let reduction = events.last().unwrap();
            assert_eq!(
                (reduction.event_type, reduction.reason, reduction.quantity),
                (EventType::Reduce, ExitReason::Risk, quarter)
            );
        }

        // Next tick replaces protection for the residual and continues closing
        // even while displayed book depth remains smaller than the residual.
        let at_close = at_thin + 1_000;
        {
            let mut state = venue.state.lock().unwrap();
            state.reduction_fill_limit = None;
            state.quote_time = Timestamp(at_close as u64);
        }
        for step in 0..2 {
            maintain_exchange(
                &venue,
                &persistence,
                &TestClock::fixed(at_close + step * 500),
                &scope,
                &config,
                entry.capital,
                true,
            )
            .await
            .unwrap();
        }
        assert_eq!(venue.state.lock().unwrap().position, Decimal::ZERO);
        let checkpoint = persistence.checkpoint.lock().unwrap();
        let last = checkpoint
            .as_ref()
            .unwrap()
            .risk
            .events
            .last()
            .unwrap()
            .clone();
        assert_eq!(
            (last.event_type, last.reason),
            (EventType::Close, ExitReason::Risk)
        );
    }

    async fn guarded_entry(
        venue: &MockVenue,
        persistence: &MockPersistence,
        clock: &TestClock,
        scope: &QualificationScope<'_>,
        signal: &RiskSignal,
        config: &RiskConfig,
        limits: risk_engine::AccountRiskLimits,
    ) -> Result<QualificationReport, String> {
        let mut tracker = RunTracker::default();
        let entry = ExchangeEntry {
            signal,
            config,
            capital: Decimal::from(1000),
            portfolio_limits: limits,
            entries_paused: false,
            operator_paused: None,
        };
        run_exchange_entry(venue, persistence, clock, scope, &mut tracker, &entry).await
    }

    #[tokio::test]
    async fn expiry_renewal_survives_lost_confirmation_without_duplicate_orders() {
        use roboperp_bot::qualification::maintain_exchange;
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(None),
        };
        let scope = scope("owner");
        let mut signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        signal.take_profit = Some(risk_engine::TakeProfit::RiskMultiple(2.0));
        let config = risk_config();
        let clock = TestClock::fixed(NOW);
        guarded_entry(
            &venue,
            &persistence,
            &clock,
            &scope,
            &signal,
            &config,
            risk_engine::AccountRiskLimits {
                max_notional_usd: 1000.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.05,
            },
        )
        .await
        .unwrap();
        let original = {
            let mut observed = venue.state.lock().unwrap();
            observed.renew_and_disconnect = true;
            observed.orders.clone()
        };
        let maintain = || {
            maintain_exchange(
                &venue,
                &persistence,
                &clock,
                &scope,
                &config,
                Decimal::from(1000),
                true,
            )
        };
        assert!(maintain().await.is_err());
        let replacements = {
            let mut observed = venue.state.lock().unwrap();
            observed.fail_orders = false;
            assert!(original.iter().all(|o| observed.orders.contains(o)));
            observed
                .orders
                .iter()
                .filter(|o| !original.contains(o))
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(replacements.len(), original.len());
        assert!(!replacements.is_empty());
        maintain().await.unwrap();
        maintain().await.unwrap();
        let observed = venue.state.lock().unwrap();
        assert_eq!(observed.orders, replacements);
        assert_eq!(
            observed
                .mutations
                .iter()
                .filter(|op| op.starts_with("protect:"))
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn account_guard_blocks_a_deposit_masked_loss_from_the_venue_ledger() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        {
            let mut state = venue.state.lock().unwrap();
            state.equity = Decimal::from(980);
            state.available = Decimal::from(980);
            // Deposit +100 on the venue: underlying loss is 120 / 1000 = 12%,
            // while the uncorrected equity drop is only 2%.
            state.net_transfers = Decimal::from(100);
        }
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(Some(1000.0)),
        };
        let scope = scope("owner");
        let signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        let config = risk_config();
        let result = guarded_entry(
            &venue,
            &persistence,
            &TestClock::fixed(NOW),
            &scope,
            &signal,
            &config,
            risk_engine::AccountRiskLimits {
                max_notional_usd: 0.0,
                max_margin_utilization: 0.0,
                max_open_positions: 0,
                max_daily_loss_pct: 0.05,
            },
        )
        .await;
        let error = result.expect_err("deposit-masked loss must block entries");
        assert!(error.contains("account_daily_loss_limit"), "{error}");
        assert_eq!(venue.state.lock().unwrap().position, Decimal::ZERO);
    }

    #[tokio::test]
    async fn account_guard_allows_a_withdrawal_without_a_trading_loss() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        {
            let mut state = venue.state.lock().unwrap();
            state.equity = Decimal::from(900);
            state.available = Decimal::from(900);
            // Withdrawal -100: adjusted equity returns to the 1000 baseline.
            state.net_transfers = Decimal::from(-100);
        }
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(Some(1000.0)),
        };
        let scope = scope("owner");
        let signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        let config = risk_config();
        let report = guarded_entry(
            &venue,
            &persistence,
            &TestClock::fixed(NOW),
            &scope,
            &signal,
            &config,
            risk_engine::AccountRiskLimits {
                max_notional_usd: 0.0,
                max_margin_utilization: 0.0,
                max_open_positions: 0,
                max_daily_loss_pct: 0.05,
            },
        )
        .await
        .expect("withdrawal without loss must allow entries");
        assert!(report.entry_quantity > Decimal::ZERO);
        assert!(venue.state.lock().unwrap().position > Decimal::ZERO);
    }

    #[tokio::test]
    async fn account_guard_fails_closed_when_the_venue_ledger_is_unavailable() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        {
            let mut state = venue.state.lock().unwrap();
            state.equity = Decimal::from(980);
            state.available = Decimal::from(980);
            state.fail_net_transfers = true;
        }
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(None),
            daily_start_equity: Mutex::new(Some(1000.0)),
        };
        let scope = scope("owner");
        let signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        let config = risk_config();
        let error = guarded_entry(
            &venue,
            &persistence,
            &TestClock::fixed(NOW),
            &scope,
            &signal,
            &config,
            risk_engine::AccountRiskLimits {
                max_notional_usd: 0.0,
                max_margin_utilization: 0.0,
                max_open_positions: 0,
                max_daily_loss_pct: 0.05,
            },
        )
        .await
        .expect_err("ledger lookup failure must block the entry");
        assert!(error.contains("account_transfers_unavailable"), "{error}");
        let state = venue.state.lock().unwrap();
        assert_eq!(state.position, Decimal::ZERO);
        assert!(!state
            .mutations
            .iter()
            .any(|mutation| mutation.starts_with("ioc:")));
    }

    #[tokio::test]
    async fn internal_allocation_change_without_venue_movement_keeps_the_guard_decision() {
        let log = Arc::new(SharedLog::default());
        let venue = MockVenue::new(log.clone());
        {
            let mut state = venue.state.lock().unwrap();
            state.equity = Decimal::from(980);
            state.available = Decimal::from(980);
            state.net_transfers = Decimal::ZERO;
        }
        let config = risk_config();
        let owner_scope = scope("owner");
        let day_start = NOW.div_euclid(86_400_000) * 86_400_000;
        // The bot's active allocation is 1200 while the day opened with a
        // 1000 allocation ceiling: runtime net transfers are +200. No money
        // moved on the venue, so the account guard must stay at zero transfer.
        let mut runtime = RiskRuntime::new_with_account(
            "paperbot",
            owner_scope.account,
            "testnet",
            "BTC",
            Mode::Exchange,
            config.clone(),
            30_000,
            Decimal::from(1200),
            PerpetualRisk::CONTRACT.id,
        )
        .unwrap();
        runtime
            .open_day(
                day_start,
                Decimal::from(1000),
                Decimal::ZERO,
                Decimal::from(1000),
            )
            .unwrap();
        runtime
            .mark_funding_complete_through(Timestamp(NOW as u64))
            .unwrap();
        assert_eq!(
            runtime.active_allocation(NOW) - runtime.day().unwrap().allocation_ceiling(),
            Decimal::from(200)
        );
        let checkpoint = QualificationCheckpoint {
            revision: 1,
            safety: safety::RuntimeState::default(),
            risk: runtime.persisted_state().clone(),
        };
        let persistence = MockPersistence {
            log,
            checkpoint: Mutex::new(Some(checkpoint)),
            daily_start_equity: Mutex::new(Some(1000.0)),
        };
        let signal = paper_signal(NOW - ENTRY_INTERVAL, NOW);
        let report = guarded_entry(
            &venue,
            &persistence,
            &TestClock::fixed(NOW),
            &owner_scope,
            &signal,
            &config,
            risk_engine::AccountRiskLimits {
                max_notional_usd: 0.0,
                max_margin_utilization: 0.0,
                max_open_positions: 0,
                max_daily_loss_pct: 0.05,
            },
        )
        .await
        .expect("internal allocation change must not be treated as a venue transfer");
        assert!(report.entry_quantity > Decimal::ZERO);
        assert!(venue.state.lock().unwrap().position > Decimal::ZERO);
    }
}

#[test]
fn effective_runtime_state_ties_readiness_to_heartbeat_reconciliation_and_ownership() {
    use roboperp_bot::runtime_status::{build_effective_state, RuntimeStatusInput};
    use safety::{
        ExposureSnapshot, ExposureStatus, OwnershipLease, Protection, RuntimeConfig, RuntimeState,
    };
    let rt = RiskRuntime::new_with_account(
        "paperbot",
        "account-a",
        "testnet",
        "BTC",
        Mode::Paper,
        risk_config(),
        3_000,
        Decimal::from(1000),
        PerpetualRisk::CONTRACT.id,
    )
    .unwrap();
    let mut rt = rt;
    rt.open_day(NOW, Decimal::from(1000), Decimal::ZERO, Decimal::from(1000))
        .unwrap();
    let safety_config = RuntimeConfig {
        max_heartbeat_age_ms: 15_000,
        max_reconciliation_age_ms: 30_000,
    };
    let mut safety = RuntimeState::default();
    safety.record_heartbeat(NOW).unwrap();
    safety.set_lease(OwnershipLease {
        owner: "owner".into(),
        fencing_epoch: 5,
        expires_at_ms: NOW + 10_000,
    });
    safety
        .record_reconciliation(
            NOW,
            ExposureSnapshot {
                status: ExposureStatus::Flat,
                venue_size: Some(0.0),
                journal_size: Some(0.0),
                protection: Protection::default(),
                accounting_pending: false,
                orders_verified: true,
                residual_orders: false,
                detail: "flat".into(),
            },
        )
        .unwrap();
    let input = RuntimeStatusInput {
        runtime: &rt,
        safety: &safety,
        now_ms: NOW,
        safety_config: &safety_config,
        equity: Some(Decimal::from(1000)),
        portfolio_decision: Some(serde_json::json!({"allowed": true, "reason": "ok"})),
    };
    let state = build_effective_state(&input).unwrap();
    assert_eq!(state["entriesAllowed"], serde_json::json!(true));
    assert_eq!(
        state["policyVersion"],
        serde_json::json!(PerpetualRisk::CONTRACT.id)
    );
    assert_eq!(
        state["health"]["verifiedExposure"]["asOf"],
        serde_json::json!(NOW)
    );
    assert_eq!(
        state["lastPortfolioDecision"]["allowed"],
        serde_json::json!(true)
    );
    assert_eq!(
        state["dayBaseline"]["openingEquity"],
        serde_json::json!("1000")
    );
    // Stale heartbeat or missing lease blocks readiness.
    let stale_input = RuntimeStatusInput {
        now_ms: NOW + 20_000,
        ..input.clone()
    };
    let stale = build_effective_state(&stale_input).unwrap();
    assert_eq!(stale["entriesAllowed"], serde_json::json!(false));
    drop(stale_input);
    drop(input);
    safety.lease = None;
    let no_lease_input = RuntimeStatusInput {
        runtime: &rt,
        safety: &safety,
        now_ms: NOW,
        safety_config: &safety_config,
        equity: Some(Decimal::from(1000)),
        portfolio_decision: None,
    };
    let no_lease = build_effective_state(&no_lease_input).unwrap();
    assert_eq!(no_lease["entriesAllowed"], serde_json::json!(false));
}

fn run_paper_cli(state_path: &std::path::Path, lines: &[serde_json::Value]) -> String {
    let executable = env!("CARGO_BIN_EXE_roboperp-bot");
    let mut child = Command::new(executable)
        .args([
            "--mode",
            "paper",
            "--listen",
            "127.0.0.1:0",
            "--clock",
            "event",
            "--state",
        ])
        .arg(state_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    // Read stdout concurrently so a long historical candle feed cannot fill
    // both process pipes.
    let write = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            for line in lines {
                writeln!(input, "{line}").unwrap();
            }
            drop(input);
        });
        let result = child.wait_with_output().unwrap();
        writer.join().unwrap();
        result
    });
    assert!(
        write.status.success(),
        "paper cli failed: {}",
        String::from_utf8_lossy(&write.stderr)
    );
    String::from_utf8(write.stdout).unwrap()
}

fn paper_cli_start() -> serde_json::Value {
    serde_json::json!({
        "event": "start",
        "bot_name": "paperbot",
        "account": "acct",
        "network": "testnet",
        "market": "BTC",
        "seed_capital": "1000",
        "max_data_age_ms": 600_000,
        "entry_interval_ms": ENTRY_INTERVAL,
        "risk": {
            "market": "BTC", "max_daily_trades": 4, "max_daily_loss": 0.02,
            "max_drawdown_pct": 0.0, "max_spread_bps": 0.0, "max_atr_pct": 0.0,
            "cooldown_candles": 2, "fee_bps": 0.0, "slippage_bps": 0.0, "stop_gap_bps": 0.0,
            "risk_per_trade": 0.01, "leverage": 3.0, "min_order_value_usd": 10.0,
            "max_margin_utilization": 1.0, "max_account_notional_usd": 0.0,
            "paper_capital_usd": 1000.0
        },
        "paper": {
            "size_decimals": 5, "leverage": 3.0, "fee_bps": 0.0, "slippage_bps": 0.0,
            "exit_slippage_bps": 0.0, "partial_exit_ratio": 1.0,
            "tick_size": 0.1, "min_order_value_usd": 10.0
        },
        "schedule": {"watchdog_interval_ms": 30000, "funding_lead_ms": 60000}
    })
}

#[tokio::test]
async fn historical_paper_feed_matches_stdin_actions_timers_and_journal() {
    use roboperp_bot::paper_session::{EventClock, PaperClock, PaperEvent, PaperSession};
    use serde_json::{json, Value};

    let path =
        std::env::temp_dir().join(format!("roboperp-paper-feed-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let start = paper_cli_start();
    let open = PAPER_ENTRY_OPEN;
    let close = PAPER_ENTRY_CLOSE;
    let wake_at = close + 30_000;
    let events = [
        json!({
            "event": "candle", "timeframe": "15m", "open_time": open, "close_time": close,
            "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "observed_at_ms": close
        }),
        json!({
            "event": "signal", "event_id": "entry", "observed_at_ms": close,
            "signal": {
                "id": format!("BTC:{open}:LONG"), "market": "BTC", "direction": "long",
                "candle_open_time": open, "candle_close_time": close, "entry_interval_ms": ENTRY_INTERVAL,
                "stop_loss": {"price": 90.0}
            },
            "quote": {"bid": "99", "ask": "100", "bid_size": "10", "ask_size": "10"}
        }),
        json!({"event": "pause", "paused": true}),
        json!({"event": "advance_time", "now_ms": wake_at}),
    ];
    let PaperEvent::Start(settings) = serde_json::from_value(start.clone()).unwrap() else {
        panic!("start fixture must configure the session");
    };
    let (config, strategy) = settings.build().unwrap();
    let mut clock = EventClock::default();
    let session = PaperSession::new(
        Arc::new(PaperRuntime::new(config).unwrap()),
        strategy,
        &mut clock,
    );
    let mut direct = Vec::new();
    for event in &events {
        let response = session
            .dispatch(
                serde_json::from_value(event.clone()).unwrap(),
                &mut clock,
                |_| Ok(()),
            )
            .await
            .unwrap();
        direct.push(response);
    }

    let inputs: Vec<_> = std::iter::once(start).chain(events).collect();
    let output = run_paper_cli(&path, &inputs);
    let responses: Vec<Value> = output
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(responses, direct);
    assert_eq!(clock.now(), Some(wake_at));
    assert!(direct
        .iter()
        .any(|response| response["outcome"]["outcome"] == "entry_filled"));
    let timer = direct.last().unwrap().get("timer").unwrap();
    assert_eq!(timer["wakeup"]["trigger"], "watchdog");
    let on_disk: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(
        on_disk["risk"]["events"],
        json!(session.runtime().journal_events())
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn paper_cli_entrypoint_restarts_and_dedupes_duplicate_signal() {
    let state_path =
        std::env::temp_dir().join(format!("roboperp-paper-state-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&state_path);
    let start = paper_cli_start();
    let open = PAPER_ENTRY_OPEN;
    let close = PAPER_ENTRY_CLOSE;
    let candle = serde_json::json!({
        "event": "candle", "timeframe": "15m",
        "open_time": open, "close_time": close,
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0,
        "observed_at_ms": close
    });
    let mut candle_with_volume = candle.clone();
    candle_with_volume["volume"] = serde_json::json!("12.345");
    let signal = serde_json::json!({
        "event": "signal", "event_id": "entry-1",
        "signal": {
            "id": format!("BTC:{open}:LONG"), "market": "BTC",
            "direction": "long", "candle_open_time": open, "candle_close_time": close,
            "entry_interval_ms": ENTRY_INTERVAL, "atr": null,
            "stop_loss": {"price": 90.0}, "take_profit": null
        },
        "quote": {"bid": "99", "ask": "100", "bid_size": "10", "ask_size": "10"},
        "observed_at_ms": close
    });
    let first = run_paper_cli(
        &state_path,
        &[start.clone(), candle_with_volume, signal.clone()],
    );
    assert!(first.contains("entry_filled"), "stdout: {first}");
    // Restart from durable state and deliver the same signal again.
    let second = run_paper_cli(&state_path, &[start, candle, signal]);
    assert!(second.contains("entry_filled"), "stdout: {second}");
    let state = std::fs::read_to_string(&state_path).unwrap();
    let state: serde_json::Value = serde_json::from_str(&state).unwrap();
    assert_eq!(
        state.pointer("/candles_by_timeframe/15m/0/volume"),
        Some(&serde_json::json!("12.345"))
    );
    let open_events = state["risk"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["event_type"] == "Open")
        .count();
    assert_eq!(open_events, 1);
    let _ = std::fs::remove_file(&state_path);
}

#[test]
fn paper_cli_watchdog_runs_while_stdin_is_open_and_quiet() {
    let executable = env!("CARGO_BIN_EXE_roboperp-bot");
    let mut child = Command::new(executable)
        .args(["--mode", "paper", "--listen", "127.0.0.1:0"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut start = paper_cli_start();
    start["schedule"]["watchdog_interval_ms"] = serde_json::json!(500);
    let at = PAPER_ENTRY_CLOSE;
    let candle = serde_json::json!({
        "event": "candle", "timeframe": "15m", "open_time": PAPER_ENTRY_OPEN, "close_time": at, "observed_at_ms": at,
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0,
    });
    let signal = serde_json::json!({
        "event": "signal", "event_id": "entry",
        "observed_at_ms": at,
        "signal": {
            "id": format!("BTC:{PAPER_ENTRY_OPEN}:LONG"), "market": "BTC", "direction": "long",
            "candle_open_time": PAPER_ENTRY_OPEN, "candle_close_time": at, "entry_interval_ms": ENTRY_INTERVAL,
            "atr": null, "stop_loss": {"price": 90.0}, "take_profit": null,
        },
        "quote": {"bid": "99", "ask": "100", "bid_size": "10", "ask_size": "10"}
    });
    let mut input = child.stdin.take().unwrap();
    for event in [
        start,
        candle,
        signal,
        serde_json::json!({"event": "pause", "paused": true}),
    ] {
        writeln!(input, "{event}").unwrap();
    }
    input.flush().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (results, received) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
        {
            let response: serde_json::Value = serde_json::from_str(&line).unwrap();
            if response["event"] == "wakeup" {
                results.send(response).unwrap();
                break;
            }
        }
    });
    let wakeup = received.recv_timeout(std::time::Duration::from_secs(8));
    drop(input);
    let output = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let wakeup = wakeup.expect("watchdog should produce a response while stdin remains open");
    assert_eq!(wakeup["wakeup"]["trigger"], "watchdog");
    assert_eq!(wakeup["action"]["outcome"]["outcome"], "hold");
}

#[test]
fn paper_cli_runs_a_fifteen_minute_strategy_and_funding_timers_while_paused() {
    let path = std::env::temp_dir().join(format!(
        "roboperp-strategy-state-{}.json",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let mut start = paper_cli_start();
    start["risk"]["slippage_bps"] = serde_json::json!(2.0);
    start["paper"]["slippage_bps"] = serde_json::json!(2.0);
    let trend_interval = 3 * ENTRY_INTERVAL;
    start["strategy"] = serde_json::json!({
        "fast_period": 20, "slow_period": 50, "signal_period": 20, "atr_period": 14,
        "trend_interval_ms": trend_interval,
        "execution": {
            "stop_atr_multiple": 1.0, "target_r_multiple": 2.0,
            "entry_history_bars": 120, "trend_history_bars": 200,
        },
    });
    let settlement = NOW + 3_600_000;
    let entry_close = settlement - ENTRY_INTERVAL;
    let trend_close = entry_close.div_euclid(trend_interval) * trend_interval;
    let candle = |timeframe: &str,
                  close_time: i64,
                  interval: i64,
                  open: f64,
                  high: f64,
                  low: f64,
                  close: f64| {
        serde_json::json!({
            "event": "candle", "timeframe": timeframe,
            "open_time": close_time - interval, "close_time": close_time, "observed_at_ms": close_time,
            "open": open, "high": high, "low": low, "close": close,
        })
    };
    let mut series = vec![start.clone()];
    for index in 0..200 {
        let price = 100.0 + f64::from(index) * 0.1;
        let time = trend_close - i64::from(199 - index) * trend_interval;
        series.push(candle(
            "45m",
            time,
            trend_interval,
            price,
            price + 1.0,
            price - 1.0,
            price,
        ));
    }
    for index in 0..120 {
        let price = 100.0 + f64::from(index) * 0.1;
        let low = if index == 118 { 100.0 } else { price - 1.0 };
        let close = if index == 119 { 113.8 } else { price };
        let time = entry_close - i64::from(119 - index) * ENTRY_INTERVAL;
        series.push(candle(
            "15m",
            time,
            ENTRY_INTERVAL,
            price,
            close + 1.0,
            low,
            close,
        ));
    }
    let book = |event_id, at_ms, bid, ask| {
        serde_json::json!({
            "event": "book", "event_id": event_id, "observed_at_ms": at_ms,
            "quote": {"bid": bid, "ask": ask, "bid_size": "10", "ask_size": "10"}
        })
    };
    let entry_book = book("entry-book", entry_close, "113", "114");
    series.push(entry_book.clone());
    series.push(serde_json::json!({"event": "pause", "paused": true}));
    series.push(serde_json::json!({"event": "advance_time", "now_ms": entry_close + 30_000}));
    let mut thin_book = book("thin-book", entry_close + 60_000, "113", "114");
    thin_book["quote"]["bid_size"] = serde_json::json!("0.000001");
    series.push(thin_book);
    for time in [
        entry_close + PROTECTION_INTERVAL,
        entry_close + 2 * PROTECTION_INTERVAL,
    ] {
        series.push(candle(
            "5m",
            time,
            PROTECTION_INTERVAL,
            115.0,
            116.0,
            114.0,
            115.0,
        ));
    }
    let forecast_at = settlement - 90_000;
    let mut forecast = book("preview-book", forecast_at, "114", "115");
    forecast["funding"] = serde_json::json!({
        "mark_price": "115", "funding_rate": "0", "direction": "long",
        "observed_at_ms": forecast_at, "next_settlement_ms": settlement
    });
    series.push(forecast);
    series.push(serde_json::json!({"event": "advance_time", "now_ms": settlement - 60_000}));
    series.push(candle(
        "5m",
        settlement,
        PROTECTION_INTERVAL,
        115.0,
        116.0,
        114.0,
        115.0,
    ));
    let settlement_book = book("settlement-book", settlement, "114", "115");
    series.push(settlement_book.clone());
    let rate = serde_json::json!({"event": "funding_rate", "time": settlement, "rate": "0.01"});
    series.push(rate.clone());
    let funding_tick = serde_json::json!({"event": "advance_time", "now_ms": settlement + 60_000});
    series.push(funding_tick.clone());
    let output = run_paper_cli(&path, &series);
    assert!(output.contains("entry_filled"), "{output}");
    assert!(output.contains("watchdog"), "{output}");
    assert!(
        output.contains("\"event_id\":\"thin-book\",\"outcome\":{\"outcome\":\"hold\"}"),
        "{output}"
    );
    assert!(
        !output.contains("insufficient closing-side liquidity"),
        "{output}"
    );
    assert!(output.contains("before_funding"), "{output}");
    assert!(output.contains("funding_check"), "{output}");
    assert_eq!(output.matches("risk_reduce").count(), 1);
    let saved: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let events = saved["risk"]["events"].as_array().unwrap();
    let [open, reduction] = events.as_slice() else {
        panic!("expected an entry and one reduction: {events:?}")
    };
    assert_eq!(open["event_type"], "Open");
    let opening: journal::JournalEvent = serde_json::from_value(open.clone()).unwrap();
    let expected_target = opening.price + (opening.price - opening.stop) * Decimal::from(2);
    assert!((opening.target.unwrap() - expected_target).abs() < Decimal::new(1, 8));
    assert_eq!(reduction["event_type"], "Reduce");
    assert_eq!(
        reduction["exit_price_source"],
        serde_json::json!(journal::ExitPriceSource::VenueFill)
    );
    assert_eq!(saved["risk"]["funding"].as_array().unwrap().len(), 1);
    assert_eq!(saved["paused"], true);

    // Restore while paused, redeliver the funding and the same logical timer,
    // then observe the stop's five-minute candle without sending a book event.
    let stop_time = settlement + PROTECTION_INTERVAL;
    let stop_candle = candle(
        "5m",
        stop_time,
        PROTECTION_INTERVAL,
        115.0,
        116.0,
        100.0,
        110.0,
    );
    let output = run_paper_cli(&path, &[start, rate, funding_tick, stop_candle]);
    assert!(output.contains("protective_settled"), "{output}");
    let saved: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let events = saved["risk"]["events"].as_array().unwrap();
    let [_, reduction, stop] = events.as_slice() else {
        panic!("expected one fill of each kind: {events:?}")
    };
    assert_eq!(stop["event_type"], "Close");
    assert_eq!(
        stop["exit_price_source"],
        serde_json::json!(journal::ExitPriceSource::TradeOhlc)
    );
    assert_eq!(stop["quantity"], reduction["position"]["quantity"]);
    assert_eq!(saved["risk"]["funding"].as_array().unwrap().len(), 1);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn cadence_metrics_compare_both_schedules_through_the_same_horizon() {
    use roboperp_bot::cadence::measure_cadence;
    let mut config = paper_runtime_config();
    config.paper.exit_slippage_bps = 10.0;
    config.paper.slippage_bps = 10.0;
    config.risk.slippage_bps = 10.0;
    config.paper.fee_bps = 4.5;
    config.risk.fee_bps = 4.5;
    let event_driven = PaperRuntime::new(config.clone()).unwrap();
    let candle_only = PaperRuntime::new(config.clone()).unwrap();
    for runtime in [&event_driven, &candle_only] {
        assert!(matches!(
            open_paper_trade(runtime).await,
            PaperActionOutcome::EntryFilled { .. }
        ));
    }
    let observations = [
        (PAPER_ENTRY_CLOSE + 60_000, paper_quote(80, 81), None),
        (
            PAPER_ENTRY_CLOSE + PROTECTION_INTERVAL,
            paper_quote(95, 96),
            Some(80.0),
        ),
        (
            PAPER_ENTRY_CLOSE + 2 * PROTECTION_INTERVAL,
            paper_quote(97, 98),
            Some(94.0),
        ),
        (
            PAPER_ENTRY_CLOSE + ENTRY_INTERVAL,
            paper_quote(100, 101),
            Some(96.0),
        ),
    ];
    for (time, quote, low) in observations {
        for runtime in [&event_driven, &candle_only] {
            if let Some(low) = low {
                runtime
                    .feed_candle(
                        "5m",
                        Candle {
                            open_time: time - PROTECTION_INTERVAL,
                            close_time: time,
                            open: 100.0,
                            high: 101.0,
                            low,
                            close: 100.0,
                        },
                        time,
                    )
                    .unwrap();
            }
        }
        let event_id = format!("observation:{time}");
        event_driven
            .on_book(&event_id, &quote, time, None)
            .await
            .unwrap();
        candle_only
            .on_book_at_cadence(
                &event_id,
                &quote,
                time,
                None,
                (time % ENTRY_INTERVAL == 0).then_some(RiskTrigger::CandleClosed),
            )
            .await
            .unwrap();
    }
    let measure = |schedule, runtime: &PaperRuntime| {
        let persisted = RiskRuntime::restore(
            &config.bot_name,
            &config.network,
            &config.market,
            Mode::Paper,
            config.risk.clone(),
            config.max_data_age_ms,
            PerpetualRisk::CONTRACT.id,
            runtime.persisted_risk(),
        )
        .unwrap();
        measure_cadence(schedule, &persisted).unwrap()
    };
    let event = measure("event_driven", &event_driven);
    let candle = measure("candle_close", &candle_only);
    assert_eq!(
        (event.entries, event.closes, event.reductions),
        (candle.entries, candle.closes, candle.reductions)
    );
    assert_eq!(event.closes, 1);
    assert!(event.risk_exits > candle.risk_exits);
    assert!(event.risk_budget_overshoot > candle.risk_budget_overshoot);
    assert!(event.realized_slippage > Decimal::ZERO);
    assert!(candle.realized_slippage > Decimal::ZERO);
    assert!(event.fees < candle.fees);
    assert_eq!(event.settled_funding, candle.settled_funding);
    assert_eq!(
        event_driven.observation_time(),
        candle_only.observation_time()
    );
}

#[tokio::test]
async fn controller_router_exercises_health_live_play_pause_settings_and_portfolio() {
    use roboperp_bot::controller_http::ControllerRouter;
    let paper = Arc::new(PaperRuntime::new(paper_runtime_config()).unwrap());
    let settings = serde_json::json!({
        "market": "BTC",
        "risk": {"riskPerTrade": 0.01},
        "execution": {"mode": "paper"}
    });
    let router = ControllerRouter::new("paperbot", settings.clone(), None, Some(paper.clone()));
    router.update_effective_state(serde_json::json!({
        "entriesAllowed": true,
        "health": {"ready": true, "verifiedExposure": {"snapshot": {"status": "FLAT"}}}
    }));
    router.update_portfolio(serde_json::json!({"allowed": true, "reason": "ok"}));
    let (status, health) = router.handle("GET", "/health", None, NOW).await;
    assert_eq!(status, 200);
    assert_eq!(health["health"]["live"], serde_json::json!(true));
    assert_eq!(
        health["health"]["verifiedExposure"]["snapshot"]["status"],
        serde_json::json!("FLAT")
    );
    let (status, live) = router.handle("GET", "/live", None, NOW).await;
    assert_eq!(status, 200);
    assert_eq!(live["live"], serde_json::json!(true));
    let (status, portfolio) = router.handle("GET", "/status.portfolio", None, NOW).await;
    assert_eq!(status, 200);
    assert_eq!(portfolio["portfolio"]["allowed"], serde_json::json!(true));

    let (status, _) = router.handle("POST", "/stop", None, NOW).await;
    assert_eq!(status, 200);
    assert!(paper.entries_paused());
    let (status, _) = router.handle("POST", "/start", None, NOW).await;
    assert_eq!(status, 200);
    assert!(!paper.entries_paused());

    let (status, current) = router.handle("GET", "/settings", None, NOW).await;
    assert_eq!(status, 200);
    assert_eq!(current["settings"], settings);
    // Exchange-provided read-only values cannot be overwritten.
    let (status, _) = router
        .handle(
            "PUT",
            "/settings",
            Some(&serde_json::json!({
                "original": settings,
                "settings": {"market": "BTC", "funding": {"rate": "0"}}
            })),
            NOW,
        )
        .await;
    assert_eq!(status, 400);
    // A stale original snapshot is rejected.
    let (status, _) = router
        .handle(
            "PUT",
            "/settings",
            Some(&serde_json::json!({
                "original": {"market": "ETH"},
                "settings": {"market": "BTC"}
            })),
            NOW,
        )
        .await;
    assert_eq!(status, 409);
    let replacement = serde_json::json!({
        "market": "BTC",
        "risk": {"riskPerTrade": 0.02},
        "execution": {"mode": "paper"}
    });
    let (status, saved) = router
        .handle(
            "PUT",
            "/settings",
            Some(&serde_json::json!({"original": settings, "settings": replacement})),
            NOW,
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(saved["settings"], replacement);
    // Reusing the old snapshot now conflicts.
    let (status, _) = router
        .handle(
            "PUT",
            "/settings",
            Some(&serde_json::json!({"original": settings, "settings": replacement})),
            NOW,
        )
        .await;
    assert_eq!(status, 409);
}

#[tokio::test]
async fn controller_start_does_not_override_a_daily_loss_pause() {
    use roboperp_bot::controller_http::ControllerRouter;
    let paper = Arc::new(PaperRuntime::new(paper_runtime_config()).unwrap());
    let router =
        ControllerRouter::new("paperbot", serde_json::json!({}), None, Some(paper.clone()));
    assert!(matches!(
        open_paper_trade(&paper).await,
        PaperActionOutcome::EntryFilled { .. }
    ));
    let now = PAPER_ENTRY_CLOSE + 1;
    router.handle("POST", "/stop", None, now).await;
    let review = paper
        .on_book("daily-loss", &paper_quote(75, 76), now, None)
        .await
        .unwrap();
    assert!(matches!(
        review.outcome,
        PaperActionOutcome::RiskClose { .. }
    ));
    let (_, start) = router.handle("POST", "/start", None, now).await;
    let (_, health) = router.handle("GET", "/health", None, now).await;
    assert_eq!(start["entriesAllowed"], false);
    assert_eq!(health["entriesAllowed"], false);
    assert_eq!(health["pauseReason"], "daily_loss_limit");
}

#[test]
fn controller_http_server_is_active_and_serves_health_live_play_pause() {
    use roboperp_bot::controller_http::{spawn_controller_server, ControllerRouter};
    use std::io::{Read, Write};
    let paper = Arc::new(PaperRuntime::new(paper_runtime_config()).unwrap());
    let router = Arc::new(ControllerRouter::new(
        "paperbot",
        serde_json::json!({"market": "BTC"}),
        None,
        Some(paper.clone()),
    ));
    router.update_effective_state(serde_json::json!({
        "entriesAllowed": true,
        "health": {"ready": true, "state": "READY"}
    }));
    let mut server = spawn_controller_server("127.0.0.1:0", router).unwrap();
    let address = server.address();
    let request = |method: &str, path: &str| -> String {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };
    let live = request("GET", "/live");
    assert!(live.starts_with("HTTP/1.1 200"), "{live}");
    assert!(live.contains("\"live\":true"), "{live}");
    let health = request("GET", "/health");
    assert!(health.starts_with("HTTP/1.1 200"), "{health}");
    assert!(health.contains("\"ready\":true"), "{health}");
    let stop = request("POST", "/stop");
    assert!(stop.starts_with("HTTP/1.1 200"), "{stop}");
    assert!(stop.contains("\"stopped\":true"), "{stop}");
    assert!(paper.entries_paused());
    let health = request("GET", "/health");
    assert!(health.contains("\"entriesAllowed\":false"), "{health}");
    assert!(health.contains("\"ready\":false"), "{health}");
    assert!(
        health.contains("\"pauseReason\":\"controller_stop\""),
        "{health}"
    );
    let start = request("POST", "/start");
    assert!(start.starts_with("HTTP/1.1 200"), "{start}");
    assert!(!paper.entries_paused());
    let health = request("GET", "/health");
    assert!(health.contains("\"entriesAllowed\":true"), "{health}");
    // Invalid JSON body is rejected with 400 by the axum adapter.
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    write!(
        stream,
        "PUT /settings HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: 7\r\nConnection: close\r\n\r\n{{bad-js"
    )
    .unwrap();
    let mut invalid = String::new();
    stream.read_to_string(&mut invalid).unwrap();
    assert!(invalid.starts_with("HTTP/1.1 400"), "{invalid}");
    assert!(invalid.contains("invalid_json"), "{invalid}");
    server.shutdown();
}

#[tokio::test]
async fn paper_runtime_reduces_on_thin_book_when_position_exceeds_ioc_band_and_displayed_depth() {
    let mut config = paper_runtime_config();
    config.risk.slippage_bps = 2.0;
    config.risk.thin_book_bps = 200.0;
    config.paper.slippage_bps = 2.0;
    let runtime = PaperRuntime::new(config).unwrap();
    let PaperActionOutcome::EntryFilled { fill: opened, .. } = open_paper_trade(&runtime).await
    else {
        panic!("expected paper entry fill");
    };
    let band_depth = Decimal::new(25, 2);
    let deep_depth = Decimal::new(1, 1);
    assert!(opened.quantity > band_depth + deep_depth);

    // Only 0.25 BTC is inside the 2 bps IOC band at 90.5, and total displayed
    // depth (0.25 + 0.10 = 0.35 BTC) is still smaller than the open trade.
    // The pessimistic close estimate triggers a risk exit (not Reconcile), and
    // only the 0.25 BTC executable inside the IOC band fills on this snapshot.
    let thin_quote = MarketQuote {
        bid: Decimal::new(905, 1),
        ask: Decimal::from(91),
        bid_size: band_depth,
        ask_size: Decimal::ONE,
        bid_levels: Some(vec![
            domain::model::BookLevel {
                price: Decimal::new(905, 1),
                size: band_depth,
            },
            domain::model::BookLevel {
                price: Decimal::from(89),
                size: deep_depth,
            },
        ]),
        ask_levels: None,
    };
    let result = runtime
        .on_book(
            "thin-loss-book",
            &thin_quote,
            PAPER_ENTRY_CLOSE + 1_000,
            None,
        )
        .await
        .unwrap();
    let PaperActionOutcome::RiskReduce {
        residual_quantity,
        fill,
        ..
    } = result.outcome
    else {
        panic!(
            "expected RiskReduce instead of Reconcile, got {:?}",
            result.outcome
        );
    };
    assert_eq!(fill.quantity, band_depth);
    assert_eq!(residual_quantity, opened.quantity - band_depth);
    assert_eq!(runtime.journal_events().len(), 2);
}
