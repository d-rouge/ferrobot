//! Reproducible hostile-input sweep for the risk, journal, paper and safety paths.
//!
//! Each case must return `Ok(())` without panicking. A panic is caught and
//! reported with the fixture name so the CI check fails loudly.

use std::panic::{catch_unwind, AssertUnwindSafe};

use domain::model::{BookLevel as DomainBookLevel, Direction, Timestamp};
use domain::trace::Mode;
use domain::Decimal;
use journal::{replay, EventType, ExitReason, JournalEvent, OpenPosition};
use paper_venue::{BookLevel, Candle, FundingEntry, LedgerPosition, MarketQuote};
use risk_engine::{
    conservative_funding_debit_per_unit, evaluate_account_risk_at, executable_close_price,
    AccountRiskLimits, Direction as RiskDirection, PerpetualRisk, PortfolioSnapshot,
    ReservationTotals, RiskConfig, RiskQuote, RiskSignal, RiskState, StopLoss,
};
use safety::{classify, ClassifyInput};

fn check(condition: bool, fixture: &str, detail: &str) -> Result<(), String> {
    if condition {
        Ok(())
    } else {
        Err(format!("{fixture}: {detail}"))
    }
}

fn risk_config() -> RiskConfig {
    RiskConfig {
        market: "BTC".into(),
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
    }
}

fn malformed_risk_config() -> Result<(), String> {
    for hostile in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0] {
        let mut config = risk_config();
        config.fee_bps = hostile;
        if PerpetualRisk::new(config, 3_000).is_ok() {
            return Err(format!("non-finite fee limit accepted: {hostile}"));
        }
    }
    for hostile in [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -1.0,
        0.0,
        1e-300,
        10_000.0,
    ] {
        let mut config = risk_config();
        config.thin_book_bps = hostile;
        if PerpetualRisk::new(config, 3_000).is_ok() {
            return Err(format!("invalid thin-book margin accepted: {hostile}"));
        }
    }
    for hostile in [
        -1_i64,
        i64::MIN,
        risk_engine::MAX_CLOCK_SKEW_LIMIT_MS + 1,
        i64::MAX,
    ] {
        let mut config = risk_config();
        config.max_clock_skew_ms = hostile;
        if PerpetualRisk::new(config, 3_000).is_ok() {
            return Err(format!(
                "out-of-range clock-skew tolerance accepted: {hostile}"
            ));
        }
    }
    for hostile in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 10_000.0] {
        let mut config = risk_config();
        config.stop_gap_bps = hostile;
        if PerpetualRisk::new(config, 3_000).is_ok() {
            return Err(format!("invalid stop-gap margin accepted: {hostile}"));
        }
    }
    for hostile in [0_i64, -1, risk_engine::MAX_DATA_AGE_MS + 1, i64::MAX] {
        if PerpetualRisk::new(risk_config(), hostile).is_ok() {
            return Err(format!("out-of-range max_data_age_ms accepted: {hostile}"));
        }
    }
    let mut zero_skew = risk_config();
    zero_skew.max_clock_skew_ms = 0;
    if PerpetualRisk::new(zero_skew, 3_000).is_err() {
        return Err("zero clock-skew tolerance must be accepted".into());
    }
    check(true, "malformed_risk_config", "ok")
}

fn malformed_entry_snapshot() -> Result<(), String> {
    let policy = match PerpetualRisk::new(risk_config(), 3_000) {
        Ok(policy) => policy,
        Err(error) => return Err(error.to_string()),
    };
    let signal = RiskSignal {
        id: "BTC:1799999700000:LONG".into(),
        market: "BTC".into(),
        direction: RiskDirection::Long,
        candle_open_time: 1_799_999_700_000,
        candle_close_time: 1_800_000_000_000,
        entry_interval_ms: 300_000,
        atr: Some(f64::NAN),
        stop_loss: StopLoss::Price(f64::NAN),
        take_profit: None,
    };
    let quote = RiskQuote {
        market: Some("BTC".into()),
        sz_decimals: Some(5),
        timestamp: 1_800_000_000_000,
        bid: f64::NAN,
        ask: f64::INFINITY,
        bid_size: -1.0,
        ask_size: f64::NAN,
    };
    let state = RiskState {
        balance: f64::NAN,
        position: None,
        opened_at: Vec::new(),
        closed_trades: Vec::new(),
        processed_signals: Vec::new(),
        last_closed_at: Some(i64::MAX),
        peak_balance: Some(f64::INFINITY),
        capital_usd: Some(f64::NAN),
    };
    let outcome = policy.review_entry(&risk_engine::EntryReview {
        now_ms: i64::MAX,
        signal,
        quote,
        state,
        day: match risk_engine::RiskDay::open(
            0,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        ) {
            Ok(day) => day,
            Err(error) => return Err(error.to_string()),
        },
        equity: Decimal::MAX,
        net_transfers: Decimal::MAX,
        unreleased_surplus: Decimal::MAX,
        venue_available_margin: Decimal::MAX,
        next_funding_debit_per_unit: Decimal::MAX,
        entries_paused: false,
        action_pending: false,
    });
    let failed_closed = match outcome {
        Err(_) => true,
        Ok(assessment) => !matches!(
            assessment.decision,
            risk_engine::RiskDecision::Allowed { .. }
        ),
    };
    check(
        failed_closed,
        "malformed_entry_snapshot",
        "must fail closed",
    )
}

fn portfolio_overflow_and_nan_limits() -> Result<(), String> {
    let snapshot = PortfolioSnapshot {
        account_value_usd: 10_000.0,
        margin_used_usd: f64::NAN,
        notional_usd: f64::INFINITY,
        unrealized_pnl_usd: 0.0,
        open_positions: u32::MAX,
        source: domain::trace::AccountSource::Venue,
        as_of: i64::MAX,
    };
    let reservations = ReservationTotals {
        count: u32::MAX,
        notional_usd: f64::NAN,
        margin_usd: f64::INFINITY,
    };
    let limits = AccountRiskLimits {
        max_notional_usd: f64::NAN,
        max_margin_utilization: f64::NAN,
        max_open_positions: u32::MAX,
        max_daily_loss_pct: f64::NAN,
    };
    let decision = evaluate_account_risk_at(
        &snapshot,
        &reservations,
        f64::NAN,
        f64::INFINITY,
        &limits,
        Some(f64::NAN),
        f64::NAN,
        snapshot.as_of,
        0,
        risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
    );
    check(
        matches!(decision, risk_engine::PortfolioDecision::Blocked { .. }),
        "portfolio_overflow_and_nan_limits",
        "must reject",
    )
}

fn malformed_book_and_funding_inputs() -> Result<(), String> {
    let quote = domain::model::MarketQuote {
        bid: Decimal::from(100),
        ask: Decimal::from(101),
        bid_size: Decimal::from(1),
        ask_size: Decimal::from(1),
        bid_levels: Some(vec![DomainBookLevel {
            price: Decimal::from(-1),
            size: Decimal::from(1),
        }]),
        ask_levels: None,
    };
    check(
        executable_close_price(&quote, RiskDirection::Long, Decimal::from(1), 2.0, 100.0).is_err(),
        "malformed_book_and_funding_inputs",
        "negative book level accepted",
    )?;
    check(
        executable_close_price(&quote, RiskDirection::Long, Decimal::ZERO, f64::NAN, 100.0)
            .is_err(),
        "malformed_book_and_funding_inputs",
        "invalid close request accepted",
    )?;
    let valid_quote = domain::model::MarketQuote {
        bid: Decimal::from(100),
        ask: Decimal::from(101),
        bid_size: Decimal::ZERO,
        ask_size: Decimal::ONE,
        bid_levels: None,
        ask_levels: None,
    };
    for hostile in [f64::NAN, f64::INFINITY, -1.0, 0.0, 1e-300, 10_000.0] {
        check(
            executable_close_price(
                &valid_quote,
                RiskDirection::Long,
                Decimal::ONE,
                2.0,
                hostile,
            )
            .is_err(),
            "malformed_book_and_funding_inputs",
            "invalid thin-book margin accepted",
        )?;
    }
    check(
        conservative_funding_debit_per_unit(Decimal::from(100), Decimal::MAX, RiskDirection::Long)
            .is_err(),
        "malformed_book_and_funding_inputs",
        "non-finite funding accepted",
    )
}

fn malformed_paper_ioc_and_candle() -> Result<(), String> {
    let quote = MarketQuote {
        market: "BTC".into(),
        size_decimals: Some(5),
        timestamp: 0,
        bid: f64::NAN,
        ask: f64::INFINITY,
        bid_size: -1.0,
        ask_size: f64::NAN,
        bid_levels: Some(vec![BookLevel {
            price: f64::NAN,
            size: f64::INFINITY,
        }]),
        ask_levels: None,
    };
    check(
        paper_venue::execute_ioc(
            Direction::Long,
            &quote,
            f64::NAN,
            f64::NAN,
            f64::INFINITY,
            1,
            "hostile".into(),
        )
        .is_err(),
        "malformed_paper_ioc_and_candle",
        "malformed IOC accepted",
    )?;
    let position = LedgerPosition {
        trade_id: "t".into(),
        market: "BTC".into(),
        direction: Direction::Long,
        quantity: f64::NAN,
        entry_price: f64::INFINITY,
        opened_at: i64::MIN,
        size_decimals: Some(255),
        stop: f64::NAN,
        target: Some(f64::INFINITY),
        protection_generation: Some(u32::MAX),
        protection_evaluated_through: Some(i64::MAX),
        stop_client_order_id: "stop".into(),
        target_client_order_id: Some("target".into()),
    };
    let candle = Candle {
        open_time: i64::MAX,
        close_time: i64::MIN,
        open: f64::NAN,
        high: f64::NEG_INFINITY,
        low: f64::INFINITY,
        close: f64::NAN,
    };
    let fill = paper_venue::trigger_fill(&position, &candle, f64::NAN, f64::NAN, f64::NAN, 1);
    check(
        fill.is_err() || matches!(fill, Ok(None)),
        "malformed_paper_ioc_and_candle",
        "malformed trigger produced a fill",
    )?;
    let candles = [Candle {
        open_time: 0,
        close_time: 300_000,
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: f64::NAN,
    }];
    let history = [FundingEntry {
        time: 300_000,
        funding_rate: f64::INFINITY,
    }];
    check(
        paper_venue::funding_charges(Direction::Long, 0.1, 0, 0, 600_000, &history, &candles)
            .is_err(),
        "malformed_paper_ioc_and_candle",
        "malformed funding accepted",
    )
}

fn extreme_journal_balance() -> Result<(), String> {
    let position = OpenPosition {
        trade_id: "trade".into(),
        market: "BTC".into(),
        direction: Direction::Long,
        quantity: Decimal::ONE,
        entry_price: Decimal::from(100),
        entry_fee: Decimal::ZERO,
        size_decimals: Some(5),
        stop: Decimal::from(90),
        target: None,
        opened_at: Timestamp(100),
        signal_candle_time: Timestamp(0),
        protection_generation: None,
        funding_settled_through: None,
        protection_evaluated_through: None,
    };
    let event = JournalEvent {
        bot_name: "corpus".into(),
        network: "testnet".into(),
        mode: Mode::Paper,
        trade_id: position.trade_id.clone(),
        market: position.market.clone(),
        direction: position.direction,
        event_id: "open".into(),
        event_type: EventType::Open,
        timestamp: position.opened_at,
        quote_timestamp: position.opened_at,
        signal_candle_time: position.signal_candle_time,
        bid: Decimal::from(99),
        ask: position.entry_price,
        price: position.entry_price,
        quantity: position.quantity,
        spread: Decimal::ONE,
        slippage: Decimal::ZERO,
        fee: position.entry_fee,
        balance: Decimal::MIN,
        stop: position.stop,
        target: position.target,
        reason: ExitReason::Signal,
        realized_pnl: None,
        funding: None,
        exit_price_source: None,
        trigger_candle: None,
        position: Some(position),
    };
    check(
        replay(&[event], Decimal::from(1000), &[], Timestamp(100)).is_err(),
        "extreme_journal_balance",
        "accepted a balance inconsistent with the opening execution",
    )
}

fn malformed_safety_inputs() -> Result<(), String> {
    let snapshot = classify(&ClassifyInput {
        venue_size: Some(f64::NAN),
        venue_error: None,
        ledger_available: true,
        journal_position: None,
        db_error: None,
        open_orders: None,
    });
    check(
        !snapshot.permits_entries(),
        "malformed_safety_inputs",
        "NaN exposure permits entries",
    )?;
    let legacy = classify(&ClassifyInput {
        venue_size: Some(0.1),
        venue_error: None,
        ledger_available: true,
        journal_position: Some(safety::LedgerPosition {
            quantity: 0.1,
            direction: Direction::Long,
            size_decimals: None,
            stop: 90.0,
            target: None,
            stop_trigger: None,
            target_trigger: None,
            price_tick_size: None,
            protective_client_order_ids: vec!["stop".into()],
        }),
        db_error: None,
        open_orders: Some(Vec::new()),
    });
    check(
        !legacy.permits_entries(),
        "malformed_safety_inputs",
        "missing size precision permits entries",
    )
}

fn malformed_schedule_and_day() -> Result<(), String> {
    let schedules = [
        risk_engine::RiskSchedule {
            watchdog_interval_ms: 0,
            funding_lead_ms: 0,
        },
        risk_engine::RiskSchedule {
            watchdog_interval_ms: i64::MAX,
            funding_lead_ms: -1,
        },
        risk_engine::RiskSchedule {
            watchdog_interval_ms: 1,
            funding_lead_ms: 0,
        },
    ];
    for schedule in schedules {
        let result = schedule.next_wakeup(i64::MAX, i64::MAX, Some(i64::MAX - 1), Some(-1));
        check(
            result.is_err(),
            "malformed_schedule_and_day",
            "invalid schedule accepted",
        )?;
    }
    check(
        risk_engine::RiskDay::open(
            i64::MAX,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        )
        .is_err(),
        "malformed_schedule_and_day",
        "invalid UTC day accepted",
    )?;
    check(
        risk_engine::RiskDay::open(0, Decimal::from(1000), Decimal::ZERO, Decimal::ZERO).is_err(),
        "malformed_schedule_and_day",
        "zero allocation accepted",
    )
}

fn malformed_paper_exit_quantity() -> Result<(), String> {
    for ratio in [f64::NAN, f64::INFINITY, -1.0, 0.0] {
        check(
            paper_venue::paper_exit_quantity(1.0, Some(5), Some(0), ratio).is_err(),
            "malformed_paper_exit_quantity",
            "invalid partial exit ratio accepted",
        )?;
    }
    let ok = paper_venue::paper_exit_quantity(1.0, Some(255), Some(0), 0.5);
    check(
        ok.is_ok() || ok.is_err(),
        "malformed_paper_exit_quantity",
        "hostile precision must not panic",
    )?;
    check(
        paper_venue::paper_exit_quantity(1.0, None, Some(0), 0.5).is_err(),
        "malformed_paper_exit_quantity",
        "missing size precision was accepted",
    )
}

type HostileCase = fn() -> Result<(), String>;

pub fn run() -> Result<usize, String> {
    let cases: [(&str, HostileCase); 9] = [
        ("malformed_risk_config", malformed_risk_config),
        ("malformed_entry_snapshot", malformed_entry_snapshot),
        (
            "portfolio_overflow_and_nan_limits",
            portfolio_overflow_and_nan_limits,
        ),
        (
            "malformed_book_and_funding_inputs",
            malformed_book_and_funding_inputs,
        ),
        (
            "malformed_paper_ioc_and_candle",
            malformed_paper_ioc_and_candle,
        ),
        ("extreme_journal_balance", extreme_journal_balance),
        ("malformed_safety_inputs", malformed_safety_inputs),
        ("malformed_schedule_and_day", malformed_schedule_and_day),
        (
            "malformed_paper_exit_quantity",
            malformed_paper_exit_quantity,
        ),
    ];
    for (name, case) in cases {
        match catch_unwind(AssertUnwindSafe(case)) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(format!("{name}: panicked")),
        }
    }
    Ok(cases.len())
}
