//! Reproducible hostile-input sweep for risk, journal, paper, safety and indicators.
//!
//! Each case must return `Ok(())` without panicking. A panic is caught and
//! reported with the fixture name so the CI check fails loudly.

use std::panic::{catch_unwind, AssertUnwindSafe};

use audit::{AuditError, AuditRecord, AuditScope, AuditSpool, SpoolConfig};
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
use strategies::indicators::{
    ema, AdxV1, BollingerParams, BollingerV1, ChopV1, EmaV1, Indicator, IndicatorError, Period,
    RmaV1, RsiV1, SmaV1, StdevV1, TrV1, VolumeSmaV1, VwapParams, VwapV1,
};
use strategies::primitives::{ChangeV1, Lookback, PivotParams, SessionAnchor, SessionV1, SumV1};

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
        exit_evidence: None,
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

fn malformed_indicator_inputs() -> Result<(), String> {
    let fixture = "malformed_indicator_inputs";
    check(ema(&[1.0], 0) == [None], fixture, "zero-period EMA")?;
    for adversarial in [0, Period::MAX + 1, usize::MAX] {
        check(
            Period::new(adversarial) == Err(IndicatorError::InvalidPeriod(adversarial)),
            fixture,
            "out-of-range indicator period was accepted",
        )?;
    }
    let period = Period::new(1).map_err(|error| error.to_string())?;
    for input in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        check(
            EmaV1.batch(&[input], period) == Err(IndicatorError::NonFiniteInput),
            fixture,
            "non-finite indicator input was accepted",
        )?;
    }
    Ok(())
}

fn invalid_scalar_indicator_series() -> Result<(), String> {
    let fixture = "invalid_scalar_indicator_series";
    let period = Period::new(2).map_err(|error| error.to_string())?;
    for input in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let series = [1.0, input];
        let rejected = Err(IndicatorError::NonFiniteInput);
        check(
            SmaV1.batch(&series, period) == rejected
                && RmaV1.batch(&series, period) == rejected
                && StdevV1.batch(&series, period) == rejected,
            fixture,
            "non-finite scalar observation was accepted",
        )?;
    }
    let overflow = Err(IndicatorError::NonFiniteOutput);
    check(
        SmaV1.batch(&[f64::MAX, f64::MAX], period) == overflow
            && RmaV1.batch(&[f64::MAX, f64::MAX], period) == overflow
            && StdevV1.batch(&[1e200, 0.0], period) == overflow,
        fixture,
        "non-finite scalar output was accepted",
    )
}

fn invalid_range_and_band_inputs() -> Result<(), String> {
    let fixture = "invalid_range_and_band_inputs";
    let first = strategies::Candle {
        open_time: 0,
        close_time: 60_000,
        open: f64::MAX,
        high: f64::MAX,
        low: f64::MAX,
        close: f64::MAX,
        volume: None,
    };
    let second = strategies::Candle {
        open_time: 60_000,
        close_time: 120_000,
        open: -f64::MAX,
        high: -f64::MAX,
        low: -f64::MAX,
        close: -f64::MAX,
        volume: None,
    };
    check(
        TrV1.batch(&[first, second], ()) == Err(IndicatorError::NonFiniteOutput)
            && TrV1.batch(&[first, first], ()) == Err(IndicatorError::InvalidCandle),
        fixture,
        "true range accepted overflow or unordered candles",
    )?;
    let period = Period::new(2).map_err(|error| error.to_string())?;
    check(
        BollingerParams::new(period, f64::NAN) == Err(IndicatorError::InvalidMultiplier)
            && BollingerParams::new(period, f64::MAX) == Err(IndicatorError::InvalidMultiplier),
        fixture,
        "invalid multiplier was accepted",
    )?;
    let params = BollingerParams::new(period, 2.0).map_err(|error| error.to_string())?;
    check(
        BollingerV1.batch(&[1e200, 0.0], params) == Err(IndicatorError::NonFiniteOutput)
            && BollingerV1.batch(&[f64::NEG_INFINITY], params)
                == Err(IndicatorError::NonFiniteInput),
        fixture,
        "Bollinger accepted non-finite data or calculations",
    )
}

fn invalid_rsi_series() -> Result<(), String> {
    let fixture = "invalid_rsi_series";
    let period = Period::new(2).map_err(|error| error.to_string())?;
    for adversarial in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        check(
            RsiV1.batch(&[adversarial], period) == Err(IndicatorError::NonFiniteInput),
            fixture,
            "RSI accepted a non-finite observation during warmup",
        )?;
    }
    let overflow = Err(IndicatorError::NonFiniteOutput);
    check(
        RsiV1.batch(&[f64::MAX, -f64::MAX], period) == overflow
            && RsiV1.batch(&[0.0, -f64::MAX, 0.0, -f64::MAX], period) == overflow,
        fixture,
        "RSI accepted a non-finite change or smoothed average",
    )
}

fn invalid_adx_series() -> Result<(), String> {
    let fixture = "invalid_adx_series";
    let period = Period::new(1).map_err(|error| error.to_string())?;
    let first = strategies::Candle {
        open_time: 0,
        close_time: 60_000,
        open: 1.0,
        high: 1.0,
        low: 1.0,
        close: 1.0,
        volume: None,
    };
    let second = strategies::Candle {
        open_time: 60_000,
        close_time: 120_000,
        high: 1e307,
        ..first
    };
    check(
        AdxV1.batch(&[first, second], period) == Err(IndicatorError::NonFiniteOutput)
            && AdxV1.batch(&[first, first], period) == Err(IndicatorError::InvalidCandle)
            && AdxV1.batch(
                &[strategies::Candle {
                    volume: Some(f64::INFINITY),
                    ..first
                }],
                period,
            ) == Err(IndicatorError::NonFiniteInput),
        fixture,
        "ADX accepted overflow, unordered candles, or non-finite market data",
    )
}

fn invalid_chop_series() -> Result<(), String> {
    let fixture = "invalid_chop_series";
    let period = Period::new(2).map_err(|error| error.to_string())?;
    let first = strategies::Candle {
        open_time: 0,
        close_time: 60_000,
        open: 1.0,
        high: 1.0,
        low: 1.0,
        close: 1.0,
        volume: None,
    };
    let wide = strategies::Candle {
        open_time: 60_000,
        close_time: 120_000,
        high: 1e308,
        ..first
    };
    let next = strategies::Candle {
        open_time: 120_000,
        close_time: 180_000,
        ..wide
    };
    check(
        ChopV1.batch(&[first, wide, next], period) == Err(IndicatorError::NonFiniteOutput)
            && ChopV1.batch(&[first, first], period) == Err(IndicatorError::InvalidCandle)
            && ChopV1.batch(
                &[strategies::Candle {
                    close: f64::NAN,
                    ..first
                }],
                period,
            ) == Err(IndicatorError::NonFiniteInput),
        fixture,
        "CHOP accepted overflow, unordered candles, or non-finite prices",
    )
}

fn invalid_volume_series() -> Result<(), String> {
    let fixture = "invalid_volume_series";
    let period = Period::new(1).map_err(|error| error.to_string())?;
    let params = VwapParams::default();
    let first = strategies::Candle {
        open_time: 0,
        close_time: 60_000,
        open: 2.0,
        high: 2.0,
        low: 2.0,
        close: 2.0,
        volume: Some(1.0),
    };
    for (volume, error) in [
        (None, IndicatorError::MissingVolume),
        (Some(-1.0), IndicatorError::InvalidVolume),
        (Some(f64::INFINITY), IndicatorError::NonFiniteInput),
    ] {
        let invalid = strategies::Candle { volume, ..first };
        check(
            VwapV1.batch(&[invalid], params) == Err(error)
                && VolumeSmaV1.batch(&[invalid], period) == Err(error),
            fixture,
            "invalid candle volume was accepted",
        )?;
    }
    let gap = strategies::Candle {
        open_time: 120_000,
        close_time: 180_000,
        ..first
    };
    let overflow = strategies::Candle {
        volume: Some(f64::MAX),
        ..first
    };
    check(
        VwapV1.batch(&[first, gap], params) == Err(IndicatorError::InvalidCandle)
            && VwapV1.batch(&[overflow], params) == Err(IndicatorError::NonFiniteOutput),
        fixture,
        "VWAP accepted a gap or overflow",
    )
}

fn invalid_primitive_inputs() -> Result<(), String> {
    let fixture = "invalid_primitive_inputs";
    let period = Period::new(2).map_err(|error| error.to_string())?;
    let max = Lookback::new(Period::MAX).map_err(|error| error.to_string())?;
    let one = Lookback::new(1).map_err(|error| error.to_string())?;
    check(
        Lookback::new(usize::MAX) == Err(IndicatorError::InvalidLookback(usize::MAX))
            && PivotParams::new(max, max) == Err(IndicatorError::InvalidLookback(2 * Period::MAX)),
        fixture,
        "oversized primitive lookback was accepted",
    )?;
    check(
        SumV1.batch(&[Some(f64::MAX); 2], period) == Err(IndicatorError::NonFiniteOutput)
            && ChangeV1.batch(&[Some(-f64::MAX), Some(f64::MAX)], one)
                == Err(IndicatorError::NonFiniteOutput)
            && SumV1.batch(&[Some(f64::NAN)], period) == Err(IndicatorError::NonFiniteInput),
        fixture,
        "numeric primitive accepted non-finite arithmetic or input",
    )?;
    let invalid_time = strategies::Candle {
        open_time: i64::MAX - 1,
        close_time: i64::MAX,
        open: 1.0,
        high: 1.0,
        low: 1.0,
        close: 1.0,
        volume: None,
    };
    check(
        SessionV1.batch(&[invalid_time], SessionAnchor::UtcDay)
            == Err(IndicatorError::InvalidCandle),
        fixture,
        "invalid session timestamp was accepted",
    )
}

fn hostile_audit_inputs() -> Result<(), String> {
    let fixture = "hostile_audit_inputs";
    check(
        AuditRecord::from_json_line("{\"schema_version\":\"audit/v1\",\"record_id\":").is_err(),
        fixture,
        "truncated audit JSON was accepted",
    )?;
    let mut huge = String::from("{\"schema_version\":\"audit/v1\",\"record_id\":\"");
    huge.push_str(&"a".repeat(300 * 1024));
    huge.push_str("\"}");
    check(
        AuditRecord::from_json_line(&huge).is_err(),
        fixture,
        "oversized audit JSON string was accepted",
    )?;
    let scope = AuditScope {
        bot: "bot".into(),
        account_ref: "acct".into(),
        network: "testnet".into(),
        mode: Mode::Paper,
        market: "BTC".into(),
    };
    let record = AuditRecord::new(
        scope,
        1,
        1_000,
        1_000,
        1,
        audit::AuditEvent::ErrorClassified(audit::ErrorClassifiedRecord {
            shape: domain::trace::ErrorShape::Transport,
            classification: domain::trace::ErrorClass::Retryable,
            operation: "read".into(),
            message: "x".repeat(2_000),
            cause_chain: Vec::new(),
        }),
    );
    check(
        record.validate().is_err(),
        fixture,
        "oversized classified message was accepted",
    )?;
    let dir = std::env::temp_dir().join(format!("roboperp-audit-hostile-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).map_err(|e| format!("{fixture}: create temp dir: {e}"))?;
    let path = dir.join("spool.ndjson");
    std::fs::write(
        &path,
        "{\"schema_version\":\"audit/v1\",\"record_id\":\"broken",
    )
    .map_err(|e| format!("{fixture}: write temp spool: {e}"))?;
    let result = AuditSpool::open(&path, SpoolConfig::default());
    let _ = std::fs::remove_dir_all(&dir);
    check(
        matches!(result, Err(AuditError(_))),
        fixture,
        "truncated spool record was accepted",
    )
}

// Only the real paper entrypoint builds its Tokio runtime. A library
// call from a test runtime would hide disabled network I/O in the binary.
fn paper_regression(name: &str, library: bool) -> Result<(), String> {
    let mut command = std::process::Command::new("cargo");
    command.args(["test", "--locked", "--offline", "-p", "roboperp-bot"]);
    if library {
        command.arg("--lib");
    } else {
        command.args(["--test", "it"]);
    }
    let output = command
        .args([name, "--", "--exact"])
        .output()
        .map_err(|e| format!("paper regression {name}: {e}"))?;
    check(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        name,
        "paper regression missing or failed",
    )
}

fn hostile_paper_mongo_startup() -> Result<(), String> {
    paper_regression(
        "recorder::hostile_paper_mongo_startup_spools_without_driver_panics",
        false,
    )
}

fn hostile_paper_signal_timestamps() -> Result<(), String> {
    paper_regression(
        "hostile_paper_signal_extreme_candle_times_return_errors",
        false,
    )
}

fn hostile_paper_protection_generation() -> Result<(), String> {
    paper_regression(
        "paper_runtime::tests::hostile_protection_generation_cannot_wrap",
        true,
    )
}

type HostileCase = fn() -> Result<(), String>;

pub fn run() -> Result<usize, String> {
    let cases: &[(&str, HostileCase)] = &[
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
        ("malformed_indicator_inputs", malformed_indicator_inputs),
        (
            "invalid_scalar_indicator_series",
            invalid_scalar_indicator_series,
        ),
        (
            "invalid_range_and_band_inputs",
            invalid_range_and_band_inputs,
        ),
        ("invalid_rsi_series", invalid_rsi_series),
        ("invalid_adx_series", invalid_adx_series),
        ("invalid_chop_series", invalid_chop_series),
        ("invalid_volume_series", invalid_volume_series),
        ("invalid_primitive_inputs", invalid_primitive_inputs),
        ("hostile_audit_inputs", hostile_audit_inputs),
        ("hostile_paper_mongo_startup", hostile_paper_mongo_startup),
        (
            "hostile_paper_signal_timestamps",
            hostile_paper_signal_timestamps,
        ),
        (
            "hostile_paper_protection_generation",
            hostile_paper_protection_generation,
        ),
    ];
    for &(name, case) in cases {
        match catch_unwind(AssertUnwindSafe(case)) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(format!("{name}: panicked")),
        }
    }
    Ok(cases.len())
}
