#![allow(clippy::unwrap_used, clippy::panic)]

use domain::model::{BookLevel, MarketQuote};
use domain::Decimal;
use risk_engine::{
    evaluate, executable_close_price, Direction, EntryReview, ExitReview, OpenRiskPosition,
    PerpetualRisk, PositionRiskDecision, RiskConfig, RiskDay, RiskDecision, RiskQuote,
    RiskSchedule, RiskSignal, RiskState, RiskTrigger, StopLoss, DEFAULT_MAX_CLOCK_SKEW_MS,
    DEFAULT_THIN_BOOK_BPS, MAX_CLOCK_SKEW_LIMIT_MS, MAX_DATA_AGE_MS,
};

const MIDNIGHT: i64 = 1_800_057_600_000;
const BAR: i64 = 900_000;

fn config() -> RiskConfig {
    RiskConfig {
        market: "BTC".into(),
        max_daily_trades: 4,
        max_daily_loss: 0.01,
        max_drawdown_pct: 0.0,
        max_spread_bps: 0.0,
        max_atr_pct: 0.0,
        cooldown_candles: 2,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        stop_gap_bps: 0.0,
        thin_book_bps: DEFAULT_THIN_BOOK_BPS,
        max_clock_skew_ms: DEFAULT_MAX_CLOCK_SKEW_MS,
        risk_per_trade: 0.01,
        leverage: 3.0,
        min_order_value_usd: 10.0,
        max_margin_utilization: 1.0,
        max_account_notional_usd: 0.0,
        paper_capital_usd: 1000.0,
    }
}

fn entry(balance: f64, equity: i64) -> EntryReview {
    let open = MIDNIGHT + BAR;
    let close = open + BAR;
    EntryReview {
        now_ms: close,
        signal: RiskSignal {
            id: format!("BTC:{open}:LONG"),
            market: "BTC".into(),
            direction: Direction::Long,
            candle_open_time: open,
            candle_close_time: close,
            entry_interval_ms: BAR,
            atr: None,
            stop_loss: StopLoss::Price(90.0),
            take_profit: None,
        },
        quote: RiskQuote {
            market: Some("BTC".into()),
            sz_decimals: Some(5),
            timestamp: close,
            bid: 99.0,
            ask: 100.0,
            bid_size: 10.0,
            ask_size: 10.0,
        },
        state: RiskState {
            balance,
            position: None,
            opened_at: vec![open - BAR],
            closed_trades: Vec::new(),
            processed_signals: Vec::new(),
            last_closed_at: None,
            peak_balance: None,
            capital_usd: Some(Decimal::from(1000).as_f64()),
        },
        day: RiskDay::open(
            MIDNIGHT,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
        )
        .unwrap(),
        equity: Decimal::from(equity),
        net_transfers: Decimal::ZERO,
        unreleased_surplus: Decimal::ZERO,
        venue_available_margin: Decimal::from(5000),
        next_funding_debit_per_unit: Decimal::ZERO,
        entries_paused: false,
        action_pending: false,
    }
}

fn open_review() -> ExitReview {
    let now = MIDNIGHT + 300_000;
    ExitReview {
        event_id: "funding-1".into(),
        trigger: RiskTrigger::FundingSettled,
        now_ms: now,
        quote_as_of_ms: now,
        protection_as_of_ms: now,
        position: OpenRiskPosition {
            trade_id: "bot-btc-trade".into(),
            market: "BTC".into(),
            direction: Direction::Long,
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
    }
}

#[test]
fn caps_risk_after_a_gain_and_resizes_the_second_trade_from_the_remaining_budget() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();
    let after_gain = policy.review_entry(&entry(1010.0, 1010)).unwrap();
    assert_eq!(after_gain.approved_trade_budget, Some(Decimal::from(10)));

    let mut next = entry(993.0, 993);
    let assessed = policy.review_entry(&next).unwrap();
    let RiskDecision::Allowed { plan } = assessed.decision else {
        panic!("expected sized entry")
    };
    assert_eq!(assessed.approved_trade_budget, Some(Decimal::from(3)));
    assert!(plan.quantity <= 0.3 && plan.quantity > 0.29);

    next.next_funding_debit_per_unit = Decimal::ONE;
    let RiskDecision::Allowed { plan: with_carry } = policy.review_entry(&next).unwrap().decision
    else {
        panic!("expected sized entry with funding reserve")
    };
    assert!(with_carry.quantity < plan.quantity);

    next.equity = Decimal::from(990);
    assert_eq!(
        policy.review_entry(&next).unwrap().decision,
        RiskDecision::Blocked {
            reason: "daily_loss_limit"
        }
    );
    next.entries_paused = true;
    assert_eq!(
        policy.review_entry(&next).unwrap().decision,
        RiskDecision::Blocked {
            reason: "entries_paused"
        }
    );
}

#[test]
fn the_utc_snapshot_caps_profit_reallocation_and_carries_drawdown() {
    // The bot's first record can be late in an already running UTC day.
    let first = RiskDay::open(
        MIDNIGHT + 36_000_000,
        Decimal::from(1000),
        Decimal::ZERO,
        Decimal::from(1000),
    )
    .unwrap();
    let next_midnight = MIDNIGHT + 86_400_000;
    assert!(first
        .pnl(next_midnight, Decimal::from(1010), Decimal::ZERO)
        .is_err());
    let winning = RiskDay::open(
        next_midnight,
        Decimal::from(1010),
        Decimal::from(20),
        Decimal::from(1000),
    )
    .unwrap();
    assert_eq!(winning.operating_capital(), Decimal::from(1000));
    assert_eq!(winning.surplus_at_open(), Decimal::from(10));
    assert_eq!(
        winning
            .pnl(next_midnight + BAR, Decimal::from(1013), Decimal::from(-10))
            .unwrap(),
        Decimal::from(-7)
    );
    let losing = RiskDay::open(
        next_midnight,
        Decimal::from(990),
        Decimal::ZERO,
        Decimal::from(1000),
    )
    .unwrap();
    assert_eq!(losing.operating_capital(), Decimal::from(990));
    assert!(losing.surplus_at_open().is_zero());
}

#[test]
fn funding_can_require_reduction_while_the_open_trade_is_profitable() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();
    let mut review = open_review();
    let PositionRiskDecision::Reduce { request } = policy.review_open(&review).unwrap() else {
        panic!("expected reduction at funding event before the next 15m close")
    };
    assert_eq!(request.quantity, Decimal::new(25, 2));
    assert_eq!(request.trade_id, review.position.trade_id);
    // Realize $7.50 on the reduction. Expected price loss at the stop falls to $7.50.
    review.position.quantity -= request.quantity;
    review.stop_covered_quantity = review.position.quantity;
    review.position.net_cash_pnl += Decimal::new(750, 2);
    assert_eq!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Hold
    );
}

#[test]
fn closes_at_the_current_loss_budget_and_requires_verified_protection() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();
    let mut review = open_review();
    review.executable_close_price = Decimal::from(100);
    assert!(matches!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Close { .. }
    ));
    review.stop_covered_quantity = Decimal::ZERO;
    assert!(matches!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Reconcile {
            reason: "stop_coverage_unverified"
        }
    ));
    review.quote_as_of_ms -= 3_001;
    assert!(matches!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Reconcile {
            reason: "stale_risk_evidence"
        }
    ));
    review.action_pending = true;
    assert!(matches!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Reconcile {
            reason: "action_pending"
        }
    ));
}

#[test]
fn short_risk_uses_the_buy_side_and_reserved_funding() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();
    let mut review = open_review();
    review.position.direction = Direction::Short;
    review.position.net_cash_pnl = Decimal::ZERO;
    review.executable_close_price = Decimal::from(80);
    review.stop_trigger = Decimal::from(110);
    assert_eq!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Hold
    );
    review.trigger = RiskTrigger::BeforeFunding;
    review.next_funding_debit_per_unit = Decimal::from(5);
    let PositionRiskDecision::Reduce { request } = policy.review_open(&review).unwrap() else {
        panic!("expected reduction before funding")
    };
    assert!(request.quantity >= Decimal::new(14285, 5));
    assert_eq!(request.position_direction, domain::model::Direction::Short);
}

#[test]
fn watchdog_and_funding_preview_have_independent_deadlines() {
    let schedule = RiskSchedule {
        watchdog_interval_ms: 30_000,
        funding_lead_ms: 60_000,
    };
    let settlement = MIDNIGHT + 3_600_000;
    let now = settlement - 80_000;
    let preview = schedule
        .next_wakeup(now, now, Some(settlement), None)
        .unwrap();
    assert_eq!(preview.at_ms, settlement - 60_000);
    assert_eq!(preview.trigger, RiskTrigger::BeforeFunding);
    let watchdog = schedule
        .next_wakeup(
            preview.at_ms,
            preview.at_ms,
            Some(settlement),
            Some(settlement),
        )
        .unwrap();
    assert_eq!(watchdog.at_ms, preview.at_ms + 30_000);
    assert_eq!(watchdog.trigger, RiskTrigger::Watchdog);
    let check = schedule
        .next_wakeup(
            settlement - 5_000,
            settlement - 5_000,
            Some(settlement),
            Some(settlement),
        )
        .unwrap();
    assert_eq!(check.at_ms, settlement);
    assert_eq!(check.trigger, RiskTrigger::FundingCheck);
}

#[test]
fn rejects_policy_limits_that_could_silently_disable_controls() {
    for bad_limit in [f64::NAN, f64::INFINITY, -0.01, 1.5, 0.001] {
        let mut bad = config();
        bad.max_daily_loss = bad_limit;
        assert!(PerpetualRisk::new(bad, 3_000).is_err());
    }
    for bad_thin_book in [f64::NAN, f64::INFINITY, -1.0, 0.0, 10_000.0] {
        let mut bad = config();
        bad.thin_book_bps = bad_thin_book;
        assert!(PerpetualRisk::new(bad, 3_000).is_err());
    }
    for bad_skew in [-1, i64::MIN, MAX_CLOCK_SKEW_LIMIT_MS + 1, i64::MAX] {
        let mut bad = config();
        bad.max_clock_skew_ms = bad_skew;
        assert!(PerpetualRisk::new(bad, 3_000).is_err());
    }
    for bad_gap in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 10_000.0] {
        let mut bad = config();
        bad.stop_gap_bps = bad_gap;
        assert!(PerpetualRisk::new(bad, 3_000).is_err());
    }
    for bad_age in [0, -1, MAX_DATA_AGE_MS + 1, i64::MAX] {
        assert!(PerpetualRisk::new(config(), bad_age).is_err());
    }
    assert!(PerpetualRisk::new(config(), MAX_DATA_AGE_MS).is_ok());
    let mut at_limit = config();
    at_limit.max_clock_skew_ms = MAX_CLOCK_SKEW_LIMIT_MS;
    assert!(PerpetualRisk::new(at_limit, 3_000).is_ok());
}

#[test]
fn clock_skew_tolerance_accepts_small_future_evidence_and_rejects_beyond_limit() {
    let mut cfg = config();
    cfg.max_clock_skew_ms = 100;
    let policy = PerpetualRisk::new(cfg, 3_000).unwrap();
    let now = MIDNIGHT + BAR;
    assert!(policy.is_fresh(now, now + 50));
    assert!(policy.is_fresh(now, now + 100));
    assert!(!policy.is_fresh(now, now + 101));
    assert!(policy.is_fresh(now, now - 3_000));
    assert!(!policy.is_fresh(now, now - 3_001));
}

#[test]
fn daily_loss_latch_stays_closed_after_equity_recovers_until_next_utc_day() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();
    let mut day = RiskDay::open(
        MIDNIGHT,
        Decimal::from(1000),
        Decimal::ZERO,
        Decimal::from(1000),
    )
    .unwrap();
    assert!(day
        .update_loss_latch(MIDNIGHT + BAR, Decimal::from(990), Decimal::ZERO, 0.01)
        .unwrap());
    assert!(day.daily_loss_latched());
    let mut review = entry(1000.0, 1000);
    review.day = day.clone();
    assert_eq!(
        policy.review_entry(&review).unwrap().decision,
        RiskDecision::Blocked {
            reason: "daily_loss_limit"
        }
    );
    // Recovery inside the same UTC day does not reopen entries.
    let mut recovered = review.clone();
    recovered.equity = Decimal::from(1000);
    recovered.state.balance = 1000.0;
    assert_eq!(
        policy.review_entry(&recovered).unwrap().decision,
        RiskDecision::Blocked {
            reason: "daily_loss_limit"
        }
    );
    // A new UTC day has its own immutable opening snapshot.
    let next = RiskDay::open(
        MIDNIGHT + 86_400_000,
        Decimal::from(1000),
        Decimal::ZERO,
        Decimal::from(1000),
    )
    .unwrap();
    assert!(!next.daily_loss_latched());
}

#[test]
fn event_review_can_close_a_trade_before_a_recovering_strategy_candle() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();
    let mut review = open_review();
    review.position.net_cash_pnl = Decimal::ZERO;
    review.trigger = RiskTrigger::CandleClosed;
    review.now_ms = MIDNIGHT;
    review.quote_as_of_ms = review.now_ms;
    review.protection_as_of_ms = review.now_ms;
    assert_eq!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Hold
    );

    review.now_ms += 300_000;
    review.quote_as_of_ms = review.now_ms;
    review.protection_as_of_ms = review.now_ms;
    review.trigger = RiskTrigger::FundingSettled;
    review.position.net_cash_pnl = Decimal::from(-4);
    review.executable_close_price = Decimal::from(93);
    assert!(matches!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Close { .. }
    ));

    review.now_ms = MIDNIGHT + BAR;
    review.quote_as_of_ms = review.now_ms;
    review.protection_as_of_ms = review.now_ms;
    review.trigger = RiskTrigger::CandleClosed;
    review.executable_close_price = Decimal::from(110);
    assert!(matches!(
        policy.review_open(&review).unwrap(),
        PositionRiskDecision::Reduce { .. }
    ));
}

#[test]
fn funding_check_is_not_suppressed_by_a_book_review_after_settlement() {
    let schedule = RiskSchedule {
        watchdog_interval_ms: 30_000,
        funding_lead_ms: 60_000,
    };
    let settlement = MIDNIGHT + 3_600_000;
    // A book review at/after settlement (reviewed preview supplied) still
    // leaves the settlement check due while it is unresolved.
    let wakeup = schedule
        .next_wakeup(
            settlement + 5_000,
            settlement + 5_000,
            Some(settlement),
            Some(settlement),
        )
        .unwrap();
    assert_eq!(wakeup.trigger, RiskTrigger::FundingCheck);
    assert_eq!(wakeup.at_ms, settlement + 5_000);
}

#[test]
fn thin_book_larger_than_band_or_displayed_depth_reduces_or_closes_instead_of_reconciling() {
    let mut cfg = config();
    cfg.slippage_bps = 2.0;
    cfg.thin_book_bps = 100.0;
    let policy = PerpetualRisk::new(cfg.clone(), 3_000).unwrap();

    // Position is 1.0 BTC, while IOC-band depth (`bid_size`) is only 0.2 BTC.
    // Full displayed depth has 0.2 @ 130 and 1.0 @ 125 -> review_open reduces.
    let deeper_book = MarketQuote {
        bid: Decimal::from(130),
        ask: Decimal::from(131),
        bid_size: Decimal::new(2, 1),
        ask_size: Decimal::ONE,
        bid_levels: Some(vec![
            BookLevel {
                price: Decimal::from(130),
                size: Decimal::new(2, 1),
            },
            BookLevel {
                price: Decimal::from(125),
                size: Decimal::ONE,
            },
        ]),
        ask_levels: None,
    };
    let mut review = open_review();
    review.executable_close_price = executable_close_price(
        &deeper_book,
        Direction::Long,
        review.position.quantity,
        cfg.slippage_bps,
        cfg.thin_book_bps,
    )
    .unwrap();
    let decision = policy.review_open(&review).unwrap();
    assert!(
        matches!(decision, PositionRiskDecision::Reduce { .. }),
        "expected Reduce when position exceeds IOC-band liquidity, got {decision:?}"
    );

    // Even when the entire displayed book is smaller than the position (0.2 BTC
    // displayed vs 1.0 BTC open) and price is near the budget floor, the
    // pessimistic residual estimate triggers Close instead of Reconcile.
    let exhausted_book = MarketQuote {
        bid: Decimal::new(1005, 1),
        ask: Decimal::from(101),
        bid_size: Decimal::new(2, 1),
        ask_size: Decimal::ONE,
        bid_levels: Some(vec![BookLevel {
            price: Decimal::new(1005, 1),
            size: Decimal::new(2, 1),
        }]),
        ask_levels: None,
    };
    review.executable_close_price = executable_close_price(
        &exhausted_book,
        Direction::Long,
        review.position.quantity,
        cfg.slippage_bps,
        cfg.thin_book_bps,
    )
    .unwrap();
    let close_decision = policy.review_open(&review).unwrap();
    assert!(
        matches!(close_decision, PositionRiskDecision::Close { .. }),
        "expected Close on thin book breaching budget, got {close_decision:?}"
    );
}

#[test]
fn opening_day_with_unrealized_loss_reduces_operating_capital_and_daily_limit() {
    let mut day = RiskDay::open(
        MIDNIGHT,
        Decimal::from(1000),
        Decimal::from(-100),
        Decimal::from(1000),
    )
    .unwrap();
    assert_eq!(day.opening_equity(), Decimal::from(900));
    assert_eq!(day.operating_capital(), Decimal::from(900));
    // 1% of 900 is 9: a $10 loss latches the day, whereas the old settled
    // balance (1000) would have allowed up to a $10 loss.
    assert!(day
        .update_loss_latch(MIDNIGHT + BAR, Decimal::from(890), Decimal::ZERO, 0.01)
        .unwrap());
    let winning = RiskDay::open(
        MIDNIGHT,
        Decimal::from(1000),
        Decimal::from(100),
        Decimal::from(1000),
    )
    .unwrap();
    assert_eq!(winning.operating_capital(), Decimal::from(1000));
}

#[test]
fn legacy_evaluate_validates_configuration_and_never_accepts_nan_limits() {
    let open = MIDNIGHT + BAR;
    let close = open + BAR;
    let signal = RiskSignal {
        id: format!("BTC:{open}:LONG"),
        market: "BTC".into(),
        direction: Direction::Long,
        candle_open_time: open,
        candle_close_time: close,
        entry_interval_ms: BAR,
        atr: None,
        stop_loss: StopLoss::Price(90.0),
        take_profit: None,
    };
    let quote = RiskQuote {
        market: Some("BTC".into()),
        sz_decimals: Some(5),
        timestamp: close,
        bid: 99.0,
        ask: 100.0,
        bid_size: 10.0,
        ask_size: 10.0,
    };
    let state = RiskState {
        balance: 1000.0,
        position: None,
        opened_at: Vec::new(),
        closed_trades: Vec::new(),
        processed_signals: Vec::new(),
        last_closed_at: None,
        peak_balance: None,
        capital_usd: None,
    };
    assert!(matches!(
        evaluate(&signal, &quote, &state, &config()).unwrap(),
        RiskDecision::Allowed { .. }
    ));
    for hostile in [f64::NAN, f64::INFINITY] {
        let mut bad = config();
        bad.max_margin_utilization = hostile;
        assert!(evaluate(&signal, &quote, &state, &bad).is_err());
        let mut bad = config();
        bad.max_daily_loss = hostile;
        assert!(evaluate(&signal, &quote, &state, &bad).is_err());
    }
    let mut zero_loss = config();
    zero_loss.max_daily_loss = 0.0;
    assert!(evaluate(&signal, &quote, &state, &zero_loss).is_err());
}

#[test]
fn missing_size_precision_is_rejected_and_reduction_uses_position_grid() {
    let open = MIDNIGHT + BAR;
    let close = open + BAR;
    let signal = RiskSignal {
        id: format!("BTC:{open}:LONG"),
        market: "BTC".into(),
        direction: Direction::Long,
        candle_open_time: open,
        candle_close_time: close,
        entry_interval_ms: BAR,
        atr: None,
        stop_loss: StopLoss::Price(90.0),
        take_profit: None,
    };
    let mut quote = RiskQuote {
        market: Some("BTC".into()),
        sz_decimals: None,
        timestamp: close,
        bid: 99.0,
        ask: 100.0,
        bid_size: 10.0,
        ask_size: 10.0,
    };
    let state = RiskState {
        balance: 1000.0,
        position: None,
        opened_at: Vec::new(),
        closed_trades: Vec::new(),
        processed_signals: Vec::new(),
        last_closed_at: None,
        peak_balance: None,
        capital_usd: None,
    };
    let error = evaluate(&signal, &quote, &state, &config()).unwrap_err();
    assert!(error.to_string().contains("size precision"), "{error}");

    // A non-BTC market with 4-decimal precision sizes on its own grid.
    quote.sz_decimals = Some(4);
    let mut eth_signal = signal;
    eth_signal.market = "ETH".into();
    eth_signal.id = format!("ETH:{open}:LONG");
    let mut eth_quote = quote;
    eth_quote.market = Some("ETH".into());
    let mut eth_config = config();
    eth_config.market = "ETH".into();
    let RiskDecision::Allowed { plan } =
        evaluate(&eth_signal, &eth_quote, &state, &eth_config).unwrap()
    else {
        panic!("expected ETH entry");
    };
    let scaled = plan.quantity * 10_000.0;
    assert!(
        (scaled - scaled.round()).abs() < 1e-6,
        "quantity {}",
        plan.quantity
    );

    // Reduce quantities round up on the position's 4-decimal grid, not 5.
    let policy = PerpetualRisk::new(eth_config, 3_000).unwrap();
    let mut review = open_review();
    review.position.market = "ETH".into();
    review.position.size_decimals = 4;
    review.position.net_cash_pnl = Decimal::from(-10);
    review.executable_close_price = Decimal::from(137);
    let PositionRiskDecision::Reduce { request } = policy.review_open(&review).unwrap() else {
        panic!("expected a reduction");
    };
    assert_eq!(request.quantity, Decimal::new(2128, 4));
}

#[test]
fn larger_stop_gap_reduces_approved_quantity_and_advances_reduction() {
    let mut low = config();
    low.risk_per_trade = 0.01;
    low.stop_gap_bps = 0.0;
    let mut high = low.clone();
    high.stop_gap_bps = 500.0;
    let low_policy = PerpetualRisk::new(low, 3_000).unwrap();
    let high_policy = PerpetualRisk::new(high, 3_000).unwrap();
    let RiskDecision::Allowed { plan: low_plan } = low_policy
        .review_entry(&entry(1000.0, 1000))
        .unwrap()
        .decision
    else {
        panic!("expected low-gap entry");
    };
    let RiskDecision::Allowed { plan: high_plan } = high_policy
        .review_entry(&entry(1000.0, 1000))
        .unwrap()
        .decision
    else {
        panic!("expected high-gap entry");
    };
    assert!(high_plan.quantity < low_plan.quantity);

    let mut review = open_review();
    review.position.net_cash_pnl = Decimal::ZERO;
    review.executable_close_price = Decimal::from(105);
    assert_eq!(
        low_policy.review_open(&review).unwrap(),
        PositionRiskDecision::Hold
    );
    assert!(
        matches!(
            high_policy.review_open(&review).unwrap(),
            PositionRiskDecision::Reduce { .. }
        ),
        "higher stop gap must trigger a reduction where the lower gap holds"
    );
}

fn reserialized<T: serde::Serialize + serde::de::DeserializeOwned>(value: &T) -> T {
    serde_json::from_str(&serde_json::to_string(value).unwrap()).unwrap()
}

#[test]
fn recorded_review_inputs_reproduce_the_same_decisions() {
    let policy = PerpetualRisk::new(config(), 3_000).unwrap();

    // Values without a short decimal form exercise the f64 round trip.
    let mut sized = entry(1010.0 / 3.0 + 700.0, 1010);
    sized.signal.stop_loss = StopLoss::Price(100.0 - 0.1 - 0.2 - 1.0 / 7.0 * 50.0);
    sized.quote.bid = 99.0 + 1.0 / 3.0;
    sized.quote.ask_size = 0.1 + 0.2;
    sized.next_funding_debit_per_unit = Decimal::from_str_exact("0.000123456789").unwrap();
    let mut blocked = entry(993.0, 990);
    blocked.signal.stop_loss = StopLoss::Distance(std::f64::consts::PI);

    for review in [sized, blocked] {
        let original = policy.review_entry(&review).unwrap();
        let replayed = policy.review_entry(&reserialized(&review)).unwrap();
        assert_eq!(replayed.decision, original.decision);
        assert_eq!(
            replayed.approved_trade_budget,
            original.approved_trade_budget
        );
    }

    let mut reduce = open_review();
    reduce.executable_close_price = Decimal::from_str_exact("91.123456789").unwrap();
    reduce.next_funding_debit_per_unit = Decimal::from_str_exact("0.5").unwrap();
    for review in [open_review(), reduce] {
        let recorded = reserialized(&review);
        assert_eq!(recorded, review);
        assert_eq!(
            policy.review_open(&recorded).unwrap(),
            policy.review_open(&review).unwrap()
        );
    }
}
