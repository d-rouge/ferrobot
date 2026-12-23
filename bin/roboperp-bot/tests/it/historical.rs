use super::*;
use roboperp_bot::paper_session::{
    EventClock, HistoricalBatch, HistoricalOrder, PaperClock, PaperEvent, PaperQuote, PaperSession,
};
use serde_json::Value;

fn batch(at_ms: i64, events: Vec<PaperEvent>) -> HistoricalBatch {
    HistoricalBatch { at_ms, events }
}
fn quote(ask: i64) -> PaperQuote {
    PaperQuote {
        bid: (ask - 1).into(),
        ask: ask.into(),
        bid_size: 10.into(),
        ask_size: 10.into(),
        bid_levels: None,
        ask_levels: None,
    }
}
fn book(at: i64, ask: i64) -> PaperEvent {
    PaperEvent::Book {
        event_id: format!("book:{at}:{ask}"),
        quote: quote(ask),
        observed_at_ms: at,
        funding: None,
    }
}
fn candle(frame: &str, at: i64, interval: i64, low: f64) -> PaperEvent {
    PaperEvent::Candle {
        timeframe: frame.into(),
        open_time: at - interval,
        close_time: at,
        open: 100.,
        high: 101.,
        low,
        close: 100.,
        volume: None,
        observed_at_ms: at,
        quote: None,
        funding: None,
    }
}
fn decision(at: i64) -> PaperEvent {
    PaperEvent::Signal {
        event_id: format!("entry:{at}"),
        signal: paper_signal(at - ENTRY_INTERVAL, at),
        observed_at_ms: at,
        quote: quote(95),
        funding: None,
    }
}
fn session(clock: &mut EventClock) -> PaperSession {
    PaperSession::new(
        Arc::new(PaperRuntime::new(paper_runtime_config()).unwrap()),
        None,
        clock,
    )
}
#[tokio::test]
async fn deadlines_between_observations_ties_and_inclusive_cutoff() {
    let mut clock = EventClock::default();
    let session = session(&mut clock);
    let at = PAPER_ENTRY_CLOSE;
    let tick = paper_runtime_config().schedule.watchdog_interval_ms;
    let tie = at + 2 * tick;
    let cutoff = tie + tick;
    let pause = |paused| PaperEvent::Pause {
        paused,
        reason: None,
    };
    let mut trace = vec![];
    let result = session
        .replay(
            HistoricalOrder::Generated,
            [
                batch(
                    at,
                    vec![
                        candle("15m", at, ENTRY_INTERVAL, 99.),
                        decision(at),
                        book(at, 100),
                    ],
                ),
                batch(tie, vec![pause(true), pause(false)]),
                batch(cutoff + 1, vec![book(cutoff + 1, 50)]),
            ],
            cutoff,
            &mut clock,
            |t, v| {
                trace.push((t, v));
                Ok(())
            },
        )
        .await
        .unwrap();
    assert!(result.open_position.is_some());
    assert_eq!(clock.now(), Some(cutoff));
    assert_eq!(
        session.runtime().journal_events()[0].price,
        Decimal::from(100)
    );
    let timers: Vec<_> = trace
        .iter()
        .filter(|(_, v)| v["event"] == "wakeup")
        .map(|(t, _)| *t)
        .collect();
    assert_eq!(timers, [at + tick, tie, cutoff]);
    let tied: Vec<_> = trace
        .iter()
        .filter(|(t, _)| *t == tie)
        .map(|(_, v)| v["event"].as_str().unwrap())
        .collect();
    assert_eq!(tied, ["paused", "wakeup", "paused"]);
}

#[tokio::test]
async fn captured_book_before_signal_and_quote_beyond_cutoff_cannot_fill() {
    let mut clock = EventClock::default();
    let session = session(&mut clock);
    let at = PAPER_ENTRY_CLOSE;
    let result = session
        .replay(
            HistoricalOrder::Captured,
            [
                batch(
                    at,
                    vec![
                        candle("15m", at, ENTRY_INTERVAL, 99.),
                        book(at, 100),
                        decision(at),
                    ],
                ),
                batch(at + 1, vec![book(at + 1, 101)]),
            ],
            at,
            &mut clock,
            |_, _| Ok(()),
        )
        .await
        .unwrap();
    assert!(result.unfilled.is_some());
    assert!(session.runtime().journal_events().is_empty());
}

#[tokio::test]
async fn stalled_clock_fails_before_dispatch() {
    struct Stuck;
    impl PaperClock for Stuck {
        fn now(&self) -> Option<i64> {
            Some(NOW)
        }
        fn observe(&mut self, _: i64) {}
    }
    let s = session(&mut EventClock::default());
    assert!(s
        .replay(
            HistoricalOrder::Generated,
            [batch(NOW + 1, vec![book(NOW + 1, 100)])],
            NOW + 1,
            &mut Stuck,
            |_, _| Ok(())
        )
        .await
        .is_err());
    assert_eq!(s.runtime().observation_time(), 0);
}

#[tokio::test]
async fn funding_belongs_to_exposure_before_boundary_even_after_stop_and_restart() {
    let mut clock = EventClock::default();
    let s = session(&mut clock);
    let rate = |time| PaperEvent::FundingRate {
        time,
        rate: Decimal::new(1, 3),
    };
    let hour = NOW + 3_600_000;
    let mut batches = vec![batch(
        NOW,
        vec![
            candle("15m", NOW, ENTRY_INTERVAL, 99.),
            decision(NOW),
            book(NOW, 100),
            rate(NOW),
        ],
    )];
    for at in ((NOW + PROTECTION_INTERVAL)..=hour).step_by(PROTECTION_INTERVAL as usize) {
        let low = if at == hour { 89. } else { 99. };
        let mut events = vec![];
        if at == hour {
            // Generated feeds must stage the 5m exit before this entry attempt.
            events.extend([
                candle("15m", at, ENTRY_INTERVAL, 89.),
                decision(at),
                book(at, 100),
            ]);
        }
        events.push(candle("5m", at, PROTECTION_INTERVAL, low));
        batches.push(batch(at, events));
    }
    let mut boundary = Vec::new();
    let result = s
        .replay(
            HistoricalOrder::Generated,
            batches,
            hour,
            &mut clock,
            |at, response| {
                if at == hour {
                    boundary.push(response);
                }
                Ok(())
            },
        )
        .await
        .unwrap();
    let protection = boundary
        .iter()
        .position(|v| v.get("protection").is_some())
        .unwrap();
    let entry = boundary
        .iter()
        .position(|v| v.get("strategy_action").is_some())
        .unwrap();
    assert!(protection < entry);
    assert!(result.open_position.is_none());
    let events = s.runtime().journal_events();
    assert_eq!(events.len(), 2);
    assert_eq!(events.last().unwrap().timestamp, Timestamp(hour as u64));
    assert!(s.runtime().persisted_risk().funding.is_empty());
    let rt =
        PaperRuntime::from_json(paper_runtime_config(), &s.runtime().to_json().unwrap()).unwrap();
    let restarted = PaperSession::new(Arc::new(rt), None, &mut clock);
    restarted
        .replay(
            HistoricalOrder::Captured,
            [
                batch(hour + 1, vec![rate(hour)]),
                batch(hour + 2, vec![rate(hour)]),
            ],
            hour + 2,
            &mut clock,
            |_, _| Ok(()),
        )
        .await
        .unwrap();
    let payments = restarted.runtime().persisted_risk().funding;
    assert_eq!(payments.len(), 1);
    assert_eq!(payments[0].trade_id, events[0].trade_id);
    assert_eq!(payments[0].settled_at, Timestamp(hour as u64));
}

async fn replay_ema(
    order: HistoricalOrder,
    late: bool,
    future_low: f64,
) -> (Vec<Value>, Vec<JournalEvent>) {
    let mut config = paper_runtime_config();
    config.entry_interval_ms = PROTECTION_INTERVAL;
    let rt = PaperRuntime::new(config).unwrap();
    let (mut trend, mut entry) = strategy_runtime::ema_history();
    let secondary = trend.pop().unwrap();
    let primary = entry.pop().unwrap();
    for (frame, series) in [("15m", trend), ("5m", entry)] {
        for b in series {
            rt.feed_candle(
                frame,
                Candle {
                    open_time: b.open_time,
                    close_time: b.close_time,
                    open: b.open,
                    high: b.high,
                    low: b.low,
                    close: b.close,
                },
                b.close_time,
            )
            .unwrap();
        }
    }
    let mut clock = EventClock::default();
    let strategy = strategies::EmaAtrPullback::new(strategies::EMA_ATR_DEFAULTS, "BTC").unwrap();
    let session = PaperSession::new(
        Arc::new(rt),
        Some((strategy, strategy_runtime::SETTINGS)),
        &mut clock,
    );
    let convert = |frame: &str, b: &strategies::Candle, at| PaperEvent::Candle {
        timeframe: frame.into(),
        open_time: b.open_time,
        close_time: b.close_time,
        open: b.open,
        high: b.high,
        low: b.low,
        close: b.close,
        volume: None,
        observed_at_ms: at,
        quote: None,
        funding: None,
    };
    let mut first = vec![convert("5m", &primary, NOW)];
    let mut second = vec![];
    if late {
        second.push(convert("15m", &secondary, NOW + 1));
    } else {
        first.push(convert("15m", &secondary, NOW));
    }
    second.push(convert("5m", &primary, NOW + 1));
    second.push(book(NOW + 1, 114));
    let future = NOW + PROTECTION_INTERVAL;
    let batches = [
        batch(NOW, first),
        batch(NOW + 1, second),
        batch(
            future,
            vec![candle("5m", future, PROTECTION_INTERVAL, future_low)],
        ),
    ];
    let mut trace = vec![];
    session
        .replay(order, batches, future, &mut clock, |at, v| {
            if at < future {
                trace.push(v)
            }
            Ok(())
        })
        .await
        .unwrap();
    let fills = session
        .runtime()
        .journal_events()
        .into_iter()
        .filter(|e| e.timestamp.0 < future as u64)
        .collect();
    (trace, fills)
}

#[tokio::test]
async fn simultaneous_secondary_is_staged_once_and_future_changes_cannot_affect_fill() {
    let (trace, fills) = replay_ema(HistoricalOrder::Generated, false, 99.).await;
    assert_eq!(trace[0]["timeframe"], "15m");
    assert_eq!(
        trace.iter().filter(|v| v.get("decision").is_some()).count(),
        1
    );
    assert_eq!(fills.len(), 1, "{trace:?}");
    assert_eq!(fills[0].timestamp, Timestamp((NOW + 1) as u64));
    let (changed, changed_fills) = replay_ema(HistoricalOrder::Generated, false, 1.).await;
    assert_eq!(trace, changed);
    assert_eq!(fills, changed_fills);
}

#[tokio::test]
async fn late_secondary_never_rewrites_primary_even_with_duplicate_close() {
    for (order, late) in [
        (HistoricalOrder::Generated, true),
        (HistoricalOrder::Captured, false),
    ] {
        let (trace, fills) = replay_ema(order, late, 99.).await;
        assert_eq!(trace[0]["timeframe"], "5m");
        assert_eq!(
            trace.iter().filter(|v| v.get("decision").is_some()).count(),
            1
        );
        assert!(trace[0]["decision"]["signal"].is_null());
        assert!(fills.is_empty());
    }
}

#[tokio::test]
async fn entry_inside_a_bar_uses_only_the_subsequent_close_for_protection() {
    for close in [100., 88.] {
        let mut clock = EventClock::default();
        let s = session(&mut clock);
        let at = PAPER_ENTRY_CLOSE;
        let end = at + PROTECTION_INTERVAL;
        let mut bar = candle("5m", end, PROTECTION_INTERVAL, 80.);
        if let PaperEvent::Candle { close: value, .. } = &mut bar {
            *value = close;
        }
        let result = s
            .replay(
                HistoricalOrder::Generated,
                [
                    batch(
                        at,
                        vec![candle("15m", at, ENTRY_INTERVAL, 99.), decision(at)],
                    ),
                    batch(at + 1, vec![book(at + 1, 100)]),
                    batch(end, vec![bar]),
                ],
                end,
                &mut clock,
                |_, _| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(result.open_position.is_some(), close > 90.);
        if close < 90. {
            assert_eq!(
                s.runtime().journal_events().last().unwrap().price,
                Decimal::from(88)
            );
        }
    }
}

#[tokio::test]
async fn recorded_book_reports_the_unfilled_ioc_remainder() {
    let mut clock = EventClock::default();
    let s = session(&mut clock);
    let at = PAPER_ENTRY_CLOSE;
    let mut recorded = book(at, 100);
    let available = Decimal::new(2, 1);
    if let PaperEvent::Book { quote, .. } = &mut recorded {
        quote.ask_levels = Some(vec![
            domain::model::BookLevel {
                price: quote.ask,
                size: available,
            },
            domain::model::BookLevel {
                price: quote.ask + Decimal::ONE,
                size: quote.ask_size - available,
            },
        ]);
    }
    let mut action = None;
    s.replay(
        HistoricalOrder::Captured,
        [batch(
            at,
            vec![
                candle("15m", at, ENTRY_INTERVAL, 99.),
                decision(at),
                recorded,
            ],
        )],
        at,
        &mut clock,
        |_, response| {
            if let Some(value) = response.get("strategy_action") {
                action = Some(value.clone());
            }
            Ok(())
        },
    )
    .await
    .unwrap();
    let action = action.unwrap();
    let remaining: Decimal =
        serde_json::from_value(action["outcome"]["unfilled_quantity"].clone()).unwrap();
    assert!(remaining > Decimal::ZERO);
    assert_eq!(s.runtime().position().unwrap().quantity, available);
}

#[tokio::test]
async fn on_time_oracle_settlement_credits_a_long_once_even_on_redelivery() {
    let mut clock = EventClock::default();
    let session = PaperSession::new(
        Arc::new(PaperRuntime::new_hyperliquid(paper_runtime_config()).unwrap()),
        None,
        &mut clock,
    );
    let at = NOW + 3 * ENTRY_INTERVAL;
    let hour = at + ENTRY_INTERVAL;
    let rate = Decimal::new(-1, 3);
    let oracle = Decimal::from(103);
    let settled = || PaperEvent::OracleSettlement {
        time: hour,
        rate,
        oracle,
    };
    let mut batches = vec![batch(
        at,
        vec![
            candle("15m", at, ENTRY_INTERVAL, 99.),
            decision(at),
            book(at, 100),
        ],
    )];
    for close in ((at + PROTECTION_INTERVAL)..=hour).step_by(PROTECTION_INTERVAL as usize) {
        let mut events = vec![candle("5m", close, PROTECTION_INTERVAL, 99.)];
        if close == hour {
            events.push(settled());
        }
        batches.push(batch(close, events));
    }
    batches.push(batch(hour + 1, vec![settled()]));
    let result = session
        .replay(
            HistoricalOrder::Generated,
            batches,
            hour + 1,
            &mut clock,
            |_, _| Ok(()),
        )
        .await
        .unwrap();
    let position = result.open_position.unwrap();
    let payments = session.runtime().persisted_risk().funding;
    assert_eq!(payments.len(), 1);
    assert_eq!(payments[0].trade_id, position.trade_id);
    assert_eq!(payments[0].settled_at, Timestamp(hour as u64));
    assert_eq!(payments[0].amount, position.quantity * rate * oracle);
}
