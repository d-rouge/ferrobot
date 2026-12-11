//! Trace comparator for the parity harness.
//!
//! [`compare`] aligns two traces by `event_id` and reports, per category, how
//! many events are matched, mismatched, missing (in the oracle but not the
//! engine) or extra (in the engine but not the oracle).

use domain::trace::{Category, TraceEvent};
use std::collections::BTreeMap;

/// Per-category diff counts for the gap report.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct GapCounts {
    pub matched: u64,
    pub mismatched: u64,
    pub missing: u64,
    pub extra: u64,
}

impl GapCounts {
    /// Oracle events in this category (matched + mismatched + missing).
    pub fn total_oracle(&self) -> u64 {
        self.matched + self.mismatched + self.missing
    }

    /// Events that do not match (mismatched + missing + extra).
    pub fn wrong(&self) -> u64 {
        self.mismatched + self.missing + self.extra
    }
}

/// Two events are equivalent for parity purposes. The `engine` field is the
/// producer identity and is deliberately ignored; everything else must match.
fn equivalent(a: &TraceEvent, b: &TraceEvent) -> bool {
    a.schema == b.schema && a.category == b.category && a.cursor == b.cursor && a.body == b.body
}

/// Diff two traces, aligned by `event_id`, grouped by [`Category`].
pub fn compare(oracle: &[TraceEvent], engine: &[TraceEvent]) -> BTreeMap<Category, GapCounts> {
    let mut slots: BTreeMap<u64, (Option<&TraceEvent>, Option<&TraceEvent>)> = BTreeMap::new();
    for event in oracle {
        let slot = slots.entry(event.event_id).or_insert((None, None));
        slot.0 = Some(event);
    }
    for event in engine {
        let slot = slots.entry(event.event_id).or_insert((None, None));
        slot.1 = Some(event);
    }

    let mut counts: BTreeMap<Category, GapCounts> = BTreeMap::new();
    for (_, (o_slot, r_slot)) in slots {
        match (o_slot, r_slot) {
            (Some(o), Some(r)) => {
                let counts = counts.entry(o.category).or_default();
                if equivalent(o, r) {
                    counts.matched += 1;
                } else {
                    counts.mismatched += 1;
                }
            }
            (Some(o), None) => {
                let counts = counts.entry(o.category).or_default();
                counts.missing += 1;
            }
            (None, Some(r)) => {
                let counts = counts.entry(r.category).or_default();
                counts.extra += 1;
            }
            (None, None) => {}
        }
    }
    counts
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use domain::trace::{CursorId, Engine, EventBody};

    fn event(engine: Engine, id: u64, cursor: &str, body: EventBody) -> TraceEvent {
        TraceEvent::new(engine, id, CursorId(cursor.to_string()), body)
    }

    fn open_body() -> EventBody {
        EventBody::Open(domain::trace::OpenPayload {
            mode: domain::trace::Mode::Paper,
            market: domain::trace::MarketId("BTC-PERP".to_string()),
            direction: domain::trace::Direction::Long,
            quantity: domain::Decimal::from(1),
            entry_price: domain::Decimal::from(100),
            fee: domain::Decimal::from(0),
            notional: domain::Decimal::from(100),
            leverage: domain::Decimal::from(1),
            signal_id: "s-1".to_string(),
            quote_source: domain::trace::QuoteSource::Book,
            entry_15m: candle(),
            entry_5m: candle(),
            opened_at: domain::trace::TimestampMs(1),
        })
    }

    fn candle() -> domain::trace::CandleSnapshot {
        domain::trace::CandleSnapshot {
            market: domain::trace::MarketId("BTC-PERP".to_string()),
            timeframe: domain::trace::Timeframe("5m".to_string()),
            open_time: domain::trace::TimestampMs(0),
            close_time: domain::trace::TimestampMs(1),
            open: domain::Decimal::from(100),
            high: domain::Decimal::from(101),
            low: domain::Decimal::from(99),
            close: domain::Decimal::from(100),
            volume: domain::Decimal::from(1),
            source: domain::trace::PriceSource("hyperliquid".to_string()),
            observed_at: domain::trace::TimestampMs(1),
        }
    }

    #[test]
    fn identical_traces_produce_zero_gap() {
        let oracle = vec![event(Engine::Samplebot, 1, "c1", open_body())];
        let engine = vec![event(Engine::Roboperp, 1, "c1", open_body())];
        let counts = compare(&oracle, &engine);
        assert_eq!(counts.get(&Category::Journal).map(|c| c.matched), Some(1));
        assert_eq!(counts.get(&Category::Journal).map(|c| c.wrong()), Some(0));
    }

    #[test]
    fn engine_identity_is_ignored() {
        let oracle = vec![event(Engine::Samplebot, 1, "c1", open_body())];
        let engine = vec![event(Engine::Roboperp, 1, "c1", open_body())];
        let counts = compare(&oracle, &engine);
        let journal = counts.get(&Category::Journal).copied().unwrap();
        assert_eq!(journal.matched, 1);
        assert_eq!(journal.mismatched, 0);
    }

    #[test]
    fn missing_event_is_counted() {
        let oracle = vec![event(Engine::Samplebot, 1, "c1", open_body())];
        let engine = vec![];
        let counts = compare(&oracle, &engine);
        let journal = counts.get(&Category::Journal).copied().unwrap();
        assert_eq!(journal.missing, 1);
    }

    #[test]
    fn extra_event_is_counted() {
        let oracle = vec![];
        let engine = vec![event(Engine::Roboperp, 1, "c1", open_body())];
        let counts = compare(&oracle, &engine);
        let journal = counts.get(&Category::Journal).copied().unwrap();
        assert_eq!(journal.extra, 1);
    }

    #[test]
    fn differing_cursor_is_mismatch() {
        let oracle = vec![event(Engine::Samplebot, 1, "c1", open_body())];
        let engine = vec![event(Engine::Roboperp, 1, "c2", open_body())];
        let counts = compare(&oracle, &engine);
        let journal = counts.get(&Category::Journal).copied().unwrap();
        assert_eq!(journal.mismatched, 1);
    }
}
