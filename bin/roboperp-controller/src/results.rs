//! Trades and totals, computed from the journal that each bot saves: a file for
//! a paper bot, the shared database for an exchange bot.
use chrono::{DateTime, Utc};
use domain::model::{Direction, Timestamp};
use domain::trace::Mode;
use domain::Decimal;
use journal::{trades, EventType, JournalEvent, ReplayEpoch, RiskJournal, SettledFunding, Trade};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::ErrorKind;
use std::path::Path;

/// The part of the bot's state file that holds results. The bot replaces the
/// file at once at every save, so a read never sees half of it.
#[derive(Deserialize)]
struct Saved {
    risk: SavedRisk,
    last_quote: Option<Quote>,
    now_ms: i64,
}

#[derive(Deserialize)]
struct SavedRisk {
    scope: Option<Scope>,
    events: Vec<JournalEvent>,
    funding: Vec<SettledFunding>,
    funding_complete_through: Timestamp,
    capital_epochs: Vec<ReplayEpoch>,
    seed_capital: Decimal,
}

#[derive(Deserialize)]
struct Scope {
    bot_name: String,
    network: String,
    market: String,
    mode: Mode,
}

#[derive(Deserialize)]
struct Quote {
    bid: Decimal,
    ask: Decimal,
    observed_at_ms: i64,
}

/// Price of the open position in the status of an exchange bot.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Mark {
    price: Decimal,
    observed_at_ms: i64,
}

pub struct Ledger {
    /// Absent until the bot saved its first state.
    saved: Option<Saved>,
    capital: Decimal,
}

/// Amounts are in US dollars and net of fees.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Results {
    /// When the bot saved these values. `None` if it never ran.
    as_of: Option<DateTime<Utc>>,
    capital_usd: Decimal,
    /// Capital plus the realized result.
    balance_usd: Decimal,
    /// Balance plus the result of the open position at its last price.
    equity_usd: Decimal,
    /// Sum of `pnlUsd` over all trades, the open one included.
    realized_pnl_usd: Decimal,
    unrealized_pnl_usd: Decimal,
    fees_usd: Decimal,
    /// Positive when paid, negative when received.
    funding_usd: Decimal,
    closed_trades: usize,
    /// Closed trades with a result above zero.
    winning_trades: usize,
    /// A funding payment may still be missing from these totals.
    funding_pending: bool,
    position: Option<Position>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Position {
    trade_id: String,
    direction: Direction,
    quantity: Decimal,
    entry_price: Decimal,
    stop_price: Decimal,
    target_price: Option<Decimal>,
    opened_at: DateTime<Utc>,
    mark_price: Decimal,
    marked_at: DateTime<Utc>,
    unrealized_pnl_usd: Decimal,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TradePage {
    /// Newest first.
    items: Vec<TradeView>,
    /// Pass it as `before` to read older trades.
    next: Option<usize>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TradeView {
    /// Position in the bot's history from 1. It never changes.
    number: usize,
    trade_id: String,
    direction: Direction,
    quantity: Decimal,
    entry_price: Decimal,
    stop_price: Decimal,
    target_price: Option<Decimal>,
    opened_at: DateTime<Utc>,
    closed_at: Option<DateTime<Utc>>,
    /// Average over the closed quantity.
    exit_price: Option<Decimal>,
    /// Of the last exit, once the trade is closed.
    exit_reason: Option<&'static str>,
    fees_usd: Decimal,
    funding_usd: Decimal,
    pnl_usd: Decimal,
    executions: Vec<Execution>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Execution {
    id: String,
    kind: &'static str,
    reason: &'static str,
    at: DateTime<Utc>,
    price: Decimal,
    quantity: Decimal,
    fee_usd: Decimal,
}

fn time(ms: i64) -> Result<DateTime<Utc>, String> {
    DateTime::from_timestamp_millis(ms).ok_or_else(|| format!("invalid time {ms}"))
}

fn at(timestamp: Timestamp) -> Result<DateTime<Utc>, String> {
    time(i64::try_from(timestamp.0).map_err(|_| "time out of range")?)
}

/// Funding settles every hour, so only a passed hour can miss a payment.
fn hour(timestamp: Timestamp) -> u64 {
    timestamp.0 / 3_600_000
}

fn total(mut amounts: impl Iterator<Item = Decimal>) -> Result<Decimal, String> {
    amounts
        .try_fold(Decimal::ZERO, |sum, amount| sum.checked_add(amount))
        .ok_or_else(|| "total out of range".into())
}

impl Execution {
    fn new(event: &JournalEvent) -> Result<Self, String> {
        Ok(Self {
            id: event.event_id.clone(),
            kind: match event.event_type {
                EventType::Open => "open",
                EventType::Reduce => "reduce",
                EventType::Close => "close",
            },
            reason: event.reason.as_str(),
            at: at(event.timestamp)?,
            price: event.price,
            quantity: event.quantity,
            fee_usd: event.fee,
        })
    }
}

impl TradeView {
    fn new(number: usize, trade: &Trade) -> Result<Self, String> {
        let entry = trade.entry;
        Ok(Self {
            number,
            trade_id: entry.trade_id.clone(),
            direction: entry.direction,
            quantity: entry.quantity,
            entry_price: entry.price,
            stop_price: entry.stop,
            target_price: entry.target,
            opened_at: at(entry.timestamp)?,
            closed_at: trade.exit().map(|exit| at(exit.timestamp)).transpose()?,
            exit_price: trade.exit_price,
            exit_reason: trade.exit().map(|exit| exit.reason.as_str()),
            fees_usd: trade.fees,
            funding_usd: trade.funding,
            pnl_usd: trade.pnl,
            executions: trade
                .executions
                .iter()
                .map(Execution::new)
                .collect::<Result<_, _>>()?,
        })
    }
}

/// A finished history, rendered once.
pub(crate) struct Rendered {
    /// Oldest first.
    pub(crate) items: Value,
    pub(crate) closed: usize,
    pub(crate) winning: usize,
    pub(crate) open: bool,
    pub(crate) fees: Decimal,
    pub(crate) funding: Decimal,
}

pub(crate) fn render(
    events: &[JournalEvent],
    funding: &[SettledFunding],
) -> Result<Rendered, String> {
    let trades = trades(events, funding).map_err(|error| error.0)?;
    let views = trades
        .iter()
        .enumerate()
        .map(|(index, trade)| TradeView::new(index + 1, trade))
        .collect::<Result<Vec<_>, _>>()?;
    let closed = || trades.iter().filter(|trade| trade.exit().is_some());
    Ok(Rendered {
        items: serde_json::to_value(views).map_err(|error| error.to_string())?,
        closed: closed().count(),
        winning: closed().filter(|trade| trade.pnl > Decimal::ZERO).count(),
        open: trades.last().is_some_and(|trade| trade.exit().is_none()),
        fees: total(trades.iter().map(|trade| trade.fees))?,
        funding: total(trades.iter().map(|trade| trade.funding))?,
    })
}

impl Ledger {
    pub fn read(path: &Path, capital: Decimal) -> Result<Self, String> {
        let saved = match std::fs::read(path) {
            Ok(bytes) => Some(serde_json::from_slice(&bytes).map_err(|error| error.to_string())?),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(error.to_string()),
        };
        Ok(Self { saved, capital })
    }

    /// From the journal and the last status that an exchange bot saved.
    pub(crate) fn from_exchange(
        risk: Option<Value>,
        runtime: &Value,
        capital: Decimal,
    ) -> Result<Self, String> {
        let decode = |error: serde_json::Error| error.to_string();
        let risk: Option<SavedRisk> = risk
            .map(serde_json::from_value)
            .transpose()
            .map_err(decode)?;
        // Before its first order the bot has saved no scope yet.
        let Some(risk) = risk.filter(|risk| risk.scope.is_some() || !risk.events.is_empty()) else {
            return Ok(Self {
                saved: None,
                capital,
            });
        };
        let mark = match runtime.get("mark") {
            Some(mark) => {
                let mark: Mark = serde_json::from_value(mark.clone()).map_err(decode)?;
                Some((mark.price, mark.observed_at_ms))
            }
            None => None,
        };
        // An older price would hide what happened since the last execution.
        let executed = risk.events.last().map(|event| {
            let at = i64::try_from(event.timestamp.0).unwrap_or(i64::MAX);
            (event.price, at)
        });
        let last_quote = mark
            .filter(|(_, at)| executed.is_none_or(|(_, executed)| *at >= executed))
            .or(executed)
            .map(|(price, observed_at_ms)| Quote {
                bid: price,
                ask: price,
                observed_at_ms,
            });
        let now_ms = runtime.get("asOf").and_then(Value::as_i64).unwrap_or(0);
        Ok(Self {
            saved: Some(Saved {
                risk,
                last_quote,
                now_ms,
            }),
            capital,
        })
    }

    /// Whether a position is still open.
    pub(crate) fn is_open(&self) -> Result<bool, String> {
        let Some(saved) = &self.saved else {
            return Ok(false);
        };
        let trades = trades(&saved.risk.events, &saved.risk.funding).map_err(|error| error.0)?;
        Ok(trades.last().is_some_and(|trade| trade.exit().is_none()))
    }

    pub fn results(&self) -> Result<Results, String> {
        let Some(saved) = &self.saved else {
            return Ok(Results {
                as_of: None,
                capital_usd: self.capital,
                balance_usd: self.capital,
                equity_usd: self.capital,
                realized_pnl_usd: Decimal::ZERO,
                unrealized_pnl_usd: Decimal::ZERO,
                fees_usd: Decimal::ZERO,
                funding_usd: Decimal::ZERO,
                closed_trades: 0,
                winning_trades: 0,
                funding_pending: false,
                position: None,
            });
        };
        let risk = &saved.risk;
        let scope = risk.scope.as_ref().ok_or("the ledger names no bot")?;
        let last_event = risk.events.last().map_or(0, |event| event.timestamp.0);
        let as_of = Timestamp(u64::try_from(saved.now_ms).unwrap_or(0).max(last_event));
        let mark = saved
            .last_quote
            .as_ref()
            .and_then(|quote| quote.bid.checked_add(quote.ask))
            .and_then(|sum| sum.checked_div(Decimal::from(2)));
        // The bot's own accounting, which also replays and checks the journal.
        let accounting = RiskJournal {
            bot_name: &scope.bot_name,
            network: &scope.network,
            market: &scope.market,
            mode: scope.mode,
            events: &risk.events,
            funding: &risk.funding,
            // `funding_pending` reports a gap instead of hiding the results.
            funding_complete_through: as_of,
            capital_epochs: &risk.capital_epochs,
            seed_capital: risk.seed_capital,
        }
        .mark_to_market_with_capital_transfers(as_of, mark)
        .map_err(|error| error.0)?;
        let trades = trades(&risk.events, &risk.funding).map_err(|error| error.0)?;
        let closed = || trades.iter().filter(|trade| trade.exit().is_some());
        let position = match (&accounting.journal.position, mark, &saved.last_quote) {
            (Some(open), Some(mark_price), Some(quote)) => Some(Position {
                trade_id: open.trade_id.clone(),
                direction: open.direction,
                quantity: open.quantity,
                entry_price: open.entry_price,
                stop_price: open.stop,
                target_price: open.target,
                opened_at: at(open.opened_at)?,
                mark_price,
                marked_at: time(quote.observed_at_ms)?,
                unrealized_pnl_usd: accounting.unrealized_price_pnl,
            }),
            _ => None,
        };
        Ok(Results {
            as_of: Some(at(as_of)?),
            capital_usd: accounting.journal.capital_usd,
            balance_usd: accounting.settled_balance,
            equity_usd: accounting.equity,
            realized_pnl_usd: total(trades.iter().map(|trade| trade.pnl))?,
            unrealized_pnl_usd: accounting.unrealized_price_pnl,
            fees_usd: total(trades.iter().map(|trade| trade.fees))?,
            funding_usd: total(trades.iter().map(|trade| trade.funding))?,
            closed_trades: closed().count(),
            winning_trades: closed().filter(|trade| trade.pnl > Decimal::ZERO).count(),
            funding_pending: trades.iter().any(|trade| {
                let held_until = trade.exit().map_or(as_of, |exit| exit.timestamp);
                hour(held_until) > hour(risk.funding_complete_through)
            }),
            position,
        })
    }

    /// The trade with this ID, or `None`. An ID is unique within the bot.
    pub fn trade(&self, id: &str) -> Result<Option<TradeView>, String> {
        let Some(saved) = &self.saved else {
            return Ok(None);
        };
        trades(&saved.risk.events, &saved.risk.funding)
            .map_err(|error| error.0)?
            .iter()
            .enumerate()
            .find(|(_, trade)| trade.entry.trade_id == id)
            .map(|(index, trade)| TradeView::new(index + 1, trade))
            .transpose()
    }

    /// Up to `limit` trades older than number `before`, newest first.
    pub fn trades(&self, before: Option<usize>, limit: usize) -> Result<TradePage, String> {
        let Some(saved) = &self.saved else {
            return Ok(TradePage {
                items: Vec::new(),
                next: None,
            });
        };
        let trades = trades(&saved.risk.events, &saved.risk.funding).map_err(|error| error.0)?;
        let older = before.map_or(trades.len(), |number| number.saturating_sub(1));
        let items = trades
            .iter()
            .enumerate()
            .take(older)
            .rev()
            .take(limit)
            .map(|(index, trade)| TradeView::new(index + 1, trade))
            .collect::<Result<Vec<_>, _>>()?;
        let next = items
            .last()
            .map(|trade| trade.number)
            .filter(|number| *number > 1);
        Ok(TradePage { items, next })
    }
}
