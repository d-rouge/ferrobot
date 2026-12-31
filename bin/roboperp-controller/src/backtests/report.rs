//! The final record of the bot, reduced to what the panel shows.
use crate::results;
use crate::settings::SPREAD_BPS;
use chrono::{DateTime, Utc};
use domain::Decimal;
use journal::{JournalEvent, SettledFunding};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Points of the equity curve that are kept.
const POINTS: usize = 500;

/// What the queue saves for a completed backtest.
#[derive(Clone, Debug)]
pub struct Outcome {
    pub summary: Value,
    pub report: Value,
    /// Oldest first, in the format of the trades of a bot.
    pub trades: Value,
}

#[derive(Deserialize)]
struct Record {
    result_hash: String,
    experiment_hash: String,
    dataset_sha256: String,
    experiment_spec: Spec,
    journal: Vec<JournalEvent>,
    funding_payments: Vec<SettledFunding>,
    net_results_complete: bool,
    decisions: u64,
    report: Report,
}

#[derive(Deserialize)]
struct Spec {
    engine_version: String,
}

#[derive(Deserialize)]
struct Report {
    account: Account,
    statistics: Statistics,
}

#[derive(Deserialize)]
struct Account {
    curve: Vec<Sample>,
    max_drawdown: Decimal,
    exposure: Decimal,
    initial_capital: Decimal,
    final_equity: Decimal,
    net_pnl: Decimal,
    net_return: Decimal,
}

#[derive(Deserialize)]
struct Sample {
    at: i64,
    mark: Option<Decimal>,
    equity: Decimal,
    drawdown: Decimal,
}

#[derive(Deserialize)]
struct Statistics {
    win_rate: Option<Decimal>,
    expectancy_r: Option<Decimal>,
    profit_factor: Option<Decimal>,
}

/// Ratios are plain numbers, amounts stay exact strings.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Summary {
    capital_usd: Decimal,
    final_equity_usd: Decimal,
    net_pnl_usd: Decimal,
    net_return: f64,
    /// Change of the market price over the same period.
    market_return: Option<f64>,
    max_drawdown: f64,
    /// Fraction of the time with an open position.
    exposure: f64,
    closed_trades: usize,
    winning_trades: usize,
    win_rate: Option<f64>,
    profit_factor: Option<f64>,
    /// Mean result of a closed trade, in multiples of its initial risk.
    expectancy_r: Option<f64>,
    fees_usd: Decimal,
    funding_usd: Decimal,
    /// The last trade was still open at the end. It is valued at the market.
    open_at_end: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Point {
    at: DateTime<Utc>,
    equity_usd: Decimal,
    drawdown: f64,
}

/// Keep the lowest and the highest equity of each stretch, so a thinner curve
/// still shows every peak and every fall.
fn thin(curve: &[Sample]) -> Vec<&Sample> {
    if curve.len() <= POINTS {
        return curve.iter().collect();
    }
    let size = curve.len().div_ceil(POINTS / 2 - 1);
    let mut kept: Vec<&Sample> = curve.first().into_iter().collect();
    for stretch in curve.chunks(size) {
        kept.extend(stretch.iter().min_by_key(|sample| sample.equity));
        kept.extend(stretch.iter().max_by_key(|sample| sample.equity));
    }
    kept.extend(curve.last());
    kept.sort_by_key(|sample| sample.at);
    kept.dedup_by_key(|sample| sample.at);
    kept
}

pub(super) fn read(record: &str, job: &Value) -> Result<Outcome, String> {
    let record: Record = serde_json::from_str(record).map_err(|error| error.to_string())?;
    let account = &record.report.account;
    let statistics = &record.report.statistics;
    let trades = results::render(&record.journal, &record.funding_payments)?;
    let mut marks = account.curve.iter().filter_map(|sample| sample.mark);
    let first = marks.next();
    let market_return = first.zip(marks.next_back()).and_then(|(first, last)| {
        let change = last.checked_sub(first)?.checked_div(first)?;
        Some(change.as_f64())
    });
    let curve = thin(&account.curve)
        .into_iter()
        .map(|sample| {
            Ok(Point {
                at: DateTime::from_timestamp_millis(sample.at).ok_or("invalid curve time")?,
                equity_usd: sample.equity,
                drawdown: sample.drawdown.as_f64(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let number = |ratio: Option<Decimal>| ratio.map(|ratio| ratio.as_f64());
    let summary = Summary {
        capital_usd: account.initial_capital,
        final_equity_usd: account.final_equity,
        net_pnl_usd: account.net_pnl,
        net_return: account.net_return.as_f64(),
        market_return,
        max_drawdown: account.max_drawdown.as_f64(),
        exposure: account.exposure.as_f64(),
        closed_trades: trades.closed,
        winning_trades: trades.winning,
        win_rate: number(statistics.win_rate),
        profit_factor: number(statistics.profit_factor),
        expectancy_r: number(statistics.expectancy_r),
        fees_usd: trades.fees,
        funding_usd: trades.funding,
        open_at_end: trades.open,
    };
    let risk = |name: &str| job.pointer(&format!("/risk/{name}")).cloned();
    let report = json!({
        "curve": curve,
        "decisions": record.decisions,
        "assumptions": {
            "source": "lighter",
            "feeBps": risk("fee_bps"),
            "slippageBps": risk("slippage_bps"),
            "spreadBps": SPREAD_BPS,
            "fundingComplete": record.net_results_complete,
        },
        "engineVersion": record.experiment_spec.engine_version,
        "datasetHash": record.dataset_sha256,
        "experimentHash": record.experiment_hash,
        "resultHash": record.result_hash,
    });
    Ok(Outcome {
        summary: serde_json::to_value(summary).map_err(|error| error.to_string())?,
        report,
        trades: trades.items,
    })
}
