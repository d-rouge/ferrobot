use std::io::{self, BufRead, Write};

use risk_engine::{EntryReview, ExitReview, PerpetualRisk, RiskConfig, RiskDay, RiskSchedule};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
enum ReviewEvent {
    OpenDay {
        at_ms: i64,
        settled_balance: domain::Decimal,
        unrealized_price_pnl: domain::Decimal,
        allocation_ceiling: domain::Decimal,
    },
    Entry {
        review: Box<EntryReview>,
    },
    OpenPosition {
        review: Box<ExitReview>,
    },
    NextWakeup {
        schedule: RiskSchedule,
        now_ms: i64,
        last_review_ms: i64,
        next_settlement_ms: Option<i64>,
        reviewed_settlement_ms: Option<i64>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReviewHeader {
    contract: String,
    config: RiskConfig,
    max_data_age_ms: i64,
}

pub fn run(mode: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    if mode == "risk-contract" {
        serde_json::to_writer(&mut out, &PerpetualRisk::CONTRACT)?;
        writeln!(out)?;
        out.flush()?;
        return Ok(());
    }

    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    let header = lines
        .next()
        .transpose()?
        .ok_or("missing risk contract header")?;
    let header: ReviewHeader = serde_json::from_str(&header)?;
    if header.contract != PerpetualRisk::CONTRACT.id {
        return Err("unsupported risk contract".into());
    }
    let policy = PerpetualRisk::new(header.config, header.max_data_age_ms)?;
    for (index, line) in lines.enumerate() {
        let line = line?;
        let event: ReviewEvent = serde_json::from_str(&line)
            .map_err(|error| format!("risk event on line {}: {error}", index + 2))?;
        match event {
            ReviewEvent::OpenDay {
                at_ms,
                settled_balance,
                unrealized_price_pnl,
                allocation_ceiling,
            } => {
                let day = RiskDay::open(
                    at_ms,
                    settled_balance,
                    unrealized_price_pnl,
                    allocation_ceiling,
                )?;
                serde_json::to_writer(&mut out, &day)?;
            }
            ReviewEvent::Entry { review } => {
                serde_json::to_writer(&mut out, &policy.review_entry(&review)?)?;
            }
            ReviewEvent::OpenPosition { review } => {
                serde_json::to_writer(&mut out, &policy.review_open(&review)?)?;
            }
            ReviewEvent::NextWakeup {
                schedule,
                now_ms,
                last_review_ms,
                next_settlement_ms,
                reviewed_settlement_ms,
            } => {
                let wakeup = schedule.next_wakeup(
                    now_ms,
                    last_review_ms,
                    next_settlement_ms,
                    reviewed_settlement_ms,
                )?;
                serde_json::to_writer(&mut out, &wakeup)?;
            }
        }
        writeln!(out)?;
        out.flush()?;
    }
    Ok(())
}
