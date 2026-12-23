//! Post-run accounting. Late funding is attributed at settlement, never
//! injected into the strategy's historical view.
use std::collections::BTreeMap;

use domain::{Decimal as D, Timestamp};
use journal::{EventType, JournalEvent, OpenPosition, RiskJournal};
use roboperp_bot::{paper_session::ValuationBar, risk_runtime::PersistedRiskState};
use serde_json::{json, Value};

const OVERFLOW: &str = "backtest accounting overflow";
fn add(a: D, b: D) -> Result<D, String> {
    a.checked_add(b).ok_or_else(|| OVERFLOW.into())
}
fn sub(a: D, b: D) -> Result<D, String> {
    a.checked_sub(b).ok_or_else(|| OVERFLOW.into())
}
fn mul(a: D, b: D) -> Result<D, String> {
    a.checked_mul(b).ok_or_else(|| OVERFLOW.into())
}
fn ratio(a: D, b: D) -> Result<Option<D>, String> {
    if b.is_zero() {
        Ok(None)
    } else {
        a.checked_div(b).map(Some).ok_or_else(|| OVERFLOW.into())
    }
}
fn gross(entry: &JournalEvent, price: D, qty: D) -> Result<D, String> {
    journal::gross_pnl(entry.direction, entry.price, price, qty).map_err(|e| e.0)
}

#[derive(Default)]
struct Point<'a> {
    // Prefer a new book over the preceding close at the same market time.
    mark: Option<(Timestamp, bool, D)>,
    fill: Option<&'a JournalEvent>,
    adjustment: D,
}

fn curve(
    risk: &PersistedRiskState,
    bars: &[ValuationBar],
    start: Timestamp,
    end: Timestamp,
) -> Result<(Value, D, D), String> {
    let mut points = BTreeMap::<Timestamp, Point>::new();
    points.entry(start).or_default();
    points.entry(end).or_default();
    for bar in bars {
        if bar.open_time >= start {
            points.entry(bar.open_time).or_default().mark =
                Some((bar.open_time, true, bar.midpoint));
        }
        if let Some(obs) = bar.observed {
            if obs.at >= start {
                let p = points.entry(obs.at).or_default();
                p.mark = p.mark.max(Some((obs.close_time, false, obs.close)));
            }
        }
    }
    for event in &risk.events {
        let p = points.entry(event.timestamp).or_default();
        p.fill = Some(event);
        p.adjustment = add(p.adjustment, event.funding.unwrap_or_default())?;
    }
    for payment in &risk.funding {
        let p = points.entry(payment.settled_at).or_default();
        p.adjustment = sub(p.adjustment, payment.amount)?;
    }
    let seed = risk.seed_capital;
    let (mut balance, mut peak, mut equity) = (seed, seed, seed);
    let (mut adjustment, mut worst) = (D::ZERO, D::ZERO);
    let mut mark = None;
    let mut position: Option<&OpenPosition> = None;
    let mut previous = start;
    let mut exposed = 0u64;
    let mut samples = Vec::new();
    samples
        .try_reserve(points.len())
        .map_err(|e| e.to_string())?;
    for (at, p) in points {
        if at < start || at > end {
            return Err("accounting outside scoring window".into());
        }
        if position.is_some() {
            exposed += at.0 - previous.0;
        }
        previous = at;
        mark = mark.max(p.mark);
        adjustment = add(adjustment, p.adjustment)?;
        if let Some(fill) = p.fill {
            balance = fill.balance;
            position = fill.position.as_ref();
        }
        let cash = add(balance, adjustment)?;
        let price = mark.map(|m| m.2);
        let (unrealized, notional) = if let Some(pos) = position {
            let price = price.ok_or("missing mark during exposure")?;
            (
                journal::gross_pnl(pos.direction, pos.entry_price, price, pos.quantity)
                    .map_err(|e| e.0)?,
                mul(price, pos.quantity)?,
            )
        } else {
            (D::ZERO, D::ZERO)
        };
        equity = add(cash, unrealized)?;
        peak = peak.max(equity);
        let drawdown = ratio(sub(peak, equity)?, peak)?.ok_or("invalid peak")?;
        worst = worst.max(drawdown);
        samples.push(json!({"at":at,"mark":price,"cash":cash,"equity":equity,"unrealized":unrealized,"notional":notional,"drawdown":drawdown}));
    }
    let price = mark.ok_or("missing final mark")?.2;
    let state = journal::replay(&risk.events, seed, &risk.capital_epochs, end).map_err(|e| e.0)?;
    if state.balance != balance || state.position.as_ref() != position {
        return Err("journal replay mismatch".into());
    }
    if risk.funding_complete_through >= end {
        let scope = risk.scope.as_ref().ok_or("missing risk scope")?;
        let verified = RiskJournal {
            bot_name: &scope.bot_name,
            network: &scope.network,
            market: &scope.market,
            mode: scope.mode,
            events: &risk.events,
            funding: &risk.funding,
            funding_complete_through: risk.funding_complete_through,
            capital_epochs: &risk.capital_epochs,
            seed_capital: seed,
        }
        .mark_to_market(end, Some(price))
        .map_err(|e| e.0)?;
        if verified.equity != equity {
            return Err("risk equity mismatch".into());
        }
    }
    let net = sub(equity, seed)?;
    Ok((
        json!({"curve":samples,"max_drawdown":worst,"exposure":ratio(exposed.into(),D::from(end.0-start.0))?,
        "initial_capital":seed,"final_equity":equity,"net_pnl":net,"net_return":ratio(net,seed)?}),
        price,
        net,
    ))
}

#[derive(Default)]
struct Stats {
    closed: u64,
    wins: u64,
    gains: D,
    losses: D,
    sum_r: D,
}
impl Stats {
    fn record(&mut self, net: D, r: D) -> Result<(), String> {
        self.closed += 1;
        if net > D::ZERO {
            self.wins += 1;
            self.gains = add(self.gains, net)?;
        } else {
            self.losses = sub(self.losses, net)?;
        }
        self.sum_r = add(self.sum_r, r)?;
        Ok(())
    }
    fn summary(&self) -> Result<Value, String> {
        Ok(
            json!({"closed":self.closed,"win_rate":ratio(self.wins.into(),self.closed.into())?,
            "expectancy_r":ratio(self.sum_r,self.closed.into())?,"profit_factor":ratio(self.gains,self.losses)?,
            "closed_net":sub(self.gains,self.losses)?}),
        )
    }
}

pub(super) fn build(
    risk: &PersistedRiskState,
    bars: &[ValuationBar],
    start: Timestamp,
    end: Timestamp,
    regimes: Option<&BTreeMap<String, String>>,
) -> Result<Value, String> {
    let (account, mark, expected) = curve(risk, bars, start, end)?;
    let mut payments = BTreeMap::new();
    for payment in &risk.funding {
        let paid = payments.entry(&payment.trade_id).or_insert(D::ZERO);
        *paid = add(*paid, payment.amount)?;
    }
    let mut stats = Stats::default();
    let mut groups = BTreeMap::<(&str, &str), Stats>::new();
    let mut trades = Vec::new();
    let mut total = D::ZERO;
    for fills in risk
        .events
        .split_inclusive(|fill| fill.event_type == EventType::Close)
    {
        let entry = fills.first().ok_or("missing entry")?;
        let last = fills.last().ok_or("missing fill")?;
        let exit = (last.event_type == EventType::Close).then_some(last);
        let funding = payments.remove(&entry.trade_id).unwrap_or_default();
        let initial = mul(sub(entry.price, entry.stop)?.abs(), entry.quantity)?;
        let (mut fees, mut slippage, mut realized) = (D::ZERO, D::ZERO, D::ZERO);
        let (mut low, mut high) = (entry.price, entry.price);
        for fill in fills {
            fees = add(fees, fill.fee)?;
            slippage = add(slippage, mul(fill.slippage, fill.quantity)?)?;
            if fill.event_type != EventType::Open {
                realized = add(realized, gross(entry, fill.price, fill.quantity)?)?;
                low = low.min(fill.price);
                high = high.max(fill.price);
            }
        }
        // Intrabar order is unknown on the triggering candle.
        let until = exit.map_or(end, |e| {
            e.trigger_candle
                .as_ref()
                .map_or(e.timestamp, |c| Timestamp(c.open_time.0))
        });
        let offset = bars.partition_point(|b| b.open_time < entry.timestamp);
        for bar in bars.iter().skip(offset).take_while(|b| b.open_time < until) {
            if let Some(obs) = bar.observed {
                if obs.close_time <= until {
                    low = low.min(obs.low);
                    high = high.max(obs.high);
                }
            }
        }
        let unrealized = if let Some(pos) = &last.position {
            low = low.min(mark);
            high = high.max(mark);
            gross(entry, mark, pos.quantity)?
        } else {
            D::ZERO
        };
        let a = gross(entry, low, D::ONE)?;
        let b = gross(entry, high, D::ONE)?;
        let net = sub(sub(add(realized, unrealized)?, fees)?, funding)?;
        total = add(total, net)?;
        let r = ratio(net, initial)?.ok_or("zero initial trade risk")?;
        let (regime, module) = if regimes.is_some() {
            match regimes
                .and_then(|m| m.get(&entry.trade_id))
                .map(String::as_str)
            {
                Some("BULL") => ("BULL", "vwap-pullback"),
                Some("BEAR") => ("BEAR", "flag-retest"),
                Some("LATERAL") => ("LATERAL", "bb-rsi"),
                _ => return Err("missing entry regime".into()),
            }
        } else {
            ("", strategies::STRATEGY_ID)
        };
        if exit.is_some() {
            stats.record(net, r)?;
            groups.entry((regime, module)).or_default().record(net, r)?;
        }
        trades.push(json!({"trade_id":entry.trade_id,"direction":entry.direction,"opened_at":entry.timestamp,
            "entry_reason":entry.reason,"closed_at":exit.map(|e|e.timestamp),"exit_reason":exit.map(|e|e.reason),
            "initial_risk":initial,"mae_price":a.min(b).abs(),"mfe_price":a.max(b),"fees":fees,
            "slippage":slippage,"funding":funding,"gross_realized":realized,"unrealized":unrealized,"net":net,"r":r}));
        if regimes.is_some() {
            let fields = trades
                .last_mut()
                .and_then(Value::as_object_mut)
                .ok_or("missing trade")?;
            fields.insert("regime".into(), json!(regime));
            fields.insert("module".into(), json!(module));
        }
    }
    if !payments.is_empty() || total != expected {
        return Err("trade and journal equity mismatch".into());
    }
    let summary = stats.summary()?;
    let mut breakdown = vec![];
    if regimes.is_some() {
        for (regime, module) in [
            ("BEAR", "flag-retest"),
            ("BULL", "vwap-pullback"),
            ("LATERAL", "bb-rsi"),
        ] {
            let statistics = groups.entry((regime, module)).or_default().summary()?;
            breakdown.push(json!({"regime":regime,"module":module,"statistics":statistics}));
        }
    } else {
        breakdown
            .push(json!({"module":strategies::STRATEGY_ID,"regime":null,"statistics":summary}));
    }
    Ok(
        json!({"account":account,"trade_count":trades.len(),"trades":trades,"statistics":summary,"breakdown":breakdown}),
    )
}
