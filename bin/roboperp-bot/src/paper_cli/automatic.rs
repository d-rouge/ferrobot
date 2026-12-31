//! Perpetual paper scheduling. Only the main loop mutates the ledger. REST work
//! runs independently so an unavailable candle cannot delay a watchdog.
use super::{CliClock, PaperEvent, PaperRuntime, PaperRuntimeConfig, PaperSession};
use crate::providers::PaperSource;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use domain::model::{Candle, Timeframe, Timestamp};
use exchange_port::PaperFeed;
use roboperp_bot::{
    paper_runtime::{timeframe_ms, FundingRateEntry},
    paper_session::{ConfiguredStrategy, PaperQuote},
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io, sync::Arc, time::Duration};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{interval, MissedTickBehavior},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Lines = mpsc::Receiver<(usize, io::Result<String>)>;

fn boundary(now: i64, ms: i64) -> Result<i64> {
    let time = DateTime::from_timestamp_millis(now).ok_or("invalid live clock")?;
    Ok(time
        .duration_trunc(TimeDelta::try_milliseconds(ms).ok_or("invalid interval")?)?
        .timestamp_millis())
}

struct Frame {
    depth: usize,
    // Last complete REST window, distinct from any restored ledger data.
    through: Option<i64>,
    retry_at: i64,
    busy: bool,
}

impl Frame {
    fn window(&self, restored: Option<i64>, end: i64, ms: i64) -> Result<(i64, usize)> {
        let previous = self.through.or(restored);
        if previous.is_some_and(|at| at > end || at < 0 || at % ms != 0) {
            return Err("invalid persisted provider candle boundary".into());
        }
        let missing = previous.map_or(0, |at| (end - at) / ms);
        let initial = if self.through.is_none() {
            self.depth
        } else {
            1
        };
        let count = usize::try_from(missing)?.max(initial);
        // Page forwards. A long outage must not skip protection bars.
        let target = if count > 500 {
            end - (missing - 500) * ms
        } else {
            end
        };
        Ok((target, count.min(500)))
    }
}

pub(super) struct Plan {
    frames: BTreeMap<i64, Frame>,
    entry: i64,
    consumed: i64,
    max_age: i64,
    stop_on_eof: bool,
}

impl Plan {
    /// Let the parent process end the session by closing standard input. It
    /// also ends when the parent dies, so no unattended bot is left behind.
    pub(super) fn stop_on_eof(mut self, stop: bool) -> Self {
        self.stop_on_eof = stop;
        self
    }

    pub(super) fn new(
        source: PaperSource,
        config: &PaperRuntimeConfig,
        strategy: Option<&ConfiguredStrategy>,
        now: i64,
    ) -> Result<Self> {
        let entry = config.entry_interval_ms;
        let mut frames = BTreeMap::<i64, Frame>::new();
        let mut require = |ms, depth| -> Result<()> {
            let frame = Timeframe(timeframe_ms(ms));
            if source.interval_ms(&frame)? != u64::try_from(ms)? {
                return Err("unsupported provider interval".into());
            }
            let row = frames.entry(ms).or_insert(Frame {
                depth,
                through: None,
                retry_at: 0,
                busy: false,
            });
            row.depth = row.depth.max(depth);
            Ok(())
        };
        // Protective fills and funding valuation always use five-minute closes.
        require(300_000, 2)?;
        require(
            entry,
            strategy.map_or(1, |(_, settings)| settings.entry_history_bars),
        )?;
        if let Some((strategy, settings)) = strategy {
            require(strategy.trend_duration_ms(), settings.trend_history_bars)?;
        }
        if let Some(exit) = &config.strategy_exit {
            let depth = exit
                .slow_period
                .checked_add(1)
                .ok_or("invalid strategy exit history")?;
            require(exit.interval_ms, depth)?;
        }
        Ok(Self {
            frames,
            entry,
            consumed: boundary(now, entry)?,
            max_age: config.max_data_age_ms,
            stop_on_eof: false,
        })
    }

    fn ready(&self, now: i64) -> Result<bool> {
        for (ms, frame) in &self.frames {
            if frame.through != Some(boundary(now, *ms)?) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn decision(&self, now: i64, quote: i64, observed: i64) -> Result<Option<i64>> {
        let close = boundary(now, self.entry)?;
        Ok((close > self.consumed
            && quote >= close
            && quote >= observed
            && now - quote <= self.max_age
            && self.ready(now)?)
        .then_some(close))
    }

    fn schedule(
        &mut self,
        rt: &PaperRuntime,
        feed: &Arc<dyn PaperFeed>,
        jobs: &mut JoinSet<Update>,
        now: i64,
    ) -> Result<()> {
        for (&ms, frame) in &mut self.frames {
            let end = boundary(now, ms)?;
            if frame.busy || now - end < 1_000 || now < frame.retry_at || frame.through == Some(end)
            {
                continue;
            }
            let tf = timeframe_ms(ms);
            let restored = rt.latest_candle_close(&tf);
            let (target, count) = frame.window(restored, end, ms)?;
            let at = Timestamp(target.try_into()?);
            let provider = feed.clone();
            frame.busy = true;
            jobs.spawn(async move {
                let bars = provider.history(Timeframe(tf), count, at).await;
                Update::Candles { ms, target, bars }
            });
        }
        Ok(())
    }
}

enum Update {
    Candles {
        ms: i64,
        target: i64,
        bars: std::result::Result<Vec<Candle>, exchange_port::ExchangeError>,
    },
    Funding {
        at: i64,
        rate: std::result::Result<domain::Decimal, exchange_port::ExchangeError>,
    },
}

fn store(rt: &PaperRuntime, bars: Vec<Candle>) -> Result<()> {
    for bar in bars {
        let candle = paper_venue::Candle {
            open_time: bar.open_time.0.try_into()?,
            close_time: bar
                .close_time
                .0
                .checked_add(1)
                .ok_or("invalid candle close")?
                .try_into()?,
            open: bar.open.as_f64(),
            high: bar.high.as_f64(),
            low: bar.low.as_f64(),
            close: bar.close.as_f64(),
        };
        rt.feed_candle_with_volume(
            &bar.timeframe.0,
            candle,
            Some(bar.volume),
            bar.observed_at.0.try_into()?,
        )?;
    }
    Ok(())
}

pub(super) async fn run(
    mut plan: Plan,
    feed: Arc<dyn PaperFeed>,
    session: &PaperSession,
    clock: &mut CliClock,
    lines: &mut Lines,
    persist: impl Fn(&PaperRuntime) -> std::result::Result<(), String> + Copy,
    mut emit: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let name = feed.details().provider;
    let rt = session.runtime();
    rt.set_without_prices(true);
    let mut jobs = JoinSet::new();
    let mut tick = interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut input_open = true;
    let mut funding_busy = false;
    let mut funding_retry = 0;
    let mut last_book: Option<i64> = None;
    let mut connected = false;
    let mut warmed = false;
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    enum Wake {
        Tick,
        Input(Option<(usize, io::Result<String>)>),
        Data(Update),
    }
    loop {
        let wake = tokio::select! {
            stopped=&mut stop=>{stopped?;break}
            line=lines.recv(),if input_open=>Wake::Input(line),
            update=jobs.join_next(),if !jobs.is_empty()=>Wake::Data(update.ok_or("missing provider update")??),
            _=tick.tick()=>Wake::Tick,
        };
        let now = Utc::now().timestamp_millis();
        match wake {
            Wake::Input(None) if plan.stop_on_eof => break,
            Wake::Input(None) => input_open = false,
            Wake::Input(Some((_, line))) => {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let event: PaperEvent = serde_json::from_str(&line)?;
                if !matches!(
                    event,
                    PaperEvent::Pause { .. } | PaperEvent::NextWakeup { .. }
                ) {
                    return Err(
                        "only pause and next_wakeup are accepted during automatic paper operation"
                            .into(),
                    );
                }
                emit(session.dispatch(event, clock, persist).await?)?;
            }
            Wake::Data(update) => match update {
                Update::Candles { ms, target, bars } => {
                    let frame = plan
                        .frames
                        .get_mut(&ms)
                        .ok_or("unknown provider interval")?;
                    frame.busy = false;
                    match bars {
                        Ok(bars) => {
                            let count = bars.len();
                            store(rt, bars)?;
                            frame.through = Some(target);
                            persist(rt)?;
                            emit(
                                json!({"event":format!("{name}_history"),"timeframe":timeframe_ms(ms),"count":count,"through":target}),
                            )?;
                        }
                        Err(e) if e.is_retryable() => {
                            frame.retry_at = now + 5_000;
                            emit(
                                json!({"event":format!("{name}_history_pending"),"timeframe":timeframe_ms(ms),"error":e.message()}),
                            )?;
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                Update::Funding { at, rate } => {
                    funding_busy = false;
                    match rate {
                        Ok(rate) => {
                            rt.feed_funding_entry(FundingRateEntry { time: at, rate })?;
                            persist(rt)?;
                            emit(json!({"event":"funding_rate_accepted","time":at}))?;
                        }
                        Err(e) => {
                            funding_retry = now + 60_000;
                            emit(
                                json!({"event":format!("{name}_funding_pending"),"time":at,"error":e.message()}),
                            )?;
                        }
                    }
                }
            },
            Wake::Tick => {
                rt.mark_loop(now);
                if let Some(timer) = session.wake_due(now, persist).await? {
                    emit(timer)?
                }
                plan.schedule(rt, &feed, &mut jobs, now)?;
                if let Some(hour) = rt
                    .missing_funding_hour(now)?
                    .filter(|_| !funding_busy && now >= funding_retry)
                {
                    let provider = feed.clone();
                    let at = Timestamp(hour.try_into()?);
                    funding_busy = true;
                    jobs.spawn(async move {
                        Update::Funding {
                            at: hour,
                            rate: provider.settlement_at(at).await,
                        }
                    });
                }
                let quote = feed.latest_quote()?;
                rt.set_without_prices(!quote.as_ref().is_some_and(|(_, time)| {
                    i64::try_from(time.0).is_ok_and(|at| now - at <= plan.max_age)
                }));
                let Some((book, time)) = quote else {
                    if connected {
                        let details = feed.details();
                        emit(json!({
                            "event":format!("{name}_book_unavailable"),
                            "state":details.link,
                            "reason":details.last_failure,
                        }))?;
                        connected = false;
                    }
                    continue;
                };
                let at = i64::try_from(time.0)?;
                if now - at > plan.max_age {
                    continue;
                }
                if !connected {
                    emit(
                        json!({"event":format!("{name}_connected"),"at":at,"reconnects":feed.details().reconnects}),
                    )?;
                    connected = true;
                }
                let ready = plan.ready(now)?;
                if ready && !warmed {
                    warmed = true;
                    emit(json!({"event":format!("{name}_warmup_complete"),"at":now}))?;
                }
                let decision = plan.decision(now, at, rt.observation_time())?;
                let review = rt.needs_wakeup() && last_book.is_none_or(|last| at - last >= 1000);
                if decision.is_none() && !review {
                    continue;
                }
                let id = format!("{name}:book:{at}");
                if let Some(close) = decision {
                    let quote = PaperQuote {
                        bid: book.bid,
                        ask: book.ask,
                        bid_size: book.bid_size,
                        ask_size: book.ask_size,
                        bid_levels: book.bid_levels,
                        ask_levels: book.ask_levels,
                    };
                    let event = PaperEvent::Book {
                        event_id: id,
                        quote,
                        observed_at_ms: at,
                        funding: None,
                    };
                    emit(session.dispatch(event, clock, persist).await?)?;
                    plan.consumed = close;
                } else {
                    // A risk review must not evaluate the warmup or an incomplete window.
                    let action = rt.on_book(&id, &book, at, None).await?;
                    persist(rt)?;
                    emit(serde_json::to_value(action)?)?;
                }
                last_book = Some(at);
            }
        }
    }
    persist(rt)?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    fn plan(now: i64) -> Plan {
        let start = match serde_json::from_str(include_str!(
            "../../../../crates/adapters/lighter/examples/automatic.ndjson"
        ))
        .unwrap()
        {
            PaperEvent::Start(start) => Some(start),
            _ => None,
        }
        .unwrap();
        let (config, strategy) = start.build().unwrap();
        Plan::new(PaperSource::Lighter, &config, strategy.as_ref(), now).unwrap()
    }

    #[test]
    fn waits_for_all_coincident_closes_and_a_fresh_post_close_quote() {
        let end = 1_800_000_000_000;
        let mut plan = plan(end - 1);
        assert_eq!(plan.frames.len(), 2);
        plan.frames.get_mut(&60_000).unwrap().through = Some(end);
        let now = end + 2_000;
        assert!(plan.decision(now, now, now).unwrap().is_none());
        plan.frames.get_mut(&300_000).unwrap().through = Some(end);
        assert!(plan.decision(now, end - 1, end - 1).unwrap().is_none());
        assert!(plan.decision(now, now - 1, now).unwrap().is_none());
        assert!(plan
            .decision(now + plan.max_age + 1, now, now)
            .unwrap()
            .is_none());
        let close = plan.decision(now, now, now).unwrap().unwrap();
        assert_eq!(close, end);
        plan.consumed = close;
        assert!(plan.decision(now + 1, now + 1, now).unwrap().is_none());
    }

    #[test]
    fn startup_and_restart_never_trade_the_warmup_window() {
        let now = 1_800_000_002_000;
        let mut p = plan(now);
        for (&ms, frame) in &mut p.frames {
            let end = boundary(now, ms).unwrap();
            assert_eq!(frame.window(Some(end), end, ms).unwrap().1, frame.depth);
            frame.through = Some(end);
        }
        assert!(p.ready(now).unwrap());
        assert!(p.decision(now, now, now).unwrap().is_none());
    }

    #[test]
    fn recovery_pages_from_the_last_close_without_skipping_bars() {
        let mut p = plan(1_800_000_000_000);
        let ms = 300_000;
        let frame = p.frames.get_mut(&ms).unwrap();
        let end = 1_800_000_000_000;
        let previous = end - 520 * ms;
        let (through, count) = frame.window(Some(previous), end, ms).unwrap();
        assert!(through < end);
        assert_eq!(through - previous, count as i64 * ms);
        frame.through = Some(through);
        let (finish, remaining) = frame.window(None, end, ms).unwrap();
        assert_eq!(finish, end);
        assert_eq!(remaining + count, 520);
        assert!(frame.window(None, through - ms, ms).is_err());
    }
}
