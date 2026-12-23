//! Historical feeds supply one batch per observation timestamp. Source
//! sequence is the order within the batch, including ties on captured feeds.
use super::{
    action_json, add_field, Decisions, FundingForecast, MarketQuote, PaperClock, PaperEvent,
    PaperRuntime, PaperSession, RiskSignal,
};
use journal::OpenPosition;
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoricalOrder {
    Captured,
    Generated,
}

impl HistoricalOrder {
    pub fn version(self) -> &'static str {
        match self {
            Self::Captured => "paper/captured/v1",
            Self::Generated => "paper/generated/v1",
        }
    }
}

pub struct HistoricalBatch {
    pub at_ms: i64,
    pub events: Vec<PaperEvent>,
}

pub struct HistoricalResult {
    pub ordering: &'static str,
    pub open_position: Option<OpenPosition>,
    pub unfilled: Option<String>,
}

impl Decisions {
    pub(super) fn resume(session: &PaperSession) -> Result<Self, String> {
        let activation = session.activation.clone();
        match session.runtime.staged_decisions() {
            Some(saved) if saved.activation != activation => {
                Err("staged strategy activation changed".into())
            }
            Some(saved) => {
                if let Some((id, signal)) = &saved.pending {
                    let close = signal.candle_close_time;
                    let rt = session.runtime();
                    let expected = format!("strategy:{}:{close}", rt.entry_frame());
                    if id != &expected
                        || saved.last_close != Some(close)
                        || close > rt.observation_time()
                        || signal.candle_open_time < 0
                        || signal.market != rt.paper_config().market
                        || signal.entry_interval_ms != rt.paper_config().entry_interval_ms
                        || close.checked_sub(signal.candle_open_time)
                            != Some(signal.entry_interval_ms)
                    {
                        return Err("invalid pending paper decision".into());
                    }
                }
                Ok(saved)
            }
            None => Ok(Self {
                activation,
                ..Self::default()
            }),
        }
    }

    pub(super) async fn observe(
        &mut self,
        session: &PaperSession,
        event: PaperEvent,
        at_ms: i64,
    ) -> Result<Value, String> {
        let rate = match &event {
            PaperEvent::FundingRate { time, .. } | PaperEvent::OracleSettlement { time, .. } => {
                Some(*time)
            }
            PaperEvent::Signal { .. }
                if session.activation.is_some() || session.router.is_some() =>
            {
                return Err("activated sessions generate their own signals".into())
            }
            _ => None,
        };
        let mut response = session.apply(event, Some(self)).await?;
        if let Some(time) = rate {
            let id = format!("historical:funding:{time}:{at_ms}");
            let action = session.runtime.on_funding_settled(&id, at_ms, None).await?;
            add_field(&mut response, "settlement", action_json(action))?;
        }
        if self.activation.is_some() {
            session.runtime.save_decisions(self.clone());
        }
        Ok(response)
    }

    pub(super) async fn closed(
        &mut self,
        session: &PaperSession,
        frame: &str,
        bar: strategies::Candle,
        at: i64,
        response: &mut Value,
    ) -> Result<(), String> {
        let close = bar.close_time;
        let rt = session.runtime();
        if frame == "5m" && rt.position().is_some() {
            let action = rt
                .on_protection_event(&format!("historical:protection:{close}"), at)
                .await?;
            add_field(response, "protection", action_json(action))?;
        }
        if frame != rt.entry_frame() || self.last_close.is_some_and(|last| last >= close) {
            return Ok(());
        }
        let mut diagnostics = None;
        let evaluation = if let Some(router) = &session.router {
            let Some((evaluation, info)) = router.lock().await.evaluate(rt, &bar).await? else {
                return Ok(());
            };
            diagnostics = Some(info);
            evaluation
        } else {
            let Some((strategy, settings)) = &session.strategy else {
                return Ok(());
            };
            if let Some(activation) = &session.activation {
                let open = close
                    .checked_sub(strategy.entry_duration_ms())
                    .ok_or("invalid primary close")?;
                if open < activation.open_ms {
                    return Ok(());
                }
                if self.last_close.is_none() {
                    if open != activation.open_ms {
                        return Err("missing activation candle".into());
                    }
                    rt.require_warmup(strategy, *settings, close)?;
                }
            }
            let evaluation = rt.decide_closed_bar(strategy, *settings, close).await?;
            if let Some(activation) = &session.activation {
                if let domain::strategy::Readiness::NotReady { reason } = &evaluation.readiness {
                    return Err(format!("strategy not ready at {close}: {reason}"));
                }
                if self.last_close.is_none() {
                    if let Some(expected) = &activation.anchor {
                        let (actual, _) = rt
                            .strategy_snapshot()
                            .await
                            .ok_or("missing strategy activation")?;
                        if &actual.identity.anchor != expected {
                            return Err("strategy anchor mismatch".into());
                        }
                    }
                }
            }
            evaluation
        };
        let id = format!("strategy:{frame}:{close}");
        if let Some((previous, _)) = self.pending.take() {
            add_field(response, "unfilled", json!(previous))?;
        }
        self.last_close = Some(close);
        add_field(
            response,
            "decision",
            json!({"event_id":id,"readiness":evaluation.readiness,"signal":evaluation.signal}),
        )?;
        if let Some(info) = diagnostics {
            add_field(response, "diagnostics", json!(info))?;
        }
        if let Some(signal) = evaluation.signal {
            self.pending = Some((id, signal));
        }
        Ok(())
    }

    // A recorded signal's embedded quote is evidence at decision time.
    // Only a subsequent Book can supply execution liquidity.
    pub(super) fn signal(
        &mut self,
        id: String,
        signal: RiskSignal,
        at: i64,
    ) -> Result<Value, String> {
        if signal.candle_close_time > at
            || signal.entry_interval_ms <= 0
            || signal
                .candle_close_time
                .checked_sub(signal.candle_open_time)
                != Some(signal.entry_interval_ms)
        {
            return Err("invalid historical signal time".into());
        }
        if self
            .last_close
            .is_some_and(|last| last >= signal.candle_close_time)
        {
            return Err("duplicate or unordered historical decision".into());
        }
        self.last_close = Some(signal.candle_close_time);
        let mut result = json!({"event":"decision","event_id":id,"signal":signal});
        if let Some((previous, _)) = self.pending.replace((id, signal)) {
            add_field(&mut result, "unfilled", json!(previous))?;
        }
        Ok(result)
    }

    pub(super) async fn execute(
        &mut self,
        rt: &PaperRuntime,
        quote: &MarketQuote,
        at: i64,
        forecast: Option<&FundingForecast>,
        router: bool,
    ) -> Result<Option<Value>, String> {
        let Some((id, signal)) = self.pending.take() else {
            return Ok(None);
        };
        if at.saturating_sub(signal.candle_close_time) >= signal.entry_interval_ms {
            return Ok(Some(
                json!({"event_id":id,"outcome":"unfilled","reason":"expired"}),
            ));
        }
        if router {
            use risk_engine::{Direction, StopLoss, TakeProfit};
            let long = signal.direction == Direction::Long;
            let price = if long { quote.ask } else { quote.bid }.as_f64();
            let crossed = matches!(signal.stop_loss, StopLoss::Price(stop) if (long && stop >= price) || (!long && stop <= price))
                || matches!(signal.take_profit, Some(TakeProfit::Price(target)) if (long && target <= price) || (!long && target >= price));
            if crossed {
                return Ok(Some(
                    json!({"event_id":id,"outcome":"unfilled","reason":"gap_beyond_protection"}),
                ));
            }
        }
        Ok(Some(action_json(
            rt.on_signal(&id, &signal, quote, at, forecast).await?,
        )))
    }
}

pub(super) fn validate_observation(event: &PaperEvent, at_ms: i64) -> Result<(), String> {
    if event.observation_time().is_some_and(|at| at != at_ms) {
        return Err("event does not match observation batch".into());
    }
    match event {
        PaperEvent::Start(_) | PaperEvent::NextWakeup { .. } | PaperEvent::AdvanceTime { .. } => {
            Err("unexpected historical control event".into())
        }
        PaperEvent::Candle {
            open_time,
            quote,
            funding,
            ..
        } if *open_time < 0 || quote.is_some() || funding.is_some() => {
            Err("historical candles require nonnegative times and separate books".into())
        }
        PaperEvent::FundingRate { time, .. } | PaperEvent::OracleSettlement { time, .. }
            if *time > at_ms =>
        {
            Err("future settled rate".into())
        }
        PaperEvent::Book {
            funding: Some(f), ..
        }
        | PaperEvent::FundingSettled {
            funding: Some(f), ..
        }
        | PaperEvent::Signal {
            funding: Some(f), ..
        } if f.observed_at_ms > at_ms => Err("future funding forecast".into()),
        _ => Ok(()),
    }
}

fn advance(clock: &mut impl PaperClock, at: i64) -> Result<(), String> {
    if at < 0 || clock.now().is_some_and(|now| at < now) {
        return Err("historical time moved backwards".into());
    }
    clock.observe(at);
    if clock.now() != Some(at) {
        return Err("historical clock failed to advance".into());
    }
    Ok(())
}

impl PaperSession {
    /// Stream the trace to the caller. A batch groups *all* observations at
    /// one timestamp. The inclusive cutoff never creates a liquidation quote.
    pub async fn replay(
        &self,
        order: HistoricalOrder,
        batches: impl IntoIterator<Item = HistoricalBatch>,
        cutoff: i64,
        clock: &mut impl PaperClock,
        emit: impl FnMut(i64, Value) -> Result<(), String>,
    ) -> Result<HistoricalResult, String> {
        self.replay_checked(order, batches.into_iter().map(Ok), cutoff, clock, emit)
            .await
    }

    pub(super) async fn replay_checked(
        &self,
        order: HistoricalOrder,
        batches: impl Iterator<Item = Result<HistoricalBatch, String>>,
        cutoff: i64,
        clock: &mut impl PaperClock,
        mut emit: impl FnMut(i64, Value) -> Result<(), String>,
    ) -> Result<HistoricalResult, String> {
        let mut decisions = Decisions::resume(self)?;
        let mut previous = None;
        let primary = self.runtime.entry_frame();
        for batch in batches {
            let HistoricalBatch { at_ms, mut events } = batch?;
            if at_ms > cutoff {
                break;
            }
            if previous.is_some_and(|last| last >= at_ms) || events.is_empty() {
                return Err("expected one nonempty batch per observation time".into());
            }
            for event in &events {
                validate_observation(event, at_ms)?;
            }
            previous = Some(at_ms);
            if order == HistoricalOrder::Generated {
                // Stable partition: a secondary must be present at the primary
                // step, but a book preceding the decision stays ineligible.
                events.sort_by_key(|event| match event {
                    PaperEvent::Candle { timeframe, .. } => timeframe == &primary,
                    _ => true,
                });
            }
            self.drain(clock, at_ms, false, &mut emit).await?;
            advance(clock, at_ms)?;
            for event in events {
                let response = decisions.observe(self, event, at_ms).await?;
                emit(at_ms, response)?;
                self.drain(clock, at_ms, true, &mut emit).await?;
            }
        }
        self.drain(clock, cutoff, true, &mut emit).await?;
        advance(clock, cutoff)?;
        Ok(HistoricalResult {
            ordering: order.version(),
            open_position: self.runtime.position(),
            unfilled: decisions.pending.map(|(id, _)| id),
        })
    }

    async fn drain(
        &self,
        clock: &mut impl PaperClock,
        limit: i64,
        inclusive: bool,
        emit: &mut impl FnMut(i64, Value) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut last = None;
        while let Some(now) = clock.now() {
            let Some(wake) = self.next_wakeup(now)? else {
                break;
            };
            if wake.at_ms > limit || (!inclusive && wake.at_ms == limit) {
                break;
            }
            if last == Some(wake) {
                return Err("historical wakeup stalled".into());
            }
            advance(clock, wake.at_ms)?;
            let timer = self
                .wake_due(wake.at_ms, |_| Ok(()))
                .await?
                .ok_or("lost historical wakeup")?;
            emit(wake.at_ms, timer)?;
            last = Some(wake);
        }
        Ok(())
    }
}
