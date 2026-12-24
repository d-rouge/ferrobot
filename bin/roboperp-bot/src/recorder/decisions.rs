//! Capture inputs at the actual policy and strategy calls, without re-running
//! either computation or keeping references to mutable runtime state.
use super::{hash, Recorder};
use crate::paper_runtime::PaperCandle;
use ::audit::{
    AuditEvent, EntryReviewedRecord, EvaluationKind, ExitReviewedRecord, StrategyEvaluatedRecord,
};
use domain::strategy::{Action, Decision, StepInput, StrategyActivation, StrategyDescriptor};
use domain::trace::{CandleSnapshot, MarketId, PriceSource, Timeframe, TimestampMs};
use domain::Timestamp;
use risk_engine::{
    EntryAssessment, EntryReview, ExitReview, PerpetualRisk, PositionRiskDecision, RiskConfig,
};
use serde_json::{json, Value};
use strategies::{runtime::Strategy, StrategyError};

impl Recorder {
    pub(crate) fn entry(
        &self,
        review: &EntryReview,
        config: &RiskConfig,
        max_data_age_ms: i64,
        assessment: Option<&EntryAssessment>,
    ) {
        let input = json!({"review":review,"config":config,"max_data_age_ms":max_data_age_ms});
        self.observe(
            AuditEvent::EntryReviewed(EntryReviewedRecord {
                input,
                assessment: assessment
                    .map_or_else(|| json!({"error":"review_failed"}), |v| json!(v)),
                policy_version: PerpetualRisk::CONTRACT.id.into(),
            }),
            review.now_ms,
            Some(&review.signal.id),
            None,
        );
    }

    pub(crate) fn exit(
        &self,
        review: &ExitReview,
        config: &RiskConfig,
        max_data_age_ms: i64,
        decision: Option<&PositionRiskDecision>,
    ) {
        let input = json!({"review":review,"config":config,"max_data_age_ms":max_data_age_ms});
        self.observe(
            AuditEvent::ExitReviewed(ExitReviewedRecord {
                input,
                decision: decision.map_or_else(|| json!({"error":"review_failed"}), |v| json!(v)),
                policy_version: PerpetualRisk::CONTRACT.id.into(),
            }),
            review.now_ms,
            None,
            Some(&review.position.trade_id),
        );
    }

    pub(crate) fn paper_candle(&self, market: &str, frame: &str, c: &PaperCandle, observed: i64) {
        let (Ok(open), Ok(close), Ok(at)) = (
            u64::try_from(c.open_time),
            u64::try_from(c.close_time),
            u64::try_from(observed),
        ) else {
            self.loss();
            return;
        };
        // Same zero-volume convention as History::convert. Keep the synthetic
        // stream distinct from candles carrying measured volume.
        let source = if c.volume.is_some() {
            "paper"
        } else {
            "paper_no_volume"
        };
        self.candle(CandleSnapshot {
            market: MarketId(market.into()),
            timeframe: Timeframe(frame.into()),
            open_time: TimestampMs(open),
            close_time: TimestampMs(close),
            observed_at: TimestampMs(at),
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
            volume: c.volume.unwrap_or_default(),
            source: PriceSource(source.into()),
        });
    }

    pub fn exchange_candle(&self, c: &domain::model::Candle, exclusive_close: u64) {
        self.candle(CandleSnapshot {
            market: MarketId(c.symbol.market.clone()),
            timeframe: c.timeframe.clone(),
            open_time: TimestampMs(c.open_time.0),
            close_time: TimestampMs(exclusive_close),
            observed_at: TimestampMs(c.observed_at.0),
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
            volume: c.volume,
            source: c.source.clone(),
        });
    }

    fn candle(&self, snapshot: CandleSnapshot) {
        let Ok(at) = i64::try_from(snapshot.observed_at.0) else {
            self.loss();
            return;
        };
        self.observe(AuditEvent::CandleObserved(snapshot), at, None, None);
    }
}

/// Wrap the pure strategy so the history fold and live execution share the
/// exact same capture point, before action validation or RiskSignal conversion.
pub(crate) struct Observed<S> {
    inner: S,
    trace: Option<Trace>,
}

struct Trace {
    recorder: Recorder,
    activation: StrategyActivation,
    parameters: Value,
    current: Option<Timestamp>,
    observed: i64,
}

impl<S> Observed<S> {
    pub(crate) fn new(
        inner: S,
        recorder: Option<&Recorder>,
        activation: &StrategyActivation,
        parameters: impl FnOnce() -> Value,
        current: Option<Timestamp>,
        observed: i64,
    ) -> Self {
        Self {
            inner,
            trace: recorder.map(|r| Trace {
                recorder: r.clone(),
                activation: activation.clone(),
                parameters: parameters(),
                current,
                observed,
            }),
        }
    }
}

impl<S: Strategy> Strategy for Observed<S> {
    type State = S::State;
    type Params = S::Params;
    fn descriptor(&self) -> &StrategyDescriptor {
        self.inner.descriptor()
    }
    fn init(&self, params: &Self::Params) -> Result<Self::State, StrategyError> {
        self.inner.init(params)
    }
    fn step(
        &self,
        state: &Self::State,
        input: &StepInput,
        params: &Self::Params,
    ) -> Result<(Self::State, Decision), StrategyError> {
        let (after, decision) = self.inner.step(state, input, params)?;
        if let Some(trace) = &self.trace {
            if trace.capture(state, input, &decision, &after).is_none() {
                trace.recorder.loss();
            }
        }
        Ok((after, decision))
    }
}

impl Trace {
    fn capture(
        &self,
        state: &impl serde::Serialize,
        input: &StepInput,
        decision: &Decision,
        after: &impl serde::Serialize,
    ) -> Option<()> {
        let open = input.candle.open_time;
        let day =
            chrono::DateTime::from_timestamp_millis(i64::try_from(open.0).ok()?)?.date_naive();
        let kind = if open < self.activation.activation_open {
            EvaluationKind::Warmup
        } else if self.current.is_some_and(|current| open < current) {
            EvaluationKind::Recovery
        } else {
            EvaluationKind::Operational
        };
        let identity = &self.activation.identity;
        let before = serde_json_canonicalizer::to_string(state).ok()?;
        let state_hash_before = hash(before.as_bytes());
        let state_hash_after = hash(&serde_json_canonicalizer::to_vec(after).ok()?);
        let reference = format!("sha256:{state_hash_before}");
        let mut chain = self.recorder.status.chain.lock().ok()?;
        let archive = self
            .recorder
            .status
            .force_anchor
            .swap(false, super::Ordering::AcqRel)
            || chain.as_ref().is_none_or(|(id, date, last)| {
                id != &self.activation.activation_id || date != &day || last != &state_hash_before
            });
        let record = StrategyEvaluatedRecord {
            activation: self.activation.clone(),
            candle_id: input.candle.id.clone(),
            engine_version: identity.engine_version.clone(),
            strategy_content_hash: identity.content_hash.clone(),
            parameter_hash: identity.parameter_hash.clone(),
            descriptor_hash: identity.descriptor_hash.clone(),
            parameters: self.parameters.clone(),
            anchor: identity.anchor.clone(),
            canonical_state_before: archive.then_some(before),
            state_hash_before,
            state_hash_after: state_hash_after.clone(),
            state_reference: Some(reference),
            evaluation_kind: kind,
            step_input: input.clone(),
            decision: decision.clone(),
        };
        let signal = decision.actions.iter().find_map(|action| match action {
            Action::Enter { signal_id, .. } => Some(signal_id.as_str()),
            _ => None,
        });
        let at = if self.current.is_some() {
            self.observed
        } else {
            i64::try_from(input.candle.close_time.0).ok()?
        };
        self.recorder.observe(
            AuditEvent::StrategyEvaluated(Box::new(record)),
            at,
            signal,
            None,
        );
        *chain = Some((self.activation.activation_id.clone(), day, state_hash_after));
        Some(())
    }
}
