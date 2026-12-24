//! Offline router adapter. Route every accepted action through the same
//! deferred book, risk and static protection path as the EMA baseline.
use super::{PaperRuntime, PaperSession};
use crate::strategy_runtime::{entry_evaluation, EmaAtrEvaluation, LocalCheckpoints};
use domain::{
    strategy::{
        Diagnostics, Readiness, StepInput, StrategyActivation, StrategyAnchor, StrategyCandle,
        StrategyCheckpoint, StrategyIdentity,
    },
    trace::{CursorId, MarketId},
    Timestamp,
};
use sha2::{Digest, Sha256};
use strategies::{
    regime_router::{Params, Router, BARS, INTERVAL, VERSION},
    runtime::{strategy_anchor, StepRuntime, Strategy},
    Candle,
};

type Runtime = StepRuntime<crate::recorder::Observed<Router>, LocalCheckpoints>;
pub(super) struct Run {
    activation: StrategyActivation,
    params: Params,
    first: i64,
    runtime: Option<Runtime>,
}

fn hash(value: &impl serde::Serialize) -> Result<String, String> {
    let bytes = serde_json_canonicalizer::to_vec(value).map_err(|e| e.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

impl PaperSession {
    pub fn with_router(
        mut self,
        params: Params,
        open_ms: i64,
        anchor: Option<StrategyAnchor>,
        zero_funding: bool,
    ) -> Result<Self, String> {
        let config = self.runtime.paper_config();
        if self.strategy.is_some()
            || config.entry_interval_ms != INTERVAL
            || (zero_funding && self.runtime.requires_oracle())
        {
            return Err("invalid router interval, strategy or funding model".into());
        }
        let router = Router::default();
        router.init(&params).map_err(|e| e.0)?;
        let descriptor = router.descriptor();
        let activation_open =
            Timestamp(u64::try_from(open_ms).map_err(|_| "invalid router activation")?);
        let resolved = strategy_anchor(
            descriptor,
            &MarketId(config.market.clone()),
            activation_open,
        )
        .map_err(|e| e.0)?;
        if anchor.is_some_and(|expected| expected != resolved) {
            return Err("router anchor mismatch".into());
        }
        let identity = StrategyIdentity {
            strategy_id: descriptor.strategy_id.clone(),
            content_hash: strategies::regime_router::content_hash(),
            parameter_hash: hash(&params)?,
            descriptor_hash: hash(descriptor)?,
            engine_version: VERSION.into(),
            anchor: resolved,
        };
        let activation = StrategyActivation {
            activation_id: hash(&identity)?,
            activation_open,
            warmup_start: Some(identity.anchor.clone()),
            identity,
        };
        self.router = Some(tokio::sync::Mutex::new(Run {
            activation,
            params,
            first: open_ms - (BARS as i64 - 1) * INTERVAL,
            runtime: None,
        }));
        self.zero_funding = zero_funding;
        Ok(self)
    }
    pub async fn backtest_snapshot(
        &self,
    ) -> Result<(StrategyActivation, StrategyCheckpoint), String> {
        if let Some(router) = &self.router {
            let run = router.lock().await;
            let checkpoint = run
                .runtime
                .as_ref()
                .ok_or("missing router history")?
                .shutdown()
                .await
                .map_err(|e| e.0)?
                .ok_or("missing router checkpoint")?;
            if checkpoint.candle_open < run.activation.activation_open {
                return Err("no router activation before cutoff".into());
            }
            Ok((run.activation.clone(), checkpoint))
        } else {
            self.runtime
                .strategy_snapshot()
                .await
                .ok_or_else(|| "no observed activation candle before cutoff".into())
        }
    }
}

impl Run {
    pub(super) async fn evaluate(
        &mut self,
        rt: &PaperRuntime,
        c: &Candle,
    ) -> Result<Option<(EmaAtrEvaluation, Diagnostics)>, String> {
        if c.open_time < self.first {
            return Ok(None);
        }
        if self.runtime.is_none() {
            if c.open_time != self.first {
                return Err("missing router warmup".into());
            }
            self.runtime = Some(
                StepRuntime::restore(
                    crate::recorder::Observed::new(
                        Router::default(),
                        rt.recorder(),
                        &self.activation,
                        || serde_json::json!(self.params),
                        None,
                        c.close_time,
                    ),
                    self.params,
                    LocalCheckpoints::default(),
                    self.activation.clone(),
                    None,
                    |_| None,
                )
                .await
                .map_err(|e| e.0)?,
            );
        }
        let market = &rt.paper_config().market;
        let input = StepInput {
            candle: StrategyCandle {
                id: CursorId(format!("{market}|15m|{}", c.open_time)),
                open_time: Timestamp(c.open_time as u64),
                close_time: Timestamp(c.close_time as u64),
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume.ok_or("router requires volume")?,
            },
            secondary: Default::default(),
            trade: None,
            pending_entry: None,
            recent: Default::default(),
            rejections: vec![],
        };
        let outcome = self
            .runtime
            .as_mut()
            .ok_or("missing router runtime")?
            .step(&input)
            .await
            .map_err(|e| e.0)?;
        if input.candle.open_time < self.activation.activation_open {
            return Ok(None);
        }
        let mut decision = outcome.decision;
        if decision.readiness != Readiness::Ready || !outcome.rejections.is_empty() {
            return Err("router history or decision unavailable".into());
        }
        // Static protection is already owned by the entry. A regime change
        // never replaces that position's stop or generates a second entry.
        if rt.position().is_some() {
            decision.actions.clear();
            decision.diagnostics.reason_codes = vec!["entry_bound".into()];
        }
        let diagnostics = decision.diagnostics.clone();
        let evaluation = entry_evaluation(decision, market, c, INTERVAL);
        Ok(Some((evaluation, diagnostics)))
    }
}
