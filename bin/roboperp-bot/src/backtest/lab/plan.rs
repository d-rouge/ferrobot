use super::super::{digest, simulate, Job};
use domain::{Decimal, Timestamp};
use market_data::dataset::{Manifest, Range};
use roboperp_bot::{
    paper_session::EventClock,
    strategy_runtime::{ema_content_hash, EMA_ENGINE_VERSION},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use strategies::{regime_router, runtime::Strategy};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Window {
    warmup_start: Timestamp,
    start: Timestamp,
    end: Timestamp,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Gates {
    min_duration_ms: u64,
    min_closed_trades: u64,
    max_drawdown: Decimal,
    min_excess_return: Decimal,
    min_stress_return: Decimal,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stress {
    fee_bps: f64,
    spread_bps: Decimal,
    exit_slippage_bps: f64,
    depth: Decimal,
    lower_stop_atr: f64,
    upper_stop_atr: f64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    training: Job,
    validation: Vec<Window>,
    holdout: Window,
    gates: Gates,
    stress: Stress,
}

impl Plan {
    pub fn specification(&self) -> Value {
        let mut spec = json!({"schema":"locked-ema/v1","engine":format!("roboperp/{}/backtest-v1/{EMA_ENGINE_VERSION}",env!("CARGO_PKG_VERSION")),
            "strategy_content":ema_content_hash(),"descriptor":strategies::descriptor_hash(),
            "policy":risk_engine::PerpetualRisk::CONTRACT.id,"baseline":"flat-cash/v1",
            "ordering":"paper/generated/v1","fill":"paper/protected-ioc/static/full-exit/v1",
            "quality":"continuous/basic","anchor_policy":"resolve-at-primary-open/v1",
            "scoring":"marked-net-return/v1","seeds":[],"plan":self});
        if self.training.strategy_id == regime_router::ID {
            if let Some(fields) = spec.as_object_mut() {
                fields.insert("schema".into(), json!("locked-router/v1"));
                fields.insert(
                    "engine".into(),
                    json!(format!(
                        "roboperp/{}/backtest-v1/{}",
                        env!("CARGO_PKG_VERSION"),
                        regime_router::VERSION
                    )),
                );
                fields.insert(
                    "descriptor".into(),
                    json!(regime_router::Router::default().descriptor()),
                );
                fields.insert(
                    "strategy_content".into(),
                    json!(regime_router::content_hash()),
                );
                fields.insert("substitutes".into(), json!(regime_router::SUBSTITUTES));
            }
        }
        spec
    }

    pub fn id(&self) -> Result<String, String> {
        digest(&self.specification())
    }

    fn job(&self, w: &Window) -> Result<Job, String> {
        let mut job = self.training.clone();
        job.range = Range {
            start: w.warmup_start,
            end: w.end,
        };
        job.activation_open_ms = i64::try_from(w.start.0).map_err(|_| "invalid activation")?;
        job.anchor = None;
        Ok(job)
    }

    pub fn holdout_range(&self) -> Range {
        Range {
            start: self.holdout.start,
            end: self.holdout.end,
        }
    }

    pub fn holdout_warmup(&self) -> Range {
        Range {
            start: self.holdout.warmup_start,
            end: self.holdout.start,
        }
    }

    pub fn development(&self) -> impl Iterator<Item = Range> + '_ {
        std::iter::once(self.training.range).chain(self.validation.iter().map(|w| Range {
            start: w.warmup_start,
            end: w.end,
        }))
    }

    pub fn check(&mut self, root: &Path) -> Result<(), String> {
        self.training.requires.sort();
        self.training.requires.dedup();
        let base = &self.training;
        if base.exploratory || self.validation.is_empty() {
            return Err("need strict training and walk-forward validation".into());
        }
        let gates = &self.gates;
        if gates.min_closed_trades == 0
            || gates.min_duration_ms == 0
            || !(Decimal::ZERO..=Decimal::ONE).contains(&gates.max_drawdown)
            || gates.min_excess_return < Decimal::ZERO
        {
            return Err("invalid evidence thresholds".into());
        }
        base.clone().session(&mut EventClock::default())?;
        let manifest = Manifest::verify(root, &base.dataset_sha256).map_err(|e| e.to_string())?;
        let mut depth = base.quotes.bid_size.min(base.quotes.ask_size);
        if base.profile == "hyperliquid" {
            let rules = manifest
                .hyperliquid
                .ok_or("missing historical instrument")?;
            if base.risk.fee_bps != rules.taker_fee_bps.as_f64() {
                return Err("training fee differs from pinned tier".into());
            }
            depth = depth.min(rules.max_order_size);
        }
        let s = &self.stress;
        let stop = *base.strategy.clone().stop();
        if s.fee_bps <= base.risk.fee_bps
            || s.exit_slippage_bps <= base.exit_slippage_bps
            || s.spread_bps <= base.quotes.spread_bps
            || s.spread_bps >= Decimal::from(10000)
            || s.depth <= Decimal::ZERO
            || s.depth >= depth
            || s.depth.trunc_with_scale(base.size_decimals.into()) != s.depth
            || s.lower_stop_atr >= stop
            || s.upper_stop_atr <= stop
        {
            return Err(
                "scenarios must worsen costs and liquidity and bracket the stop parameter".into(),
            );
        }
        for (_, job) in self.cases(base).into_iter().skip(1) {
            job.session(&mut EventClock::default())?;
        }
        let mut previous = base.range.end;
        for window in self.validation.iter().chain([&self.holdout]) {
            if i64::try_from(window.end.0)
                .ok()
                .and_then(chrono::DateTime::from_timestamp_millis)
                .is_none()
                || window.start < previous
                || window.warmup_start >= window.start
                || window.end <= window.start
            {
                return Err("require ordered disjoint scoring windows and earlier warmup".into());
            }
            self.job(window)?.session(&mut EventClock::default())?;
            previous = window.end;
        }
        Ok(())
    }

    fn cases(&self, job: &Job) -> Vec<(&'static str, Job)> {
        let stress = &self.stress;
        let mut fees = job.clone();
        fees.risk.fee_bps = stress.fee_bps;
        let mut spread = job.clone();
        spread.quotes.spread_bps = stress.spread_bps;
        let mut slip = job.clone();
        slip.exit_slippage_bps = stress.exit_slippage_bps;
        let mut thin = job.clone();
        thin.quotes.bid_size = stress.depth;
        thin.quotes.ask_size = stress.depth;
        let mut lower = job.clone();
        *lower.strategy.stop() = stress.lower_stop_atr;
        let mut upper = job.clone();
        *upper.strategy.stop() = stress.upper_stop_atr;
        vec![
            ("candidate", job.clone()),
            ("higher_fees", fees),
            ("wider_spread", spread),
            ("higher_slippage", slip),
            ("lower_liquidity", thin),
            ("lower_stop_atr", lower),
            ("upper_stop_atr", upper),
        ]
    }

    pub async fn evaluate(&self, root: &Path, holdout: bool) -> Result<Value, String> {
        let mut windows = vec![];
        if holdout {
            windows.push(("holdout", self.job(&self.holdout)?));
        } else {
            windows.push(("training", self.training.clone()));
            for w in &self.validation {
                windows.push(("validation", self.job(w)?));
            }
        }
        let id = self.id()?;
        let mut passed = true;
        let mut evidence = vec![];
        for (stage, base) in windows {
            let start = u64::try_from(base.activation_open_ms).map_err(|_| "invalid start")?;
            let duration = base
                .range
                .end
                .0
                .checked_sub(start)
                .ok_or("invalid duration")?;
            let mut cases = vec![];
            for (name, job) in self.cases(&base) {
                let original = (name == "higher_fees").then_some(base.risk.fee_bps);
                let (result, _) = simulate(job, root, &mut std::io::sink(), original).await?;
                let reasons = self
                    .gates
                    .failures(&result, duration, name == "candidate")?;
                if !reasons.is_empty() {
                    passed = false;
                }
                let binding = json!({"experiment":id,"stage":stage,"start":start,"end":base.range.end,
                    "scenario":name,"result":result.get("result_hash")});
                cases.push(json!({"scenario":name,"binding_sha256":digest(&binding)?,
                    "window_hash":result.get("window_hash"),"result_hash":result.get("result_hash"),
                    "activation":result.get("activation"),"net_results_complete":result.get("net_results_complete"),
                    "excess_return":result.pointer("/report/account/net_return"),
                    "closed":result.pointer("/report/statistics/closed"),"net_return":result.pointer("/report/account/net_return"),
                    "max_drawdown":result.pointer("/report/account/max_drawdown"),
                    "breakdown":result.pointer("/report/breakdown"),"failures":reasons}));
            }
            evidence.push(json!({"stage":stage,"start":start,"end":base.range.end,"duration_ms":duration,
                "baseline":{"name":"flat-cash/v1","initial_capital":base.risk.paper_capital_usd,"net_return":"0","closed":0},
                "cases":cases}));
        }
        Ok(
            json!({"passed":passed,"windows":evidence,"lab_qualified":holdout && passed,
            "quality":"basic","paper_qualified":false}),
        )
    }
}

impl Gates {
    fn failures(
        &self,
        result: &Value,
        duration: u64,
        candidate: bool,
    ) -> Result<Vec<&'static str>, String> {
        let value = |path: &str| {
            result
                .pointer(path)
                .ok_or_else(|| format!("missing score {path}"))
        };
        let metric = |path: &str| -> Result<Decimal, String> {
            serde_json::from_value(value(path)?.clone()).map_err(|e| e.to_string())
        };
        let mut reasons = vec![];
        if value("/net_results_complete")?.as_bool() != Some(true) {
            reasons.push("incomplete_coverage");
        }
        if duration < self.min_duration_ms {
            reasons.push("insufficient_duration");
        }
        if value("/report/statistics/closed")?
            .as_u64()
            .ok_or("invalid sample")?
            < self.min_closed_trades
        {
            reasons.push("insufficient_trades");
        }
        if metric("/report/account/max_drawdown")? > self.max_drawdown {
            reasons.push("drawdown");
        }
        let minimum = if candidate {
            self.min_excess_return
        } else {
            self.min_stress_return
        };
        if metric("/report/account/net_return")? < minimum {
            reasons.push("net_return");
        }
        Ok(reasons)
    }
}
