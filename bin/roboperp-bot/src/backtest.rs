//! Offline common, Lighter and Hyperliquid profiles. No controller, exchange client or persistent store.
pub(crate) mod lab;
mod report;
mod resources;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;

use domain::Decimal;
use market_data::dataset::Range;
use risk_engine::{RiskConfig, RiskSchedule};
use roboperp_bot::paper_runtime::{PaperRuntime, PaperStrategyExitConfig};
use roboperp_bot::paper_session::{
    DatasetWindow, EventClock, PaperSession, PaperStart, PaperStrategySettings, PaperVenueSettings,
    QuoteSettings,
};
use serde::Deserialize;
use serde_json::{json, Value};
use strategies::regime_router;
use strategies::{ema_atr::EmaAtrBlock, runtime::Strategy, STRATEGY_ID};

#[derive(Clone, serde::Serialize, Deserialize)]
#[serde(untagged)]
enum Settings {
    Ema(PaperStrategySettings),
    Router(regime_router::Params),
}

impl Settings {
    fn stop(&mut self) -> &mut f64 {
        match self {
            Self::Ema(settings) => &mut settings.execution.stop_atr_multiple,
            Self::Router(params) => &mut params.stop_scale,
        }
    }
}

const USAGE: &str = "expected --mode backtest --config <job.json> --dataset <directory> [--resources] [--compare-engine <version>]";

#[derive(Clone, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    profile: String,
    #[serde(default)]
    exploratory: bool,
    strategy_id: String,
    #[serde(default)]
    requires: Vec<String>,
    dataset_sha256: String,
    source: String,
    network: String,
    range: Range,
    activation_open_ms: i64,
    anchor: Option<domain::strategy::StrategyAnchor>,
    entry_interval_ms: i64,
    strategy: Settings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    strategy_exit: Option<PaperStrategyExitConfig>,
    quotes: QuoteSettings,
    risk: RiskConfig,
    schedule: RiskSchedule,
    max_data_age_ms: i64,
    size_decimals: u8,
    tick_size: f64,
    exit_slippage_bps: f64,
}

impl Job {
    fn session(self, clock: &mut EventClock) -> Result<PaperSession, String> {
        let lighter = self.profile == "lighter";
        let hyperliquid = match self.profile.as_str() {
            "lighter" | "common" | "common-zero-funding" if !self.exploratory => false,
            "hyperliquid" => true,
            _ => return Err("unsupported backtest profile or exploratory mode".into()),
        };
        let (ema, router) = match (self.strategy_id.as_str(), self.strategy) {
            (STRATEGY_ID, Settings::Ema(settings)) if self.profile != "common-zero-funding" => {
                (Some(settings), None)
            }
            (regime_router::ID, Settings::Router(params)) => (None, Some(params)),
            _ => return Err("unsupported built-in strategy or settings".into()),
        };
        for capability in &self.requires {
            if !matches!(
                capability.as_str(),
                "exec.protected_ioc" | "exec.static_protection" | "data.volume"
            ) {
                return Err("unsupported capability for simulation profile".into());
            }
        }
        let open = u64::try_from(self.activation_open_ms).map_err(|_| "invalid activation")?;
        let interval =
            u64::try_from(self.entry_interval_ms).map_err(|_| "invalid entry interval")?;
        if open < self.range.start.0
            || open
                .checked_add(interval)
                .is_none_or(|close| close > self.range.end.0)
        {
            return Err("activation candle outside dataset window".into());
        }
        // Keep the sizing assumptions and the simulated venue in sync.
        let paper = PaperVenueSettings {
            size_decimals: self.size_decimals,
            tick_size: self.tick_size,
            fee_bps: self.risk.fee_bps,
            slippage_bps: self.risk.slippage_bps,
            leverage: self.risk.leverage,
            min_order_value_usd: self.risk.min_order_value_usd,
            exit_slippage_bps: self.exit_slippage_bps,
            partial_exit_ratio: 1.0,
        };
        let start = PaperStart {
            bot_name: "backtest".into(),
            account: "offline".into(),
            network: self.network,
            market: self.risk.market.clone(),
            seed_capital: Decimal::try_from(self.risk.paper_capital_usd)
                .map_err(|_| "invalid seed capital")?,
            max_data_age_ms: self.max_data_age_ms,
            entry_interval_ms: self.entry_interval_ms,
            strategy: ema,
            strategy_exit: self.strategy_exit,
            risk: self.risk,
            paper,
            schedule: self.schedule,
        };
        let (config, configured) = start.build()?;
        let runtime = if hyperliquid {
            PaperRuntime::new_hyperliquid(config)?
        } else {
            PaperRuntime::new(config)?
        };
        if let Some(params) = router {
            let history = (regime_router::BARS as u64 - 1) * regime_router::INTERVAL as u64;
            if open - self.range.start.0 < history {
                return Err("missing router warmup".into());
            }
            let session = PaperSession::new(Arc::new(runtime), None, clock).with_router(
                params,
                self.activation_open_ms,
                self.anchor,
                self.profile == "common-zero-funding",
            )?;
            return if lighter {
                session.with_dataset_funding()
            } else {
                Ok(session)
            };
        }
        let (strategy, execution) = configured.ok_or("missing built-in strategy")?;
        let block = EmaAtrBlock::new(
            strategy.clone(),
            0,
            execution.entry_history_bars,
            execution.trend_history_bars,
            execution.stop_atr_multiple,
            execution.target_r_multiple,
        )
        .map_err(|e| e.to_string())?;
        if block.descriptor().capabilities.exec
            != domain::strategy::ExecutionCapabilities::default()
        {
            return Err("strategy requires unsupported execution capabilities".into());
        }
        let session = PaperSession::new(Arc::new(runtime), Some((strategy, execution)), clock)
            .with_activation(self.activation_open_ms, self.anchor)?;
        if lighter {
            session.with_dataset_funding()
        } else {
            Ok(session)
        }
    }
}

fn line(out: &mut impl Write, value: Value) -> Result<(), String> {
    serde_json::to_writer(&mut *out, &value).map_err(|e| e.to_string())?;
    writeln!(out).map_err(|e| e.to_string())
}

fn digest(value: &Value) -> Result<String, String> {
    let bytes = serde_json_canonicalizer::to_vec(value).map_err(|e| e.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

async fn simulate(
    mut job: Job,
    root: &Path,
    out: &mut impl Write,
    original_fee_bps: Option<f64>,
) -> Result<(Value, u64), String> {
    job.requires.sort();
    job.requires.dedup();
    let router = job.strategy_id == regime_router::ID;
    let profile = job.profile.clone();
    let exploratory = job.exploratory;
    let hash = job.dataset_sha256.clone();
    let source = job.source.clone();
    let range = job.range;
    let mut assumptions = json!({
        "risk":job.risk,"exit_slippage_bps":job.exit_slippage_bps,
        "max_data_age_ms":job.max_data_age_ms,"watchdog_interval_ms":job.schedule.watchdog_interval_ms,
        "funding_lead_ms":job.schedule.funding_lead_ms
    });
    if router {
        assumptions
            .as_object_mut()
            .ok_or("invalid assumptions")?
            .insert("substitutes".into(), json!(regime_router::SUBSTITUTES));
    }
    let mut inputs = json!({"network":job.network,"strategy":job.strategy,"entry_interval_ms":job.entry_interval_ms,
        "requires":job.requires,"requested_quotes":job.quotes,"size_decimals":job.size_decimals,"tick_size":job.tick_size});
    let fill_model = if let Some(exit) = &job.strategy_exit {
        inputs
            .as_object_mut()
            .ok_or("invalid experiment inputs")?
            .insert("strategy_exit".into(), json!(exit));
        "paper/protected-ioc/ema-crossover-exit/v1"
    } else {
        "paper/protected-ioc/static/full-exit/v1"
    };
    let settings = job.quotes;
    let mut clock = EventClock::default();
    let session = job.session(&mut clock)?;
    let window = DatasetWindow {
        root,
        identity: &hash,
        source: &source,
        range,
    };
    let mut decisions = 0u64;
    let mut regimes = std::collections::BTreeMap::new();
    let mut trace = Sha256::new();
    let replay = session
        .replay_dataset_with_fee_stress(
            window,
            settings,
            original_fee_bps,
            &mut clock,
            |at_ms, response| {
                if response.get("decision").is_some() {
                    decisions += 1;
                    if let (Some(id), Some(regime)) = (
                        response
                            .pointer("/decision/signal/id")
                            .and_then(Value::as_str),
                        response
                            .pointer("/diagnostics/regime")
                            .and_then(Value::as_str),
                    ) {
                        regimes.insert(id.to_owned(), regime.to_owned());
                    }
                }
                let event = json!({"event":"backtest_event","at_ms":at_ms,"response":response});
                let mut bytes = serde_json::to_vec(&event).map_err(|e| e.to_string())?;
                bytes.push(b'\n');
                trace.update(&bytes);
                out.write_all(&bytes).map_err(|e| e.to_string())
            },
        )
        .await?;
    session.shutdown(|_| Ok(())).await?;
    let (activation, checkpoint) = session.backtest_snapshot().await?;
    let risk = session.runtime().persisted_risk();
    let funding = if profile == "common-zero-funding" {
        "assumed_zero"
    } else if profile == "lighter" {
        // The replay refuses a dataset with a missing hour.
        "complete"
    } else if replay.hyperliquid.is_none() {
        "not_supplied"
    } else if replay.funding_gaps.is_empty() {
        "complete"
    } else if exploratory {
        "incomplete"
    } else {
        return Err(format!(
            "missing funding evidence during exposure: {}",
            serde_json::to_string(&replay.funding_gaps).map_err(|e| e.to_string())?
        ));
    };
    let version = format!(
        "roboperp/{}/backtest-v1/{}",
        env!("CARGO_PKG_VERSION"),
        activation.identity.engine_version
    );
    let scoring = json!({"start":activation.activation_open,"end":range.end});
    let spec = json!({"engine_version":version,"activation":activation,"inputs":inputs,"assumptions":assumptions,
        "seed_capital":risk.seed_capital,"risk_policy":risk.policy_version,"dataset_sha256":hash,"source":source,
        "range":range,"scoring":scoring,"profile":profile,"exploratory":exploratory,"instrument":replay.hyperliquid,
        "ordering":replay.result.ordering,"quote_model":replay.model,"fill_model":fill_model,
        "mark_model":"observed-5m-close-or-newer-book-mid/v1","data_quality":"continuous/basic",
        "funding_model":match profile.as_str() {
            _ if replay.hyperliquid.is_some() => "hourly-oracle",
            "lighter" => "hourly-rate/last-5m-close",
            _ => funding,
        },
        "seeds":[],"gates":[]});
    let experiment_hash = digest(&spec)?;
    let window_hash = digest(&json!({"experiment_hash":experiment_hash,"scoring":scoring}))?;
    let report = report::build(
        &risk,
        &replay.bars,
        activation.activation_open,
        range.end,
        router.then_some(&regimes),
    )?;
    let mut result = json!({
        "trace_sha256":format!("{:x}",trace.finalize()),
        "experiment_hash":experiment_hash,"window_hash":window_hash,"experiment_spec":spec,
        "event":"backtest_result","profile":profile,"evidence":"basic","assumptions":assumptions,
        "dataset_sha256":hash,"source":source,"range":range,"activation":activation,
        "decisions":decisions,"last_candle":checkpoint.candle_id,"state_hash":checkpoint.state_hash,
        "ordering":replay.result.ordering,"quote_model":replay.model,
        "journal":risk.events,"open_position":replay.result.open_position,
        "unfilled":replay.result.unfilled,"funding":funding,"exploratory":exploratory,
        "hyperliquid":replay.hyperliquid,"funding_payments":risk.funding,"funding_gaps":replay.funding_gaps,
        "funding_complete_through":risk.funding_complete_through,"net_results_complete":funding=="complete"
    });
    let fields = result.as_object_mut().ok_or("invalid report")?;
    fields.insert("report".into(), report);
    let result_hash = digest(&result)?;
    let fields = result.as_object_mut().ok_or("invalid report")?;
    fields.insert("result_hash".into(), json!(result_hash));
    Ok((result, replay.dataset_bytes))
}

async fn execute(
    job: Job,
    root: &Path,
    out: &mut impl Write,
    compare: Option<&str>,
) -> Result<u64, String> {
    let _guard = lab::standalone_guard(root)?;
    let (mut result, bytes) = simulate(job, root, out, None).await?;
    if let Some(other) = compare {
        let version = result
            .pointer("/experiment_spec/engine_version")
            .and_then(Value::as_str)
            .ok_or("missing engine version")?
            .to_owned();
        let fields = result.as_object_mut().ok_or("invalid report")?;
        fields.insert("engine_version_mismatch".into(), json!(other != version));
    }
    line(out, result)?;
    out.flush().map_err(|e| e.to_string())?;
    Ok(bytes)
}

pub fn run(args: &[String]) -> Result<(), String> {
    let start = std::time::Instant::now();
    let mut measure = false;
    let mut compare = None;
    let mut config = None;
    let mut dataset = None;
    let mut mode = false;
    let mut args = args.iter().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--resources" && !measure {
            measure = true;
            continue;
        }
        let value = args.next().ok_or(USAGE)?;
        match flag.as_str() {
            "--compare-engine" if compare.is_none() => compare = Some(value.as_str()),
            "--mode" if !mode && value == "backtest" => mode = true,
            "--config" if config.is_none() => config = Some(value),
            "--dataset" if dataset.is_none() => dataset = Some(value),
            _ => return Err(USAGE.into()),
        }
    }
    let file = File::open(config.ok_or(USAGE)?).map_err(|e| format!("open job: {e}"))?;
    let job_bytes = file.metadata().map_err(|e| e.to_string())?.len();
    let job =
        serde_json::from_reader(BufReader::new(file)).map_err(|e| format!("invalid job: {e}"))?;
    let root = Path::new(dataset.ok_or(USAGE)?);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| e.to_string())?;
    let mut out = resources::Output {
        writer: BufWriter::new(io::stdout().lock()),
        bytes: 0,
    };
    let result = runtime.block_on(execute(job, root, &mut out, compare));
    if measure {
        let input = result
            .as_ref()
            .ok()
            .and_then(|size| size.checked_add(job_bytes));
        resources::record(start, input, out.bytes, result.is_ok()).map_err(|e| e.to_string())?;
    }
    result.map(|_| ())
}
