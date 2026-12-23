//! Offline 15m router. Recompute from a fixed, checkpointed OHLCV window
//! so every decision has the same seed convention, including after restart.
use crate::{
    indicators::{
        AdxV1, AtrV1, BollingerParams, BollingerV1, ChopV1, EmaV1, Indicator, IndicatorError,
        Period, RsiV1, VwapParams, VwapV1,
    },
    primitives::{SetupInput, SetupV1},
    runtime::Strategy,
    Candle, StrategyError,
};
use domain::{
    strategy::{
        Action, Decision, Diagnostics, EntryExecution, Readiness, RegimeChangePolicy, StepInput,
        StopSpec, StrategyDescriptor, TargetSpec,
    },
    trace::{Direction, StrategyId, Timeframe},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

pub const ID: &str = "regime-router-15m";
pub const VERSION: &str = "router-15m/rolling192/static/v1";
pub const INTERVAL: i64 = 900_000;
pub const BARS: usize = 192;
pub const SUBSTITUTES: [&str; 3] = [
    "lateral:protected_ioc_instead_of_post_only",
    "bear:full_exit_at_2r_instead_of_trailing",
    "bull:full_exit_at_2r_instead_of_partial_and_trailing",
];

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Params {
    pub stop_scale: f64,
}

pub struct Router(StrategyDescriptor);
impl Default for Router {
    fn default() -> Self {
        let mut descriptor = StrategyDescriptor {
            strategy_id: StrategyId(ID.into()),
            primary: Timeframe("15m".into()),
            secondary: vec![],
            history_bars: (BARS - 1) as u32,
            max_lookback: BARS as u32,
            indicators: ["chop", "adx", "atr", "ema", "rsi", "bollinger", "vwap"]
                .into_iter()
                .map(|name| (name.into(), "v1".into()))
                .collect(),
            primitives: BTreeMap::from([("setup".into(), "v1".into())]),
            capabilities: Default::default(),
            parameters: serde_json::json!({"schema":{"type":"object","additionalProperties":false,
                "properties":{"stop_scale":{"type":"number","exclusiveMinimum":0,"default":1}},"required":["stop_scale"]}}),
            regime_change_policy: Some(RegimeChangePolicy::EntryBound),
        };
        descriptor.capabilities.data.volume = true;
        Self(descriptor)
    }
}

impl From<IndicatorError> for StrategyError {
    fn from(error: IndicatorError) -> Self {
        Self::new(error.to_string())
    }
}

#[derive(Default, Debug)]
struct Features {
    chop: Option<f64>,
    adx: Option<f64>,
    atr: f64,
    fast: f64,
    slow: f64,
    trigger: f64,
    rsi: f64,
    vwap: Option<f64>,
    lower: f64,
    middle: f64,
    upper: f64,
    pullback: bool,
    low: f64,
    flag: bool,
}

fn features(bars: &VecDeque<Candle>) -> Result<Option<Features>, StrategyError> {
    let p = Period::new(14)?;
    let mut chop = ChopV1.init(p);
    let mut adx = AdxV1.init(p);
    let mut atr = AtrV1.init(p);
    let mut rsi = RsiV1.init(p);
    let mut fast = EmaV1.init(Period::new(21)?);
    let mut slow = EmaV1.init(Period::new(55)?);
    let mut trigger = EmaV1.init(Period::new(9)?);
    let mut bands = BollingerV1.init(BollingerParams::new(Period::new(20)?, 2.2)?);
    let mut vwap = VwapV1.init(VwapParams::default());
    let timeout = Period::new(5)?;
    let mut setup = SetupV1.init(timeout);
    let mut armed = None;
    let mut previous = None;
    let mut recent_low = f64::INFINITY;
    let mut touched = false;
    let mut result = None;
    for (i, c) in bars.iter().enumerate() {
        let remaining = bars.len() - i;
        let a = AtrV1.update(&mut atr, c)?;
        let f = EmaV1.update(&mut fast, &c.close)?;
        let s = EmaV1.update(&mut slow, &c.close)?;
        let t = EmaV1.update(&mut trigger, &c.close)?;
        let r = RsiV1.update(&mut rsi, &c.close)?;
        let b = BollingerV1.update(&mut bands, &c.close)?;
        let ch = ChopV1.update(&mut chop, c)?;
        let dx = AdxV1.update(&mut adx, c)?.main;
        let vw = VwapV1.update(&mut vwap, c)?;
        let prior = previous.replace(r).flatten();
        let (Some(a), Some(f), Some(s), Some(t), Some(r), Some(b)) = (a, f, s, t, r, b) else {
            continue;
        };
        if remaining <= 3 {
            recent_low = recent_low.min(c.low);
            touched |= t > f && c.low <= t && c.high >= f && c.close >= f;
        }
        // The latest rebound replaces an older setup. Evaluate a break
        // before arming so a candle cannot trigger its own setup.
        let flag = c.close <= s
            && armed.is_some_and(|low| c.low < low || (c.close < c.open && c.close < f));
        let arm = c.close > c.open
            && (c.high - f).abs() <= 0.5 * a
            && f < s
            && c.close <= s
            && (45.0..=55.0).contains(&r)
            && prior.is_some_and(|prev| r > prev);
        if arm {
            setup = SetupV1.init(timeout);
        }
        armed = SetupV1
            .update(
                &mut setup,
                &SetupInput {
                    arm,
                    invalidate: c.close > s || (flag && !arm),
                    value: Some(c.low),
                },
            )?
            .value;
        if remaining == 1 && a > 0.0 {
            result = Some(Features {
                chop: ch,
                adx: dx,
                atr: a,
                fast: f,
                slow: s,
                trigger: t,
                rsi: r,
                vwap: vw,
                lower: b.lower,
                middle: b.middle,
                upper: b.upper,
                pullback: touched,
                low: recent_low,
                flag,
            });
        }
    }
    Ok(result)
}

impl Features {
    fn route(
        &self,
        c: &Candle,
        scale: f64,
    ) -> (
        &'static str,
        &'static str,
        Option<(Direction, StopSpec, TargetSpec)>,
    ) {
        let distance = 1.5 * self.atr * scale;
        let two_r = TargetSpec::RiskMultiple(2.0);
        if self.chop.is_some_and(|v| v >= 61.8) {
            let side = if c.low <= self.lower && self.rsi <= 35.0 && c.close < self.middle {
                Some(Direction::Long)
            } else if c.high >= self.upper && self.rsi >= 65.0 && c.close > self.middle {
                Some(Direction::Short)
            } else {
                None
            };
            return (
                "LATERAL",
                "bb-rsi",
                side.map(|side| {
                    (
                        side,
                        StopSpec::Distance(distance),
                        TargetSpec::Price(self.middle),
                    )
                }),
            );
        }
        if self.chop.is_some() && self.adx.is_some_and(|v| v >= 25.0) {
            if self.fast < self.slow {
                let stop = (self.slow + 0.1 * self.atr).max(c.close + distance);
                return (
                    "BEAR",
                    "flag-retest",
                    self.flag
                        .then_some((Direction::Short, StopSpec::Price(stop), two_r)),
                );
            }
            if self.fast > self.slow {
                let enter = self.pullback
                    && self.trigger > self.fast
                    && c.close > c.open
                    && c.close > self.trigger
                    && self.rsi >= 50.0
                    && self.vwap.is_some_and(|v| c.close > v);
                return (
                    "BULL",
                    "vwap-pullback",
                    enter.then_some((
                        Direction::Long,
                        StopSpec::Price(self.low - 1.8 * self.atr * scale),
                        two_r,
                    )),
                );
            }
        }
        ("NO_NEW_ENTRY", "none", None)
    }
}

impl Strategy for Router {
    type State = VecDeque<Candle>;
    type Params = Params;
    fn descriptor(&self) -> &StrategyDescriptor {
        &self.0
    }
    fn init(&self, params: &Params) -> Result<Self::State, StrategyError> {
        if !params.stop_scale.is_finite() || params.stop_scale <= 0.0 {
            return Err(StrategyError::new("invalid router stop scale"));
        }
        Ok(VecDeque::new())
    }
    fn step(
        &self,
        state: &Self::State,
        input: &StepInput,
        params: &Params,
    ) -> Result<(Self::State, Decision), StrategyError> {
        let bar = &input.candle;
        let time = |t| i64::try_from(t).map_err(|_| StrategyError::new("invalid router time"));
        let c = Candle {
            open_time: time(bar.open_time.0)?,
            close_time: time(bar.close_time.0)?,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: Some(bar.volume),
        };
        if state.len() > BARS
            || c.open_time % INTERVAL != 0
            || c.close_time.checked_sub(c.open_time) != Some(INTERVAL)
            || state.back().is_some_and(|b| b.close_time != c.open_time)
        {
            return Err(StrategyError::new("router requires continuous 15m candles"));
        }
        let mut next = state.clone();
        if next.len() == BARS {
            next.pop_front();
        }
        next.push_back(c);
        let mut decision = Decision {
            actions: vec![],
            diagnostics: Diagnostics::default(),
            readiness: Readiness::NotReady {
                reason: "router_warmup".into(),
            },
        };
        if next.len() < BARS {
            return Ok((next, decision));
        }
        decision.readiness = Readiness::Ready;
        let d = &mut decision.diagnostics;
        let Some(f) = features(&next)? else {
            d.regime = Some("NO_NEW_ENTRY".into());
            d.reason_codes.push("missing_indicator".into());
            return Ok((next, decision));
        };
        let (regime, module, signal) = f.route(&c, params.stop_scale);
        d.regime = Some(regime.into());
        d.module = (module != "none").then(|| module.into());
        for (name, value) in [
            ("adx", f.adx),
            ("chop", f.chop),
            ("vwap", f.vwap),
            ("atr", Some(f.atr)),
            ("rsi", Some(f.rsi)),
            ("ema9", Some(f.trigger)),
            ("ema21", Some(f.fast)),
            ("ema55", Some(f.slow)),
        ] {
            if let Some(value) = value {
                d.indicators.insert(name.into(), value);
            }
        }
        let reason = if input.trade.is_some() || input.pending_entry.is_some() {
            "entry_bound"
        } else if let Some((direction, stop, target)) = signal {
            let (StopSpec::Price(x) | StopSpec::Distance(x)) = stop;
            if !x.is_finite() || x <= 0.0 {
                return Err(StrategyError::new("invalid router protection"));
            }
            decision.actions.push(Action::Enter {
                direction,
                signal_id: format!(
                    "{}:{}:{}",
                    bar.id
                        .0
                        .split_once('|')
                        .ok_or_else(|| StrategyError::new("invalid router cursor"))?
                        .0,
                    c.open_time,
                    match direction {
                        Direction::Long => "LONG",
                        Direction::Short => "SHORT",
                    }
                ),
                stop,
                target_policy: Some(target),
                execution: EntryExecution::ProtectedIoc,
                reason: module.into(),
            });
            "entry"
        } else if regime == "BULL" && f.vwap.is_none() {
            "missing_vwap"
        } else {
            "no_setup"
        };
        d.reason_codes.push(reason.into());
        Ok((next, decision))
    }
}

pub fn content_hash() -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(include_bytes!("regime_router.rs")))
}

#[cfg(test)]
mod tests;
