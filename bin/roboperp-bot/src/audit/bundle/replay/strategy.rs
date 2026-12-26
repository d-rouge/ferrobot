//! Replay pure steps from the immutable audit archive, without a checkpoint store.
use super::{mismatch, Issue};
use crate::strategy_runtime::{ema_content_hash, StrategyExecutionSettings, EMA_ENGINE_VERSION};
use ::audit::StrategyEvaluatedRecord as Step;
use domain::strategy::{Decision, StrategyActivation};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use strategies::{
    ema_atr::EmaAtrBlock,
    regime_router::{self, Router},
    runtime::{validate_archived_input, Strategy},
    EmaAtrPullback,
};
use Issue::Missing;

fn digest(value: &impl Serialize) -> Result<String, Issue> {
    let bytes =
        serde_json_canonicalizer::to_vec(value).map_err(|_| Missing("canonical_encoding"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn ema(r: &Step, market: &str) -> Option<EmaAtrBlock> {
    let p = &r.parameters;
    let settings: StrategyExecutionSettings =
        serde_json::from_value(p.get("execution")?.clone()).ok()?;
    let entry = p.get("entry_ms")?.as_i64()?;
    let strategy = EmaAtrPullback::with_timeframes(
        serde_json::from_value(p.get("periods")?.clone()).ok()?,
        market,
        p.get("trend_ms")?.as_i64()?,
        entry,
    )
    .ok()?;
    let anchor = r.anchor.primary.0.rsplit_once('|')?.1.parse::<u64>().ok()?;
    let bars = r
        .activation
        .activation_open
        .0
        .checked_sub(anchor)?
        .checked_div(u64::try_from(entry).ok()?)?;
    EmaAtrBlock::new(
        strategy,
        u32::try_from(bars).ok()?,
        settings.entry_history_bars,
        settings.trend_history_bars,
        settings.stop_atr_multiple,
        settings.target_r_multiple,
    )
    .ok()
}

pub(super) struct Chain {
    activation: StrategyActivation,
    next_open: u64,
    state: String,
}

fn step<S: Strategy>(
    strategy: S,
    params: &S::Params,
    r: &Step,
    before: &str,
) -> Result<(Chain, Decision, String), Issue> {
    if !validate_archived_input(strategy.descriptor(), &r.activation, &r.step_input)
        .unwrap_or(false)
    {
        return Err(Missing("invalid_or_missing_candle_input"));
    }
    let state: S::State = serde_json::from_str(before).map_err(|_| Missing("invalid_state"))?;
    let hash = digest(&state)?;
    if hash != r.state_hash_before
        || r.state_reference
            .as_ref()
            .is_some_and(|s| s != &format!("sha256:{hash}"))
    {
        return Err(mismatch(
            "state_hash_before",
            json!(r.state_hash_before),
            json!(hash),
        ));
    }
    let (after, decision) = strategy
        .step(&state, &r.step_input, params)
        .map_err(|_| Missing("step_rejected"))?;
    let state =
        serde_json_canonicalizer::to_string(&after).map_err(|_| Missing("invalid_state"))?;
    let hash = format!("{:x}", Sha256::digest(state.as_bytes()));
    Ok((
        Chain {
            activation: r.activation.clone(),
            next_open: r.step_input.candle.close_time.0,
            state,
        },
        decision,
        hash,
    ))
}

pub(super) fn evaluate(r: &Step, market: &str, chain: &mut Option<Chain>) -> Result<(), Issue> {
    // Consume the cursor first. After missing evidence only a fresh verified
    // state may resume the fold.
    let previous = chain.take();
    let identity = &r.activation.identity;
    if !matches!(
        r.engine_version.as_str(),
        EMA_ENGINE_VERSION | regime_router::VERSION
    ) {
        return Err(Missing("unsupported_strategy_version"));
    }
    let hash = digest(&r.parameters)?;
    if hash != r.parameter_hash || identity.parameter_hash != hash {
        return Err(mismatch(
            "parameter_hash",
            json!(r.parameter_hash),
            json!(hash),
        ));
    }
    if r.candle_id != r.step_input.candle.id
        || r.anchor != identity.anchor
        || r.anchor.primary.0.split_once('|').map(|x| x.0) != Some(market)
        || r.engine_version != identity.engine_version
        || r.strategy_content_hash != identity.content_hash
        || r.descriptor_hash != identity.descriptor_hash
    {
        return Err(mismatch(
            "step_identity",
            json!({"candle":r.candle_id,"anchor":r.anchor,"engine":r.engine_version,"content":r.strategy_content_hash,"descriptor":r.descriptor_hash}),
            json!({"candle":r.step_input.candle.id,"anchor":identity.anchor,"engine":identity.engine_version,"content":identity.content_hash,"descriptor":identity.descriptor_hash}),
        ));
    }
    let prior = previous
        .as_ref()
        .filter(|p| p.activation == r.activation && p.next_open == r.step_input.candle.open_time.0);
    let before = match (&r.canonical_state_before, prior) {
        (Some(text), Some(p)) if text != &p.state => {
            return Err(mismatch(
                "anchor_discontinuity",
                json!(r.state_hash_before),
                json!(format!("{:x}", Sha256::digest(p.state.as_bytes()))),
            ))
        }
        (Some(text), _) => text,
        (None, Some(p)) => &p.state,
        _ => return Err(Missing("missing_anchor_or_preceding_step")),
    };
    let (next, decision, after) = match r.engine_version.as_str() {
        EMA_ENGINE_VERSION
            if r.strategy_content_hash == ema_content_hash()
                && r.descriptor_hash == strategies::descriptor_hash() =>
        {
            if r.activation.activation_id != hash
                || r.parameters.get("market").and_then(Value::as_str) != Some(market)
            {
                return Err(mismatch(
                    "activation",
                    json!(r.activation.activation_id),
                    json!(hash),
                ));
            }
            step(
                ema(r, market).ok_or(Missing("invalid_strategy_parameters"))?,
                &Ok(None),
                r,
                before,
            )?
        }
        regime_router::VERSION if r.strategy_content_hash == regime_router::content_hash() => {
            let router = Router::default();
            if digest(router.descriptor())? != r.descriptor_hash {
                return Err(Missing("unsupported_descriptor"));
            }
            let id = digest(identity)?;
            if r.activation.activation_id != id {
                return Err(mismatch(
                    "activation",
                    json!(r.activation.activation_id),
                    json!(id),
                ));
            }
            let params = serde_json::from_value(r.parameters.clone())
                .map_err(|_| Missing("invalid_router_parameters"))?;
            router
                .init(&params)
                .map_err(|_| Missing("invalid_router_parameters"))?;
            step(router, &params, r, before)?
        }
        _ => return Err(Missing("unsupported_strategy_version")),
    };
    if after != r.state_hash_after {
        return Err(mismatch(
            "state_hash_after",
            json!(r.state_hash_after),
            json!(after),
        ));
    }
    *chain = Some(next);
    if decision != r.decision {
        return Err(mismatch("decision", json!(r.decision), json!(decision)));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use domain::{
        strategy::{StepInput, StrategyCandle, StrategyIdentity},
        trace::MarketId,
        Timestamp,
    };
    use strategies::runtime::strategy_anchor;

    #[test]
    fn router_replays_verified_anchor_and_detects_changed_state() {
        let router = Router::default();
        let params = regime_router::Params { stop_scale: 1.0 };
        let activation_open = Timestamp(1_800_000_000_000);
        let anchor = strategy_anchor(
            router.descriptor(),
            &MarketId("BTC".into()),
            activation_open,
        )
        .unwrap();
        let identity = StrategyIdentity {
            strategy_id: router.descriptor().strategy_id.clone(),
            content_hash: regime_router::content_hash(),
            descriptor_hash: digest(router.descriptor()).unwrap(),
            parameter_hash: digest(&params).unwrap(),
            engine_version: regime_router::VERSION.into(),
            anchor: anchor.clone(),
        };
        let open = activation_open.0
            - router.descriptor().history_bars as u64 * regime_router::INTERVAL as u64;
        let input = StepInput {
            candle: StrategyCandle {
                id: anchor.primary.clone(),
                open_time: Timestamp(open),
                close_time: Timestamp(open + regime_router::INTERVAL as u64),
                open: 100.,
                high: 102.,
                low: 99.,
                close: 101.,
                volume: 2.,
            },
            secondary: Default::default(),
            trade: None,
            pending_entry: None,
            recent: Default::default(),
            rejections: vec![],
        };
        let seed = router.init(&params).unwrap();
        let (after, decision) = router.step(&seed, &input, &params).unwrap();
        let mut r = Step {
            activation: StrategyActivation {
                activation_id: digest(&identity).unwrap(),
                activation_open,
                identity: identity.clone(),
                warmup_start: Some(anchor.clone()),
            },
            candle_id: anchor.primary.clone(),
            engine_version: identity.engine_version,
            strategy_content_hash: identity.content_hash,
            parameter_hash: identity.parameter_hash,
            descriptor_hash: identity.descriptor_hash,
            parameters: json!(params),
            anchor,
            canonical_state_before: Some(serde_json_canonicalizer::to_string(&seed).unwrap()),
            state_hash_before: digest(&seed).unwrap(),
            state_hash_after: digest(&after).unwrap(),
            state_reference: None,
            evaluation_kind: ::audit::EvaluationKind::Warmup,
            step_input: input,
            decision,
        };
        let mut chain = None;
        assert!(evaluate(&r, "BTC", &mut chain).is_ok());
        r.state_hash_after.clear();
        assert!(matches!(
            evaluate(&r, "BTC", &mut chain),
            Err(Issue::Mismatch("state_hash_after", _))
        ));
        assert!(chain.is_none());
    }
}
