//! Startup checks binding the execution policy to the observed venue costs.

use domain::Decimal;
use exchange_port::Fees;
use risk_engine::RiskConfig;

/// Reject an execution configuration whose venue taker fee is higher than the
/// fee assumed by the risk sizing, or whose adapter slippage band is wider
/// than the risk policy allows. Equality is accepted: the policy is the bound
/// the sizing estimate relies on.
pub fn validate_execution_costs(
    risk: &RiskConfig,
    adapter_slippage_bps: f64,
    fees: Fees,
) -> Result<(), String> {
    if !adapter_slippage_bps.is_finite() || adapter_slippage_bps < 0.0 {
        return Err("invalid adapter slippage_bps".into());
    }
    if !risk.fee_bps.is_finite() || risk.fee_bps < 0.0 {
        return Err("invalid configured risk fee_bps".into());
    }
    let configured_taker = Decimal::try_from(risk.fee_bps)
        .map_err(|_| "configured risk fee_bps is outside the supported range".to_string())?
        .checked_div(Decimal::from(10_000))
        .ok_or_else(|| "configured risk fee_bps is outside the supported range".to_string())?;
    if fees.taker > configured_taker {
        return Err(format!(
            "venue taker fee {} exceeds configured risk fee_bps {}",
            fees.taker, risk.fee_bps
        ));
    }
    if adapter_slippage_bps > risk.slippage_bps {
        return Err(format!(
            "adapter slippage_bps {adapter_slippage_bps} exceeds configured risk slippage_bps {}",
            risk.slippage_bps
        ));
    }
    Ok(())
}
