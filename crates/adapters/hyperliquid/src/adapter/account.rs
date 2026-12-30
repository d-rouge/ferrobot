//! Account equity, margin and positions.

use super::*;

impl HyperliquidAdapter {
    /// Load the perpetual state plus the normalized account figures.
    ///
    /// Reject HIP-3 exposure, which this adapter cannot snapshot faithfully.
    ///
    /// `webData3.perpDexStates` is aligned with `perpDexs`: index 0 is the main
    /// DEX, every other entry with state belongs to a builder DEX. Querying all
    /// of them (hundreds) per account read is not viable, so an active HIP-3
    /// entry is surfaced as an explicit unsupported error instead of a silently
    /// partial snapshot.
    pub(super) async fn ensure_no_hip3_exposure(&self) -> Result<(), ExchangeError> {
        let states = self
            .connection
            .perp_dex_states(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        if states.iter().skip(1).any(hip3_state_is_active) {
            return Err(ExchangeError::MalformedInput {
                message: "HIP-3 DEX exposure is not supported by this adapter's account snapshot"
                    .to_string(),
            });
        }
        Ok(())
    }

    pub(super) async fn load_account(
        &self,
    ) -> Result<(ClearinghouseState, AccountFigures), ExchangeError> {
        let account = self.connection.account();
        let state = self
            .connection
            .clearinghouse_state(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        self.ensure_no_hip3_exposure().await?;
        let mode = self
            .connection
            .abstraction_mode(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let used_margin = state.margin_summary.total_margin_used;
        let unrealized_pnl =
            state
                .asset_positions
                .iter()
                .try_fold(Decimal::ZERO, |acc, entry| {
                    acc.checked_add(entry.position.unrealized_pnl)
                        .ok_or_else(|| overflow("unrealized pnl"))
                })?;

        let figures = match mode {
            AbstractionMode::UnifiedAccount => {
                let usdc = *self
                    .unified_usdc
                    .get_or_try_init(|| self.connection.canonical_usdc_index())
                    .await
                    .map_err(TransportError::into_exchange_error)?;
                let collateral = self
                    .connection
                    .spot_account_state(account)
                    .await
                    .map_err(TransportError::into_exchange_error)?;
                let (spot_total, spot_hold) = collateral
                    .balances
                    .iter()
                    .find(|balance| balance.token == Some(usdc))
                    .map(|balance| (balance.total, balance.hold))
                    .unwrap_or((Decimal::ZERO, Decimal::ZERO));
                let mut limits = collateral
                    .token_to_available_after_maintenance
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .filter(|(index, _)| *index == usdc);
                let maintenance = limits.next().map(|(_, balance)| *balance);
                if limits.next().is_some() {
                    return Err(invalid("duplicate unified USDC maintenance availability"));
                }
                unified_figures(
                    spot_total,
                    spot_hold,
                    used_margin,
                    unrealized_pnl,
                    maintenance,
                )?
            }
            AbstractionMode::Standard => AccountFigures {
                equity: state.margin_summary.account_value,
                available_margin: state
                    .margin_summary
                    .account_value
                    .checked_sub(used_margin)
                    .ok_or_else(|| overflow("available margin"))?
                    .min(state.withdrawable)
                    .max(Decimal::ZERO),
                used_margin,
                withdrawable: state.withdrawable,
                unrealized_pnl,
            },
            AbstractionMode::PortfolioMargin => {
                return Err(ExchangeError::MalformedInput {
                    message: "portfolioMargin account mode is not supported by this adapter yet"
                        .to_string(),
                })
            }
        };
        Ok((state, figures))
    }
}

/// Normalized account figures used by the three account reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AccountFigures {
    pub(super) equity: Decimal,
    pub(super) available_margin: Decimal,
    pub(super) used_margin: Decimal,
    pub(super) withdrawable: Decimal,
    pub(super) unrealized_pnl: Decimal,
}

/// Unified accounts keep the collateral on the spot ledger: the spot USDC
/// total is the equity base (perp `accountValue` is only the margin currently
/// allocated from it), and the unrealized perp P&L is not yet reflected in the
/// spot balance.
pub(super) fn unified_figures(
    spot_total: Decimal,
    spot_hold: Decimal,
    used_margin: Decimal,
    unrealized_pnl: Decimal,
    maintenance: Option<Decimal>,
) -> Result<AccountFigures, ExchangeError> {
    if spot_total < Decimal::ZERO
        || spot_hold < Decimal::ZERO
        || spot_hold > spot_total
        || used_margin < Decimal::ZERO
        || maintenance.is_some_and(|available| available < Decimal::ZERO)
    {
        return Err(invalid("invalid unified account collateral"));
    }
    let equity = spot_total
        .checked_add(unrealized_pnl)
        .ok_or_else(|| overflow("unified equity"))?;
    let free = spot_total
        .checked_sub(spot_hold)
        .ok_or_else(|| overflow("unified free collateral"))?;
    let withdrawable = match maintenance {
        Some(amount) => amount.min(free),
        None if free.is_zero() => Decimal::ZERO,
        None => return Err(invalid("unified USDC maintenance availability is missing")),
    };
    // Report the tighter of the independent venue constraints. The unified
    // hold already accounts for reserved margin, so subtracting both would
    // charge the same collateral twice.
    let available_margin = equity
        .checked_sub(used_margin)
        .ok_or_else(|| overflow("unified available margin"))?
        .min(withdrawable)
        .max(Decimal::ZERO);
    Ok(AccountFigures {
        equity,
        available_margin,
        used_margin,
        withdrawable,
        unrealized_pnl,
    })
}

pub(super) fn position_size_from(state: &ClearinghouseState, market: &str) -> Option<Decimal> {
    state
        .asset_positions
        .iter()
        .find(|entry| entry.position.coin == market)
        .map(|entry| entry.position.szi)
}

/// A non-main `perpDexStates` entry carries account state when it is not the
/// empty `{totalVaultEquity: "0.0"}` placeholder.
pub(super) fn hip3_state_is_active(entry: &serde_json::Value) -> bool {
    entry
        .as_object()
        .map(|object| object.keys().any(|key| key != "totalVaultEquity"))
        .unwrap_or(false)
}

pub(super) fn positions_from(state: &ClearinghouseState) -> Result<Vec<Position>, ExchangeError> {
    state
        .asset_positions
        .iter()
        .filter(|entry| !entry.position.szi.is_zero())
        .map(|entry| {
            let position = &entry.position;
            let size = position.szi.abs();
            let mark_price = if size.is_zero() {
                position.entry_px.unwrap_or_default()
            } else {
                position
                    .position_value
                    .abs()
                    .checked_div(size)
                    .ok_or_else(|| overflow("position mark price"))?
            };
            Ok(Position {
                symbol: Symbol::from(position.coin.clone()),
                direction: if position.szi > Decimal::ZERO {
                    Direction::Long
                } else {
                    Direction::Short
                },
                quantity: size,
                average_entry: position.entry_px.unwrap_or_default(),
                mark_price,
                liquidation_price: position.liquidation_px,
            })
        })
        .collect()
}
