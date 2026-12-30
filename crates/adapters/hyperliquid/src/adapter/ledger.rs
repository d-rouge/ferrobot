//! Equity effect of non-funding ledger movements.

use super::*;

impl HyperliquidAdapter {
    /// Signed net external USDC movements (deposits, withdrawals, vault and
    /// account transfers) that change this account's equity between
    /// `start_ms` and `end_ms`, inclusive. The amount is read from the venue's
    /// non-funding ledger and is independent of any bot-internal capital
    /// allocation. Unknown or ambiguous USDC movements fail closed.
    pub async fn net_transfers_between(
        &self,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError> {
        if start_ms < 0 || end_ms < start_ms {
            return Err(invalid("invalid non-funding ledger window"));
        }
        let start =
            u64::try_from(start_ms).map_err(|_| invalid("invalid non-funding ledger window"))?;
        let end =
            u64::try_from(end_ms).map_err(|_| invalid("invalid non-funding ledger window"))?;
        let account = self.connection.account();
        let mode = self
            .connection
            .abstraction_mode(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let equity = match mode {
            AbstractionMode::UnifiedAccount => EquityLedger::UnifiedSpotUsdc,
            AbstractionMode::Standard => EquityLedger::PerpAccount,
            AbstractionMode::PortfolioMargin => {
                return Err(ExchangeError::MalformedInput {
                    message: "portfolioMargin account mode is not supported by this adapter yet"
                        .to_string(),
                })
            }
        };
        // One transaction hash can carry several movements, so it is not a key.
        let updates = paging::collect(
            start,
            INFO_PAGE_LIMIT,
            |from| async move {
                self.connection
                    .user_non_funding_ledger_updates(account, from, end)
                    .await
                    .map_err(TransportError::into_exchange_error)
            },
            ledger_time,
            Value::to_string,
        )
        .await?
        .complete("non-funding ledger")?;
        net_transfer_sum(&updates, start, end, &account.to_string(), equity)
    }
}

pub(super) fn parse_ledger_decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) => text.parse().ok(),
        Value::Number(number) => number.to_string().parse().ok(),
        _ => None,
    }
}

/// Which ledger the adapter's reported account equity is drawn from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EquityLedger {
    /// Standard accounts: perp `accountValue`; spot balances are excluded.
    PerpAccount,
    /// Unified accounts: spot USDC total is the equity base.
    UnifiedSpotUsdc,
}

pub(super) fn ledger_time(update: &Value) -> Result<u64, ExchangeError> {
    update
        .get("time")
        .and_then(|value| {
            value
                .as_u64()
                .or_else(|| value.as_i64().and_then(|time| u64::try_from(time).ok()))
        })
        .ok_or_else(|| ExchangeError::Protocol {
            message: "non-funding ledger update has an invalid timestamp".into(),
        })
}

pub(super) fn ledger_field(delta: &Value, field: &str) -> Result<Decimal, ExchangeError> {
    delta
        .get(field)
        .and_then(parse_ledger_decimal)
        .map(|value| value.abs())
        .ok_or_else(|| ExchangeError::Protocol {
            message: format!("non-funding ledger update has an invalid `{field}`"),
        })
}

pub(super) fn ledger_address<'a>(delta: &'a Value, field: &str) -> Option<&'a str> {
    delta.get(field).and_then(Value::as_str)
}

pub(super) fn negate(amount: Decimal) -> Result<Decimal, ExchangeError> {
    Decimal::ZERO
        .checked_sub(amount)
        .ok_or_else(|| overflow("non-funding ledger transfer"))
}

/// Signed movement between this account and another party: inflow when the
/// account is only the destination, outflow when it is only the sender, and
/// zero for a transfer to itself.
pub(super) fn counterparty_flow(
    delta: &Value,
    account: &str,
    amount: Decimal,
) -> Result<Decimal, ExchangeError> {
    let is = |field| {
        ledger_address(delta, field).is_some_and(|value| value.eq_ignore_ascii_case(account))
    };
    match (is("user"), is("destination")) {
        (true, true) => Ok(Decimal::ZERO),
        (false, true) => Ok(amount),
        (true, false) => negate(amount),
        // Older replies omit `user` on outgoing transfers.
        (false, false) if ledger_address(delta, "destination").is_some() => negate(amount),
        (false, false) => Err(ExchangeError::Protocol {
            message: "non-funding ledger transfer has no counterparty".into(),
        }),
    }
}

/// Signed change in the reported account equity caused by one non-funding
/// ledger delta. Fees are ignored: counting inflows gross and outflows net
/// errs toward reporting a larger loss, never a smaller one. Trading results
/// (liquidations) are not transfers. USDC movements whose equity effect is
/// not established fail closed.
pub(super) fn ledger_delta_amount(
    delta: &Value,
    account: &str,
    equity: EquityLedger,
) -> Result<Decimal, ExchangeError> {
    let ledger_type =
        delta
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| ExchangeError::Protocol {
                message: "non-funding ledger update is missing its type".into(),
            })?;
    let is_usdc = || {
        delta
            .get("token")
            .and_then(Value::as_str)
            .is_some_and(|token| token.eq_ignore_ascii_case("USDC"))
    };
    let perp_dex = |field| ledger_address(delta, field).is_some_and(str::is_empty);
    match ledger_type {
        "deposit" | "cDeposit" | "vaultDistribution" | "vaultLeaderCommission" => {
            ledger_field(delta, "usdc")
        }
        "withdraw" | "cWithdraw" | "vaultDeposit" | "vaultCreate" => {
            negate(ledger_field(delta, "usdc")?)
        }
        "vaultWithdraw" => ledger_field(delta, "netWithdrawnUsd"),
        "internalTransfer" | "subAccountTransfer" => {
            counterparty_flow(delta, account, ledger_field(delta, "usdc")?)
        }
        "accountClassTransfer" => match equity {
            EquityLedger::UnifiedSpotUsdc => Ok(Decimal::ZERO),
            EquityLedger::PerpAccount => {
                let amount = ledger_field(delta, "usdc")?;
                match delta.get("toPerp").and_then(Value::as_bool) {
                    Some(true) => Ok(amount),
                    Some(false) => negate(amount),
                    None => Err(ExchangeError::Protocol {
                        message: "account class transfer has no direction".into(),
                    }),
                }
            }
        },
        "spotTransfer" | "subAccountSpotTransfer" => {
            if !is_usdc() || equity == EquityLedger::PerpAccount {
                return Ok(Decimal::ZERO);
            }
            counterparty_flow(delta, account, ledger_field(delta, "amount")?)
        }
        "send" => {
            if !is_usdc() {
                return Ok(Decimal::ZERO);
            }
            let amount = ledger_field(delta, "amount")?;
            match equity {
                EquityLedger::UnifiedSpotUsdc => counterparty_flow(delta, account, amount),
                EquityLedger::PerpAccount => {
                    // Only the perp leg of a send changes the perp account value.
                    let flow = counterparty_flow(delta, account, amount)?;
                    let self_send = flow.is_zero();
                    match (perp_dex("sourceDex"), perp_dex("destinationDex")) {
                        (true, true) => Ok(flow),
                        (false, true) if self_send => Ok(amount),
                        (true, false) if self_send => negate(amount),
                        (false, true) if flow > Decimal::ZERO => Ok(flow),
                        (true, false) if flow < Decimal::ZERO => Ok(flow),
                        _ => Ok(Decimal::ZERO),
                    }
                }
            }
        }
        "rewardsClaim" => {
            if is_usdc() {
                ledger_field(delta, "amount")
            } else {
                Ok(Decimal::ZERO)
            }
        }
        "liquidation" => Ok(Decimal::ZERO),
        "cStakingTransfer"
        | "deployGasAuction"
        | "spotGenesis"
        | "borrowLend"
        | "activateDexAbstraction" => {
            if is_usdc() {
                Err(ExchangeError::Protocol {
                    message: format!("unsupported USDC non-funding ledger update `{ledger_type}`"),
                })
            } else {
                Ok(Decimal::ZERO)
            }
        }
        other => Err(ExchangeError::Protocol {
            message: format!("unsupported non-funding ledger update type `{other}`"),
        }),
    }
}

pub(super) fn net_transfer_sum(
    updates: &[Value],
    start_time: u64,
    end_time: u64,
    account: &str,
    equity: EquityLedger,
) -> Result<Decimal, ExchangeError> {
    let mut total = Decimal::ZERO;
    for update in updates {
        let time = ledger_time(update)?;
        if time < start_time || time > end_time {
            continue;
        }
        let delta = update.get("delta").ok_or_else(|| ExchangeError::Protocol {
            message: "non-funding ledger update is missing its delta".into(),
        })?;
        let amount = ledger_delta_amount(delta, account, equity)?;
        total = total
            .checked_add(amount)
            .ok_or_else(|| overflow("non-funding ledger transfers"))?;
    }
    Ok(total)
}
