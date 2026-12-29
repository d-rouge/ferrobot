use super::*;
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Deserialize)]
struct Reply {
    code: u32,
    accounts: Vec<Account>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
struct Account {
    index: u64,
    status: u8,
    available_balance: Decimal,
    total_asset_value: Decimal,
    positions: Vec<Row>,
    #[serde(default)]
    bo_positions: Vec<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
struct Row {
    market_id: u32,
    symbol: String,
    sign: i8,
    position: Decimal,
    position_value: Decimal,
    avg_entry_price: Decimal,
    unrealized_pnl: Decimal,
    liquidation_price: Decimal,
    initial_margin_fraction: Decimal,
}

pub(super) struct Portfolio {
    pub state: AccountState,
    pub snapshot: AccountSnapshot,
    pub margin_fraction: Option<Decimal>,
}

impl Portfolio {
    pub async fn read_at(account: u64, market: &Perpetual, rest_base: &str) -> Result<Self, Error> {
        let at = Timestamp(now()?);
        let body = Network::get_at(rest_base, &format!("account?by=index&value={account}")).await?;
        Self::decode(&body, account, market, at)
    }

    fn decode(body: &[u8], account: u64, market: &Perpetual, at: Timestamp) -> Result<Self, Error> {
        let reply: Reply = serde_json::from_slice(body)
            .map_err(|_| protocol("invalid Lighter account response"))?;
        if reply.code != 200
            || reply.accounts.len() != 1
            || reply.next_cursor.is_some_and(|s| !s.is_empty())
        {
            return Err(protocol("incomplete account response"));
        }
        let row = reply
            .accounts
            .into_iter()
            .next()
            .ok_or_else(|| protocol("missing account"))?;
        if row.index != account || row.status != 0 || !row.bo_positions.is_empty() {
            return Err(invalid("wrong, inactive or unsupported account"));
        }
        let mut positions = Vec::new();
        let mut unrealized = Decimal::ZERO;
        let mut notional = Decimal::ZERO;
        let mut margin_fraction = None;
        let mut ids = BTreeSet::new();
        let mut symbols = BTreeSet::new();
        for p in row.positions {
            if !ids.insert(p.market_id)
                || !symbols.insert(p.symbol.clone())
                || p.symbol.is_empty()
                || (p.market_id == market.market_id) != (p.symbol == market.pair.base)
            {
                return Err(protocol("inconsistent position identity"));
            }
            if p.market_id == market.market_id {
                margin_fraction = Some(p.initial_margin_fraction);
            }
            if p.position.is_zero() && p.position_value.is_zero() && p.unrealized_pnl.is_zero() {
                continue;
            }
            if p.position <= Decimal::ZERO
                || p.position_value <= Decimal::ZERO
                || p.avg_entry_price <= Decimal::ZERO
                || p.liquidation_price < Decimal::ZERO
            {
                return Err(protocol("invalid perpetual position"));
            }
            let direction = match p.sign {
                1 => Direction::Long,
                -1 => Direction::Short,
                _ => return Err(protocol("invalid position sign")),
            };
            let mark_price = p
                .position_value
                .checked_div(p.position)
                .filter(|v| *v > Decimal::ZERO)
                .ok_or_else(overflow)?;
            notional = notional
                .checked_add(p.position_value)
                .ok_or_else(overflow)?;
            unrealized = unrealized
                .checked_add(p.unrealized_pnl)
                .ok_or_else(overflow)?;
            positions.push(Position {
                symbol: Symbol::new(format!("{}-PERP", p.symbol), "testnet", "perp"),
                direction,
                quantity: p.position,
                average_entry: p.avg_entry_price,
                mark_price,
                liquidation_price: (!p.liquidation_price.is_zero()).then_some(p.liquidation_price),
            });
        }
        let equity = row.total_asset_value;
        let available = row.available_balance;
        let used = equity
            .checked_sub(available)
            .ok_or_else(overflow)?
            .max(Decimal::ZERO);
        let snapshot = AccountSnapshot {
            account_value: equity,
            margin_used: used,
            notional,
            unrealized_pnl: unrealized,
            open_positions: u32::try_from(positions.len()).map_err(|_| overflow())?,
            as_of: at,
            source: AccountSource::Venue,
        };
        let state = AccountState {
            equity,
            available_margin: available,
            used_margin: used,
            withdrawable: available.max(Decimal::ZERO),
            unrealized_pnl: unrealized,
            open_positions: positions,
        };
        Ok(Self {
            state,
            snapshot,
            margin_fraction,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn risk_snapshot_includes_other_perpetuals_and_rejects_mixed_scope() {
        let market = super::super::tests::market();
        let position = |market_id, symbol, sign| json!({"market_id":market_id,"symbol":symbol,"sign":sign,"position":"2","position_value":"20","avg_entry_price":"9","unrealized_pnl":"2","liquidation_price":"0","initial_margin_fraction":"10"});
        let reply=json!({"code":200,"accounts":[{"index":7,"status":0,"total_asset_value":"104","available_balance":"80","positions":[position(1,"BTC",1),position(2,"ETH",-1)]}]}).to_string();
        let report = Portfolio::decode(reply.as_bytes(), 7, &market, Timestamp(42)).unwrap();
        assert_eq!(report.snapshot.notional, Decimal::from(40));
        assert_eq!(report.snapshot.open_positions, 2);
        assert_eq!(
            report.snapshot.margin_used,
            report.state.equity - report.state.available_margin
        );
        assert_eq!(report.snapshot.unrealized_pnl, Decimal::from(4));
        assert!(Portfolio::decode(reply.as_bytes(), 8, &market, Timestamp(42)).is_err());
        assert!(Portfolio::decode(
            reply.replace("ETH", "BTC").as_bytes(),
            7,
            &market,
            Timestamp(42)
        )
        .is_err());
    }
}
