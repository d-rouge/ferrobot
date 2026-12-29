//! Authoritative net external USDC transfers for the account risk guard.
use super::*;
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Url,
};
use serde::Deserialize;

const MAX_PAGES: usize = 10;
const MAX_ROWS: usize = 500;

#[derive(Deserialize)]
struct Meta {
    code: u32,
    accounts: Vec<MetaAccount>,
    #[serde(default)]
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
struct MetaAccount {
    index: u64,
    #[serde(default)]
    l1_address: String,
    #[serde(default)]
    assets: Vec<MetaAsset>,
}

#[derive(Deserialize)]
struct MetaAsset {
    asset_id: u32,
    symbol: String,
}

#[derive(Deserialize)]
struct TransferPage {
    code: u32,
    transfers: Vec<TransferRow>,
    #[serde(default)]
    cursor: String,
}

#[derive(Deserialize)]
struct TransferRow {
    id: String,
    amount: String,
    timestamp: u64,
    #[serde(rename = "type")]
    kind: String,
    from_account_index: u64,
    to_account_index: u64,
    asset_id: u32,
    fee: String,
}

#[derive(Deserialize)]
struct DepositPage {
    code: u32,
    deposits: Vec<CashRow>,
    #[serde(default)]
    cursor: String,
}

#[derive(Deserialize)]
struct WithdrawPage {
    code: u32,
    withdraws: Vec<CashRow>,
    #[serde(default)]
    cursor: String,
}

#[derive(Deserialize)]
struct CashRow {
    id: String,
    amount: String,
    timestamp: u64,
    status: String,
    asset_id: u32,
}

fn timestamp_ms(raw: u64) -> Result<Timestamp, Error> {
    let ms = if raw < 100_000_000_000 {
        raw.checked_mul(1000)
    } else {
        Some(raw)
    }
    .filter(|value| *value > 0)
    .ok_or_else(|| protocol("invalid transfer timestamp"))?;
    Ok(Timestamp(ms))
}

fn nonnegative(raw: &str) -> Result<Decimal, Error> {
    let value = Decimal::from_str_exact(raw).map_err(|_| protocol("invalid transfer amount"))?;
    if value < Decimal::ZERO {
        return Err(protocol("negative transfer amount"));
    }
    Ok(value)
}

fn in_window(at: Timestamp, start: Timestamp, end: Timestamp) -> bool {
    at >= start && at <= end
}

fn transfer_effect(
    row: TransferRow,
    account: u64,
    usdc: u32,
    start: Timestamp,
    end: Timestamp,
) -> Result<Decimal, Error> {
    if row.asset_id != usdc || row.id.is_empty() {
        return Err(protocol("unexpected transfer asset or id"));
    }
    let at = timestamp_ms(row.timestamp)?;
    let amount = nonnegative(&row.amount)?;
    let fee = nonnegative(&row.fee)?;
    let inflow = row.to_account_index == account;
    let outflow = row.from_account_index == account;
    if !inflow && !outflow {
        return Err(protocol("transfer outside the bound account"));
    }
    let direction_ok = match row.kind.as_str() {
        kind if kind.ends_with("Inflow") => inflow && !outflow,
        kind if kind.ends_with("Outflow") => outflow && !inflow,
        "L2SelfTransfer" => inflow && outflow,
        _ => return Err(protocol("unsupported transfer type")),
    };
    if !direction_ok {
        return Err(protocol("transfer direction disagrees with account"));
    }
    if !in_window(at, start, end) {
        return Ok(Decimal::ZERO);
    }
    if inflow && outflow {
        return Decimal::ZERO
            .checked_sub(fee)
            .ok_or_else(|| protocol("transfer fee overflow"));
    }
    if inflow {
        Ok(amount)
    } else {
        Decimal::ZERO
            .checked_sub(
                amount
                    .checked_add(fee)
                    .ok_or_else(|| protocol("transfer amount overflow"))?,
            )
            .ok_or_else(|| protocol("transfer amount overflow"))
    }
}

fn decode_transfers(
    body: &[u8],
    account: u64,
    usdc: u32,
    start: Timestamp,
    end: Timestamp,
    seen: &mut BTreeSet<String>,
) -> Result<(String, Decimal), Error> {
    let page: TransferPage =
        serde_json::from_slice(body).map_err(|_| protocol("invalid transfer history"))?;
    if page.code != 200 || page.transfers.len() > MAX_ROWS {
        return Err(protocol("invalid transfer history page"));
    }
    let mut net = Decimal::ZERO;
    for row in page.transfers {
        if !seen.insert(row.id.clone()) {
            return Err(protocol("duplicate transfer id"));
        }
        net = net
            .checked_add(transfer_effect(row, account, usdc, start, end)?)
            .ok_or_else(|| protocol("transfer net overflow"))?;
    }
    Ok((page.cursor, net))
}

fn cash_effect(
    row: CashRow,
    deposit: bool,
    usdc: u32,
    start: Timestamp,
    end: Timestamp,
) -> Result<Decimal, Error> {
    if row.asset_id != usdc || row.id.is_empty() {
        return Err(protocol("unexpected cash transfer asset or id"));
    }
    let at = timestamp_ms(row.timestamp)?;
    let amount = nonnegative(&row.amount)?;
    let effective = if deposit {
        row.status == "completed"
    } else {
        matches!(row.status.as_str(), "claimable" | "completed")
    };
    if !effective || !in_window(at, start, end) {
        return Ok(Decimal::ZERO);
    }
    if deposit {
        Ok(amount)
    } else {
        Decimal::ZERO
            .checked_sub(amount)
            .ok_or_else(|| protocol("withdrawal amount overflow"))
    }
}

fn decode_cash(
    body: &[u8],
    deposit: bool,
    usdc: u32,
    start: Timestamp,
    end: Timestamp,
    seen: &mut BTreeSet<String>,
) -> Result<(String, Decimal), Error> {
    let (rows, code, cursor) = if deposit {
        let page: DepositPage =
            serde_json::from_slice(body).map_err(|_| protocol("invalid deposit history"))?;
        (page.deposits, page.code, page.cursor)
    } else {
        let page: WithdrawPage =
            serde_json::from_slice(body).map_err(|_| protocol("invalid withdrawal history"))?;
        (page.withdraws, page.code, page.cursor)
    };
    if code != 200 || rows.len() > MAX_ROWS {
        return Err(protocol("invalid cash history page"));
    }
    let mut net = Decimal::ZERO;
    for row in rows {
        if !seen.insert(row.id.clone()) {
            return Err(protocol("duplicate cash transfer id"));
        }
        net = net
            .checked_add(cash_effect(row, deposit, usdc, start, end)?)
            .ok_or_else(|| protocol("cash transfer net overflow"))?;
    }
    Ok((cursor, net))
}

fn next_cursor(cursor: String, seen: &mut BTreeSet<String>) -> Result<Option<String>, Error> {
    let cursor = cursor.trim().to_owned();
    if cursor.is_empty() {
        return Ok(None);
    }
    if cursor.len() > 4096 || !seen.insert(cursor.clone()) {
        return Err(protocol("invalid transfer history cursor"));
    }
    Ok(Some(cursor))
}

impl AccountFeed {
    async fn metadata(&self) -> Result<(String, u32), Error> {
        self.token.remaining()?;
        let client = crate::http_client()?;
        let mut url = Url::parse(&format!("{}account", self.rest))
            .map_err(|_| invalid("invalid account URL"))?;
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("by", "index")
                .append_pair("value", &self.account.to_string());
        }
        let response = client
            .get(url)
            .send()
            .await
            .map_err(|_| transport("account metadata request failed"))?;
        let meta: Meta = serde_json::from_slice(&crate::read_body(response).await?)
            .map_err(|_| protocol("invalid account metadata"))?;
        if meta.code != 200
            || meta.accounts.len() != 1
            || meta.next_cursor.is_some_and(|cursor| !cursor.is_empty())
        {
            return Err(protocol("incomplete account metadata"));
        }
        let row = meta
            .accounts
            .into_iter()
            .next()
            .ok_or_else(|| protocol("missing account metadata"))?;
        if row.index != self.account
            || row.l1_address.len() != 42
            || !row.l1_address.starts_with("0x")
            || !row
                .l1_address
                .bytes()
                .skip(2)
                .all(|b| b.is_ascii_hexdigit())
        {
            return Err(protocol("invalid account metadata identity"));
        }
        let mut usdc = row.assets.into_iter().filter(|a| a.symbol == "USDC");
        let asset = usdc
            .next()
            .ok_or_else(|| protocol("USDC asset unavailable"))?;
        if usdc.next().is_some() {
            return Err(protocol("ambiguous USDC asset"));
        }
        Ok((row.l1_address, asset.asset_id))
    }

    async fn history_page(
        &self,
        kind: &str,
        l1_address: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        self.token.remaining()?;
        let mut url = Url::parse(&format!("{}{kind}", self.rest))
            .map_err(|_| invalid("invalid transfer endpoint"))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("account_index", &self.account.to_string());
            if let Some(address) = l1_address {
                query.append_pair("l1_address", address);
            }
            if let Some(cursor) = cursor {
                query.append_pair("cursor", cursor);
            }
        }
        let mut auth = HeaderValue::from_str(self.token.secret.expose_secret())
            .map_err(|_| invalid("invalid account authorization"))?;
        auth.set_sensitive(true);
        let response = crate::http_client()?
            .get(url)
            .header(AUTHORIZATION, auth)
            .send()
            .await
            .map_err(|_| transport("transfer history request failed"))?;
        crate::read_body(response).await
    }

    /// Signed net external USDC transfers (deposits, withdrawals and L2
    /// transfers) whose venue timestamp falls in the inclusive window.
    pub async fn net_transfers_between(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Decimal, Error> {
        if start > end {
            return Err(invalid("inverted transfer interval"));
        }
        let (l1_address, usdc) = self.metadata().await?;
        let mut net = Decimal::ZERO;

        let mut seen_rows = BTreeSet::new();
        let mut seen_cursors = BTreeSet::new();
        let mut cursor = None;
        for page in 0..MAX_PAGES {
            let body = self
                .history_page("transfer/history", None, cursor.as_deref())
                .await?;
            let (next, amount) =
                decode_transfers(&body, self.account, usdc, start, end, &mut seen_rows)?;
            net = net
                .checked_add(amount)
                .ok_or_else(|| protocol("transfer net overflow"))?;
            match next_cursor(next, &mut seen_cursors)? {
                Some(next) => cursor = Some(next),
                None => break,
            }
            if page + 1 == MAX_PAGES {
                return Err(protocol("incomplete transfer history"));
            }
        }

        let mut seen_rows = BTreeSet::new();
        let mut seen_cursors = BTreeSet::new();
        let mut cursor = None;
        for page in 0..MAX_PAGES {
            let body = self
                .history_page("deposit/history", Some(&l1_address), cursor.as_deref())
                .await?;
            let (next, amount) = decode_cash(&body, true, usdc, start, end, &mut seen_rows)?;
            net = net
                .checked_add(amount)
                .ok_or_else(|| protocol("transfer net overflow"))?;
            match next_cursor(next, &mut seen_cursors)? {
                Some(next) => cursor = Some(next),
                None => break,
            }
            if page + 1 == MAX_PAGES {
                return Err(protocol("incomplete deposit history"));
            }
        }

        let mut seen_rows = BTreeSet::new();
        let mut seen_cursors = BTreeSet::new();
        let mut cursor = None;
        for page in 0..MAX_PAGES {
            let body = self
                .history_page("withdraw/history", None, cursor.as_deref())
                .await?;
            let (next, amount) = decode_cash(&body, false, usdc, start, end, &mut seen_rows)?;
            net = net
                .checked_add(amount)
                .ok_or_else(|| protocol("transfer net overflow"))?;
            match next_cursor(next, &mut seen_cursors)? {
                Some(next) => cursor = Some(next),
                None => break,
            }
            if page + 1 == MAX_PAGES {
                return Err(protocol("incomplete withdrawal history"));
            }
        }
        Ok(net)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn row(kind: &str, from: u64, to: u64, amount: &str) -> TransferRow {
        TransferRow {
            id: "t1".into(),
            amount: amount.into(),
            timestamp: 1_800_000_000, // seconds -> milliseconds
            kind: kind.into(),
            from_account_index: from,
            to_account_index: to,
            asset_id: 3,
            fee: "0.1".into(),
        }
    }

    #[test]
    fn transfer_direction_fee_and_status_are_accounted_by_window() {
        let window = (Timestamp(1_800_000_000_000), Timestamp(1_800_000_060_000));
        let net = |row: TransferRow| transfer_effect(row, 7, 3, window.0, window.1).unwrap();
        assert_eq!(net(row("L2TransferInflow", 9, 7, "10")), Decimal::from(10));
        assert_eq!(
            net(row("L2TransferOutflow", 7, 9, "10")),
            Decimal::new(-101, 1)
        );
        assert_eq!(net(row("L2SelfTransfer", 7, 7, "10")), Decimal::new(-1, 1));
        let mut outside = row("L2TransferInflow", 9, 7, "10");
        outside.timestamp = 1_900_000_000;
        assert_eq!(net(outside), Decimal::ZERO);
        assert!(transfer_effect(
            row("L2TransferOutflow", 9, 7, "10"),
            7,
            3,
            window.0,
            window.1
        )
        .is_err());
        assert!(transfer_effect(row("bogus", 9, 7, "10"), 7, 3, window.0, window.1).is_err());

        let deposit = |status: &str| CashRow {
            id: "d1".into(),
            amount: "5".into(),
            timestamp: 1_800_000_000_000,
            status: status.into(),
            asset_id: 3,
        };
        assert_eq!(
            cash_effect(deposit("completed"), true, 3, window.0, window.1).unwrap(),
            Decimal::from(5)
        );
        for status in ["pending", "failed", "claimable"] {
            assert_eq!(
                cash_effect(deposit(status), true, 3, window.0, window.1).unwrap(),
                Decimal::ZERO
            );
        }
        assert_eq!(
            cash_effect(deposit("claimable"), false, 3, window.0, window.1).unwrap(),
            Decimal::from(-5)
        );
        assert_eq!(
            cash_effect(deposit("refunded"), false, 3, window.0, window.1).unwrap(),
            Decimal::ZERO
        );
    }

    #[test]
    fn pagination_rejects_duplicate_rows_and_cursors() {
        let window = (Timestamp(1_800_000_000_000), Timestamp(1_800_000_060_000));
        let body = br#"{"code":200,"transfers":[
          {"id":"t1","amount":"1","timestamp":1800000000,"type":"L2TransferInflow",
           "from_account_index":2,"to_account_index":7,"asset_id":3,"fee":"0"}
        ],"cursor":"next"}"#;
        let (cursor, net) =
            decode_transfers(body, 7, 3, window.0, window.1, &mut BTreeSet::new()).unwrap();
        assert_eq!(cursor, "next");
        assert_eq!(net, Decimal::ONE);
        let mut seen = BTreeSet::from(["t1".to_owned()]);
        assert!(decode_transfers(body, 7, 3, window.0, window.1, &mut seen).is_err());
        let mut cursors = BTreeSet::new();
        assert_eq!(
            next_cursor("next".into(), &mut cursors).unwrap(),
            Some("next".into())
        );
        assert!(next_cursor("next".into(), &mut cursors).is_err());
        assert_eq!(next_cursor("".into(), &mut cursors).unwrap(), None);
        let deposit = br#"{"code":200,"deposits":[
          {"id":"d1","amount":"2","timestamp":1800000000000,"status":"completed","asset_id":3}
        ],"cursor":""}"#;
        let (cursor, net) =
            decode_cash(deposit, true, 3, window.0, window.1, &mut BTreeSet::new()).unwrap();
        assert!(cursor.is_empty());
        assert_eq!(net, Decimal::from(2));
        assert!(decode_cash(b"{}", true, 3, window.0, window.1, &mut BTreeSet::new()).is_err());
    }
}
