use super::*;
use domain::FundingCharge;
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Url,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Page {
    code: u32,
    next_cursor: Option<String>,
    position_fundings: Vec<Payment>,
}

#[derive(Deserialize)]
struct Payment {
    funding_id: u64,
    market_id: u32,
    timestamp: u64,
    change: String,
}

impl Payment {
    fn charge(
        &self,
        market: u32,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<FundingCharge, Error> {
        let charge_time = Timestamp(
            self.timestamp
                .checked_mul(1000)
                .ok_or_else(|| protocol("invalid funding timestamp"))?,
        );
        if self.market_id != market || charge_time < start || charge_time > end {
            return Err(protocol("funding payment outside requested scope"));
        }
        let change = Decimal::from_str_exact(&self.change)
            .map_err(|_| protocol("invalid funding payment"))?;
        Ok(FundingCharge {
            charge_time,
            amount: -change,
        })
    }
}

impl AccountFeed {
    pub(crate) async fn payments(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<FundingCharge>, Error> {
        if start > end {
            return Err(invalid("inverted funding interval"));
        }
        let client = crate::http_client()?;
        let mut seen = BTreeSet::new();
        let mut payments = BTreeMap::new();
        let mut cursor: Option<String> = None;
        for _ in 0..10 {
            self.token.remaining()?;
            let mut url = Url::parse(&format!("{}positionFunding", self.rest))
                .map_err(|_| invalid("invalid funding endpoint"))?;
            {
                let mut query = url.query_pairs_mut();
                query
                    .append_pair("account_index", &self.account.to_string())
                    .append_pair("market_ids", &self.market.to_string())
                    .append_pair("start_timestamp", &start.0.to_string())
                    .append_pair("end_timestamp", &end.0.to_string())
                    .append_pair("limit", "100");
                if let Some(c) = &cursor {
                    query.append_pair("cursor", c);
                }
            }
            let mut token = HeaderValue::from_str(self.token.secret.expose_secret())
                .map_err(|_| invalid("invalid account authorization"))?;
            token.set_sensitive(true);
            let response = client
                .get(url)
                .header(AUTHORIZATION, token)
                .send()
                .await
                .map_err(|_| transport("funding history request failed"))?;
            let page: Page = serde_json::from_slice(&crate::read_body(response).await?)
                .map_err(|_| protocol("invalid funding response"))?;
            if page.code != 200 || page.position_fundings.len() > 100 {
                return Err(protocol("invalid funding page"));
            }
            for row in page.position_fundings {
                let charge = row.charge(self.market, start, end)?;
                if payments
                    .insert(row.funding_id, charge.clone())
                    .is_some_and(|old| old != charge)
                {
                    return Err(protocol("conflicting funding payment"));
                }
            }
            let Some(next) = page.next_cursor.filter(|c| !c.is_empty()) else {
                let mut charges: Vec<_> = payments.into_values().collect();
                charges.sort_by_key(|c| c.charge_time);
                return Ok(charges);
            };
            if next.len() > 512 || !seen.insert(next.clone()) {
                return Err(protocol("invalid funding history cursor"));
            }
            cursor = Some(next);
        }
        Err(protocol("incomplete funding history"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn payment_inverts_collateral_change_and_checks_scope() {
        let payment = Payment {
            funding_id: 1,
            market_id: 7,
            timestamp: 3600,
            change: "-0.1234".into(),
        };
        let end = Timestamp(3_600_000);
        assert!(
            matches!(payment.charge(7,Timestamp(0),end),Ok(c) if c.amount==Decimal::new(1234,4) && c.charge_time==end)
        );
        assert!(payment.charge(8, Timestamp(0), end).is_err());
        assert!(payment.charge(7, Timestamp(0), Timestamp(3600)).is_err());
    }
}
