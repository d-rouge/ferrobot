//! Merge private history into a new WebSocket generation, never a cached
//! account view. Cursor exhaustion describes the API response, not retention.
use super::{
    wire::{OrderRow, Trade},
    *,
};
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Client, Url,
};
use serde::Deserialize;

const PAGE_SIZE: usize = 100;
const MAX_PAGES: usize = 10;

#[derive(Clone)]
pub struct History {
    pub order_pages: usize,
    pub trade_pages: usize,
    pub orders_exhausted: bool,
    pub trades_exhausted: bool,
    /// Previously working orders absent from both new snapshot and history.
    pub unresolved_orders: BTreeSet<u64>,
}

#[derive(Clone, Copy)]
enum Dataset {
    Orders,
    Trades,
}

#[derive(Deserialize)]
struct Page {
    code: u32,
    next_cursor: Option<String>,
    orders: Option<Vec<OrderRow>>,
    trades: Option<Vec<Trade>>,
}

impl AccountFeed {
    async fn page(
        &self,
        client: &Client,
        kind: Dataset,
        cursor: Option<&str>,
    ) -> Result<Page, Error> {
        self.token.remaining()?;
        let path = match kind {
            Dataset::Orders => "accountInactiveOrders",
            Dataset::Trades => "trades",
        };
        let mut url = Url::parse(&format!("{}{path}", self.rest))
            .map_err(|_| invalid("invalid Lighter endpoint"))?;
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("account_index", &self.account.to_string())
                .append_pair("market_id", &self.market.to_string())
                .append_pair("limit", &PAGE_SIZE.to_string());
            if matches!(kind, Dataset::Trades) {
                query
                    .append_pair("sort_by", "timestamp")
                    .append_pair("sort_dir", "desc")
                    .append_pair("aggregate", "false");
            }
            if let Some(cursor) = cursor {
                query.append_pair("cursor", cursor);
            }
        }
        let mut auth = HeaderValue::from_str(self.token.secret.expose_secret())
            .map_err(|_| invalid("invalid account authorization"))?;
        auth.set_sensitive(true);
        let response = client
            .get(url)
            .header(AUTHORIZATION, auth)
            .send()
            .await
            .map_err(|_| transport("account history request failed"))?;
        let body = crate::read_body(response).await?;
        let page: Page = serde_json::from_slice(&body)
            .map_err(|_| protocol("invalid account history response"))?;
        if page.code != 200 {
            return Err(protocol("account history rejected"));
        }
        Ok(page)
    }
}

impl Session {
    pub(super) async fn backfill(&mut self, feed: &AccountFeed) -> Result<(), Error> {
        let client = crate::http_client()?;
        let (order_pages, orders_exhausted) = self.pages(feed, &client, Dataset::Orders).await?;
        let (trade_pages, trades_exhausted) = self.pages(feed, &client, Dataset::Trades).await?;
        self.state.finish_history(History {
            order_pages,
            trade_pages,
            orders_exhausted,
            trades_exhausted,
            unresolved_orders: feed.outstanding.clone(),
        })
    }

    async fn pages(
        &mut self,
        feed: &AccountFeed,
        client: &Client,
        kind: Dataset,
    ) -> Result<(usize, bool), Error> {
        let mut cursor = None;
        let mut seen = BTreeSet::new();
        for index in 1..=MAX_PAGES {
            // Continue servicing heartbeats and deltas while waiting for REST.
            let page = {
                let request = feed.page(client, kind, cursor.as_deref());
                tokio::pin!(request);
                loop {
                    tokio::select! {
                        result=&mut request=>break result?,
                        event=self.read(feed.account,&feed.token)=>event?,
                    }
                }
            };
            match (kind, page.orders, page.trades) {
                (Dataset::Orders, Some(rows), None) if rows.len() <= PAGE_SIZE => {
                    for row in rows {
                        self.state.inactive(row)?
                    }
                }
                (Dataset::Trades, None, Some(rows)) if rows.len() <= PAGE_SIZE => {
                    for row in rows {
                        self.state.execution(row)?
                    }
                }
                _ => return Err(protocol("unexpected history page")),
            }
            let Some(next) = page.next_cursor.filter(|s| !s.is_empty()) else {
                return Ok((index, true));
            };
            if next.len() > 4096 || !seen.insert(next.clone()) {
                return Err(protocol("invalid history cursor"));
            }
            cursor = Some(next);
        }
        Ok((MAX_PAGES, false))
    }
}
