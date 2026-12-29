//! Read-only private WebSocket. A view is scoped to one account and one
//! perpetual. Balances are account-wide. Orders and fills use venue IDs.
mod backfill;
#[cfg(feature = "testnet-signing")]
mod funding;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests;
mod transfers;
mod wire;
pub use backfill::History;

use crate::{
    invalid, protocol,
    stream::{connect, now, Socket},
    transport, Error, Perpetual,
};
use domain::{
    model::{OrderSide, Symbol, Timestamp},
    Decimal,
};
use futures::{SinkExt, StreamExt};
use secrecy::{ExposeSecret, SecretString};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;

const CHANNELS: [&str; 5] = [
    "user_stats",
    "account_all_assets",
    "account_all_positions",
    "account_all_orders",
    "account_all_trades",
];

/// A pre-generated token. The expiry is Unix time in milliseconds.
/// No signing key is needed. A rejected or expired token must be replaced.
#[derive(Clone)]
pub struct ReadToken {
    secret: SecretString,
    expires_at: Timestamp,
}

impl ReadToken {
    pub fn new(secret: SecretString, expires_at: Timestamp) -> Result<Self, Error> {
        let raw = secret.expose_secret();
        if raw.is_empty() || raw.len() > 4096 || !raw.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid("invalid Lighter auth token"));
        }
        let token = Self { secret, expires_at };
        if token.remaining()? > Duration::from_secs(8 * 3600) {
            return Err(invalid("Lighter token expiry exceeds eight hours"));
        }
        Ok(token)
    }

    fn remaining(&self) -> Result<Duration, Error> {
        let ms = self.expires_at.0.saturating_sub(now()?);
        if ms == 0 {
            return Err(denied("Lighter token expired"));
        }
        Ok(Duration::from_millis(ms))
    }
}

fn denied(message: &str) -> Error {
    Error::Http4xx {
        message: message.into(),
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Stats {
    pub portfolio_value: Decimal,
    pub available_balance: Decimal,
    pub collateral: Decimal,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Asset {
    pub symbol: String,
    pub balance: Decimal,
    pub locked: Decimal,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Position {
    pub signed_size: Decimal,
    pub average_entry: Decimal,
    pub unrealized_pnl: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Pending,
    Open,
    Filled,
    Canceled,
}

impl Status {
    pub fn active(self) -> bool {
        matches!(self, Self::Pending | Self::Open)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Trigger {
    pub kind: String,
    pub price: Decimal,
    pub limit: Decimal,
    pub expiry: Timestamp,
    pub waiting_for_mark: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Order {
    pub trigger: Option<Trigger>,
    pub id: u64,
    pub client_index: Option<u64>,
    pub side: OrderSide,
    pub reduce_only: bool,
    pub status: Status,
    pub remaining: Decimal,
    pub filled: Decimal,
    pub updated_at: Timestamp,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Fill {
    pub fee: Option<Decimal>,
    pub realized_pnl: Option<Decimal>,
    pub trade_id: u64,
    pub order_id: u64,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub price: Decimal,
    pub at: Timestamp,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Coverage {
    Matched,
    MissingFills,
    AheadOfOrder,
    UnknownOrder,
}

#[derive(Clone)]
pub struct AccountView {
    pub account_index: u64,
    pub market_id: u32,
    /// Changes on reconnect or reauthentication. Never infer continuity
    /// between generations from the recent trades snapshot.
    pub generation: u64,
    /// None on the initial WebSocket-only connection.
    pub history: Option<History>,
    pub symbol: Symbol,
    pub stats: Stats,
    pub assets: BTreeMap<u32, Asset>,
    pub position: Option<Position>,
    pub orders: BTreeMap<u64, Order>,
    pub fills: BTreeMap<u64, Fill>,
}

impl AccountView {
    /// Compare executed quantities only. The channels are asynchronous and
    /// an order absent from the latest snapshot has unknown terminal status.
    pub fn coverage(&self, id: u64) -> Result<Coverage, Error> {
        let Some(order) = self.orders.get(&id) else {
            return Ok(Coverage::UnknownOrder);
        };
        let mut observed = Decimal::ZERO;
        for fill in self.fills.values().filter(|f| f.order_id == id) {
            if fill.side != order.side {
                return Err(protocol("order and fill sides disagree"));
            }
            observed = observed
                .checked_add(fill.quantity)
                .ok_or_else(|| protocol("fill quantity overflow"))?;
        }
        Ok(match observed.cmp(&order.filled) {
            std::cmp::Ordering::Equal => Coverage::Matched,
            std::cmp::Ordering::Less => Coverage::MissingFills,
            std::cmp::Ordering::Greater => Coverage::AheadOfOrder,
        })
    }
}

pub struct AccountFeed {
    url: String,
    rest: String,
    history_requested: bool,
    outstanding: BTreeSet<u64>,
    account: u64,
    market: u32,
    symbol: Symbol,
    token: ReadToken,
    generation: u64,
    session: Option<Session>,
}

impl Perpetual {
    pub fn account_feed(&self, account_index: u64, token: ReadToken) -> AccountFeed {
        self.account_feed_at(
            account_index,
            token,
            self.network.stream_url(),
            self.network.rest_base(),
        )
    }

    pub(crate) fn account_feed_at(
        &self,
        account_index: u64,
        token: ReadToken,
        url: String,
        rest: String,
    ) -> AccountFeed {
        AccountFeed {
            url,
            rest,
            history_requested: false,
            outstanding: BTreeSet::new(),
            account: account_index,
            market: self.market_id,
            symbol: self.pair.symbol.clone(),
            token,
            generation: 0,
            session: None,
        }
    }
}

struct Session {
    socket: Socket,
    state: wire::State,
}

impl AccountFeed {
    /// Force a new snapshot and private history read on the next call.
    pub fn request_history(&mut self) {
        self.session = None;
        self.history_requested = true;
    }

    pub fn replace_token(&mut self, token: ReadToken) {
        self.session = None;
        self.token = token;
    }

    /// Drive continuously. Dropping the read future invalidates the session.
    /// No cached state is returned during retries or before all snapshots.
    pub async fn next_view(&mut self) -> Result<&AccountView, Error> {
        let mut previous = self.session.take();
        for delay in [0, 1, 2, 4] {
            let remaining = self.token.remaining()?;
            let result = timeout(remaining, async {
                sleep(Duration::from_secs(delay)).await;
                let mut session = match previous.take() {
                    Some(session) => session,
                    None => {
                        let socket = timeout(Duration::from_secs(10), connect(&self.url))
                            .await
                            .map_err(|_| transport("account handshake timeout"))??;
                        self.generation = self
                            .generation
                            .checked_add(1)
                            .ok_or_else(|| protocol("account generation exhausted"))?;
                        Session {
                            socket,
                            state: wire::State::new(
                                self.account,
                                self.market,
                                self.symbol.clone(),
                                self.generation,
                            ),
                        }
                    }
                };
                if session.state.ready() {
                    session.read(self.account, &self.token).await?;
                } else {
                    timeout(
                        Duration::from_secs(15),
                        session.read(self.account, &self.token),
                    )
                    .await
                    .map_err(|_| transport("account subscription timeout"))??;
                    // A canceled read, transport failure or token rotation
                    // always starts another generation with fresh history.
                    if self.history_requested || self.generation > 1 {
                        timeout(Duration::from_secs(60), session.backfill(self))
                            .await
                            .map_err(|_| transport("account history timeout"))??;
                    }
                }
                self.token.remaining()?;
                Ok(session)
            })
            .await
            .map_err(|_| denied("Lighter token expired"))?;
            match result {
                Err(Error::Transport { .. } | Error::VenueServer { .. }) if delay < 4 => continue,
                other => {
                    self.session = Some(other?);
                    break;
                }
            }
        }
        let view = self
            .session
            .as_ref()
            .and_then(|s| s.state.view())
            .ok_or_else(|| protocol("incomplete account view"))?;
        self.history_requested = false;
        self.outstanding = view
            .orders
            .values()
            .filter(|o| o.status.active())
            .map(|o| o.id)
            .collect();
        if let Some(history) = &view.history {
            self.outstanding.extend(&history.unresolved_orders);
        }
        Ok(view)
    }
}

impl Session {
    async fn read(&mut self, account: u64, token: &ReadToken) -> Result<(), Error> {
        loop {
            let frame = timeout(Duration::from_secs(90), self.socket.next())
                .await
                .map_err(|_| transport("account heartbeat timeout"))?;
            let text = match frame {
                Some(Ok(Message::Text(text))) => text,
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(Ok(Message::Close(_)) | Err(_)) | None => {
                    return Err(transport("account socket closed"))
                }
                _ => return Err(protocol("unexpected account frame")),
            };
            match self.state.apply(&text)? {
                wire::Action::Subscribe => {
                    for name in CHANNELS {
                        token.remaining()?;
                        let message = serde_json::json!({"type":"subscribe","channel":format!("{name}/{account}"),"auth":token.secret.expose_secret()});
                        self.send(message.to_string()).await?;
                    }
                }
                wire::Action::Pong => self.send(r#"{"type":"pong"}"#.into()).await?,
                wire::Action::Data if self.state.ready() => return Ok(()),
                wire::Action::Data => {}
            }
        }
    }
    async fn send(&mut self, text: String) -> Result<(), Error> {
        timeout(
            Duration::from_secs(5),
            self.socket.send(Message::Text(text.into())),
        )
        .await
        .map_err(|_| transport("account write timeout"))?
        .map_err(|_| transport("account write failed"))
    }
}
