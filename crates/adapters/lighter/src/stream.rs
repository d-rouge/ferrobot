use super::{positive, protocol, transport, Error, Network};
use domain::{
    model::{BookLevel, ConnectionFailure, MarketQuote, Timestamp},
    Decimal,
};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{client::IntoClientRequest, protocol::WebSocketConfig, Message},
    Connector, MaybeTlsStream, WebSocketStream,
};

/// Pull continuously to service heartbeats. A failed or cancelled read drops
/// the entire session, so a subsequent call always starts with a snapshot.
pub struct Quotes {
    pub(super) connections: Arc<AtomicU64>,
    /// Latest failed attempt, including those retried here.
    pub(super) last_failure: Arc<Mutex<Option<ConnectionFailure>>>,
    url: String,
    id: u32,
    session: Option<Session>,
}

impl Quotes {
    pub(super) fn new(network: Network, id: u32) -> Self {
        Self::at(format!("wss://{}/stream", network.host()), id)
    }

    pub(super) fn at(url: String, id: u32) -> Self {
        Self {
            connections: Arc::default(),
            last_failure: Arc::default(),
            url,
            id,
            session: None,
        }
    }

    pub async fn next_quote(&mut self) -> Result<(MarketQuote, Timestamp), Error> {
        self.read_with_reset(|| {}).await
    }

    pub(super) async fn read_with_reset(
        &mut self,
        reset: impl Fn(),
    ) -> Result<(MarketQuote, Timestamp), Error> {
        for delay in [0, 1, 2, 4] {
            if delay > 0 {
                sleep(Duration::from_secs(delay)).await
            }
            let result = timeout(Duration::from_secs(10), async {
                let mut session = match self.session.take() {
                    Some(s) => s,
                    None => {
                        let session = Session::connect(&self.url).await?;
                        self.connections.fetch_add(1, Ordering::Relaxed);
                        session
                    }
                };
                let quote = session.read(self.id).await?;
                self.session = Some(session);
                Ok(quote)
            })
            .await
            .unwrap_or_else(|_| Err(transport("quote timeout")));
            if let Err(error) = &result {
                *self
                    .last_failure
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some(error.connection_failure());
                reset();
            }
            match result {
                Err(Error::Transport { .. } | Error::Protocol { .. }) if delay < 4 => continue,
                other => return other,
            }
        }
        Err(transport("reconnect limit reached"))
    }
}

pub(super) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) async fn connect(url: &str) -> Result<Socket, Error> {
    // Workspace dependencies enable multiple rustls providers.
    let tls = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .map_err(|_| transport("TLS setup failed"))?
    .with_root_certificates(rustls::RootCertStore::from_iter(
        webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
    ))
    .with_no_client_auth();
    let config = WebSocketConfig::default()
        .max_message_size(Some(2 << 20))
        .max_frame_size(Some(2 << 20));
    let mut request = url
        .into_client_request()
        .map_err(|_| protocol("invalid stream URL"))?;
    request.headers_mut().insert(
        "user-agent",
        super::USER_AGENT
            .parse()
            .map_err(|_| protocol("invalid user agent"))?,
    );
    let (socket, _) = connect_async_tls_with_config(
        request,
        Some(config),
        false,
        Some(Connector::Rustls(tls.into())),
    )
    .await
    .map_err(|e| match e {
        tokio_tungstenite::tungstenite::Error::Http(r) if r.status().as_u16() == 429 => {
            Error::RateLimit {
                message: "Lighter WebSocket rate limit".into(),
            }
        }
        tokio_tungstenite::tungstenite::Error::Http(r) if r.status().is_client_error() => {
            Error::Http4xx {
                message: format!("WebSocket handshake HTTP {}", r.status()),
            }
        }
        _ => transport("WebSocket connection failed"),
    })?;
    Ok(socket)
}

struct Session {
    socket: Socket,
    book: Book,
}

impl Session {
    async fn connect(url: &str) -> Result<Self, Error> {
        Ok(Self {
            socket: connect(url).await?,
            book: Book::default(),
        })
    }
    async fn read(&mut self, id: u32) -> Result<(MarketQuote, Timestamp), Error> {
        while let Some(Ok(frame)) = self.socket.next().await {
            let text = match frame {
                Message::Text(t) => t,
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => break,
                _ => return Err(protocol("unexpected WebSocket frame")),
            };
            let event: Event =
                serde_json::from_str(&text).map_err(|_| protocol("invalid WebSocket message"))?;
            let reply = match event {
                Event::Connected => {
                    format!(r#"{{"type":"subscribe","channel":"order_book/{id}"}}"#)
                }
                Event::Ping => r#"{"type":"pong"}"#.into(),
                Event::Shutdown => break,
                Event::Snapshot(data) => {
                    self.book = Book::default();
                    return self.book.apply(data, id, true, now()?);
                }
                Event::Update(data) => return self.book.apply(data, id, false, now()?),
            };
            self.socket
                .send(Message::Text(reply.into()))
                .await
                .map_err(|_| transport("WebSocket write failed"))?;
        }
        Err(transport("WebSocket disconnected"))
    }
}

pub(super) fn now() -> Result<u64, Error> {
    chrono::Utc::now()
        .timestamp_millis()
        .try_into()
        .map_err(|_| transport("invalid system clock"))
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Event {
    Connected,
    Ping,
    Shutdown,
    #[serde(rename = "subscribed/order_book")]
    Snapshot(Data),
    #[serde(rename = "update/order_book")]
    Update(Data),
}
#[derive(Deserialize)]
struct Data {
    channel: String,
    timestamp: u64,
    order_book: Delta,
}
#[derive(Deserialize)]
struct Delta {
    code: u32,
    begin_nonce: u64,
    nonce: u64,
    asks: Vec<Level>,
    bids: Vec<Level>,
}
#[derive(Deserialize)]
struct Level {
    price: String,
    size: String,
}

type Side = BTreeMap<Decimal, Decimal>;
#[derive(Default)]
struct Book {
    bids: Side,
    asks: Side,
    nonce: Option<u64>,
    timestamp: u64,
}

impl Book {
    // All errors discard the owning session, including partially applied levels.
    fn apply(
        &mut self,
        data: Data,
        id: u32,
        snapshot: bool,
        now: u64,
    ) -> Result<(MarketQuote, Timestamp), Error> {
        let delta = data.order_book;
        if data.channel != format!("order_book:{id}") || delta.code != 0 {
            return Err(protocol("unexpected book channel or status"));
        }
        if data.timestamp < self.timestamp
            || now.saturating_sub(data.timestamp) > 5000
            || data.timestamp.saturating_sub(now) > exchange_port::DEFAULT_MAX_CLOCK_SKEW_MS as u64
        {
            return Err(protocol("stale or invalid book timestamp"));
        }
        if !snapshot && (self.nonce != Some(delta.begin_nonce) || delta.nonce <= delta.begin_nonce)
        {
            return Err(protocol("book nonce gap"));
        }
        update(&mut self.bids, delta.bids)?;
        update(&mut self.asks, delta.asks)?;
        let (&bid, &bid_size) = self
            .bids
            .last_key_value()
            .ok_or_else(|| protocol("empty bids"))?;
        let (&ask, &ask_size) = self
            .asks
            .first_key_value()
            .ok_or_else(|| protocol("empty asks"))?;
        if bid >= ask {
            return Err(protocol("crossed book"));
        }
        self.nonce = Some(delta.nonce);
        self.timestamp = data.timestamp;
        let level = |(&price, &size)| BookLevel { price, size };
        Ok((
            MarketQuote {
                bid,
                ask,
                bid_size,
                ask_size,
                bid_levels: Some(self.bids.iter().rev().map(level).collect()),
                ask_levels: Some(self.asks.iter().map(level).collect()),
            },
            Timestamp(data.timestamp),
        ))
    }
}
fn update(side: &mut Side, levels: Vec<Level>) -> Result<(), Error> {
    for level in levels {
        let price = positive(&level.price)?;
        let size = Decimal::from_str_exact(&level.size).map_err(|_| protocol("invalid size"))?;
        if size < Decimal::ZERO {
            return Err(protocol("negative size"));
        }
        if size.is_zero() {
            side.remove(&price);
        } else {
            side.insert(price, size);
        }
        if side.len() > 50_000 {
            return Err(protocol("oversized book"));
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use tokio::net::TcpListener;

    fn snapshot() -> Value {
        json!({"type":"subscribed/order_book","channel":"order_book:0","timestamp":now().unwrap(),
            "order_book":{"code":0,"nonce":7,"begin_nonce":0,
                "bids":[{"price":"98","size":"2"},{"price":"99","size":"3"}],
                "asks":[{"price":"101","size":"1"}]}})
    }

    #[test]
    fn rejects_invalid_books() {
        for (path, bad) in [
            ("/timestamp", json!(0)),
            ("/timestamp", json!(u64::MAX)),
            ("/channel", json!("order_book:1")),
            ("/order_book/asks/0/price", json!("99")),
            ("/order_book/bids/0/size", json!("-1")),
            ("/order_book/asks", json!([])),
            ("/order_book/asks/0/price", json!("NaN")),
        ] {
            let mut frame = snapshot();
            *frame.pointer_mut(path).unwrap() = bad;
            let data = serde_json::from_value(frame).unwrap();
            assert!(Book::default()
                .apply(data, 0, true, now().unwrap())
                .is_err());
        }
        let data = serde_json::from_value(snapshot()).unwrap();
        assert!(Book::default()
            .apply(data, 0, false, now().unwrap())
            .is_err());
        for malformed in ["{", "null", r#"{"type":"update/order_book"}"#] {
            assert!(serde_json::from_str::<Event>(malformed).is_err());
        }
    }

    #[tokio::test]
    async fn resubscribes_after_gap_and_discards_old_levels() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut quotes = Quotes::new(Network::Testnet, 0);
        quotes.url = format!("ws://{}", listener.local_addr().unwrap());
        let server = async {
            for round in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                for (kind, expected) in [
                    (
                        "connected",
                        json!({"type":"subscribe","channel":"order_book/0"}),
                    ),
                    ("ping", json!({"type":"pong"})),
                ] {
                    ws.send(Message::text(json!({"type":kind}).to_string()))
                        .await
                        .unwrap();
                    let reply = ws.next().await.unwrap().unwrap();
                    assert_eq!(
                        serde_json::from_slice::<Value>(&reply.into_data()).unwrap(),
                        expected
                    );
                }
                let mut frame = snapshot();
                if round == 1 {
                    frame["order_book"]["bids"] = json!([{"price":"95","size":"1"}]);
                }
                ws.send(Message::text(frame.to_string())).await.unwrap();
                if round == 0 {
                    frame["type"] = json!("update/order_book");
                    frame["order_book"] = json!({"code":0,"begin_nonce":7,"nonce":11,"bids":[{"price":"99","size":"0"}],"asks":[]});
                    ws.send(Message::text(frame.to_string())).await.unwrap();
                    frame["order_book"]["begin_nonce"] = json!(12);
                    frame["order_book"]["nonce"] = json!(13);
                    ws.send(Message::text(frame.to_string())).await.unwrap();
                }
            }
        };
        let client = async {
            for bid in [99, 98, 95] {
                let (quote, _) = quotes.next_quote().await.unwrap();
                assert_eq!(quote.bid, Decimal::from(bid));
                assert_eq!(quote.bid_levels.unwrap().first().unwrap().price, quote.bid);
            }
        };
        tokio::join!(server, client);
    }
}
