use async_trait::async_trait;
use domain::{
    model::{Candle, ConnectionFailure, LinkState, MarketQuote, Symbol, Timeframe, Timestamp},
    Decimal,
};
use exchange_port::{
    Carry, ConnectionDetails, ExecutionClient, Fees, Market, MarketDataStream, Mode, Pair,
    PaperExecution, Provider,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::{future::Future, time::Duration};
use tokio::sync::{mpsc, watch};

use super::{interval_ms, invalid, stream::now, transport, Error, Perpetual, Quotes};

type Quote = (MarketQuote, Timestamp);

const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(60);
const CANDLE_ATTEMPTS: usize = 6;
const CANDLE_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Keep the latest observation until the last reader is dropped. A retryable
/// failure is published and followed by a new connection, so an outage makes
/// the book unavailable without ending the session.
async fn publish(
    mut stream: Quotes,
    sender: watch::Sender<Option<Result<Quote, Error>>>,
    base: Duration,
) {
    let mut delay = base;
    loop {
        let result = tokio::select! {
            _ = sender.closed() => return,
            result = stream.read_with_reset(|| { sender.send_replace(None); }) => result,
        };
        let failure = result.as_ref().err().map(Error::is_retryable);
        if sender.send(Some(result)).is_err() {
            return;
        }
        match failure {
            None => delay = base,
            Some(false) => return,
            Some(true) => {
                tokio::select! {
                    _ = sender.closed() => return,
                    _ = tokio::time::sleep(delay) => {}
                }
                delay = delay.saturating_mul(2).min(MAX_RECONNECT_DELAY);
            }
        }
    }
}

/// Fetch one closed bar, allowing for late publication and short outages.
/// `None` ends the stream: a missing bar is never skipped.
async fn closed_bar<F: Future<Output = Result<Vec<Candle>, Error>>>(
    mut fetch: impl FnMut() -> F,
    mut delay: Duration,
) -> Option<Candle> {
    for attempt in 0..CANDLE_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2);
        }
        match fetch().await {
            Ok(mut bars) => return bars.pop(),
            Err(error) if error.is_retryable() => {}
            Err(_) => return None,
        }
    }
    None
}

/// A single market and ledger for the lifetime of the paper session.
pub struct LighterPaper {
    market: Perpetual,
    account: String,
    simulator: Arc<dyn PaperExecution>,
    quotes: watch::Receiver<Option<Result<Quote, Error>>>,
    connections: Arc<AtomicU64>,
    last_failure: Arc<Mutex<Option<ConnectionFailure>>>,
}

impl Perpetual {
    pub async fn paper(
        self,
        account: String,
        simulator: Arc<dyn PaperExecution>,
    ) -> Result<LighterPaper, Error> {
        if account.is_empty() || simulator.market() != self.pair.symbol.market {
            return Err(invalid("wrong paper account or ledger market"));
        }
        let info = simulator.get_instrument_info(&self.pair.symbol).await?;
        if info.tick_size != self.info.tick_size
            || info.size_decimals != self.info.size_decimals
            || info.step_size != self.info.step_size
            || info.min_order_size < self.info.min_order_size
            || info.min_order_value_usd < self.info.min_order_value_usd
            || info.max_leverage < Decimal::ONE
            || info.max_leverage > self.info.max_leverage
            || !info.max_leverage.fract().is_zero()
        {
            return Err(invalid("paper settings conflict with Lighter instrument"));
        }
        let stream = self.quotes();
        let connections = stream.connections.clone();
        let last_failure = stream.last_failure.clone();
        let (sender, quotes) = watch::channel(None);
        tokio::spawn(publish(stream, sender, RECONNECT_DELAY));
        Ok(LighterPaper {
            market: self,
            account,
            simulator,
            quotes,
            connections,
            last_failure,
        })
    }
}

impl LighterPaper {
    pub async fn settlement(&self) -> Result<(Timestamp, Decimal), Error> {
        self.market.settlement().await
    }

    pub async fn settlement_at(&self, at: Timestamp) -> Result<Decimal, Error> {
        self.market.settlement_at(at).await
    }

    /// Nonblocking observation for timer-driven risk checks.
    pub fn latest_quote(&self) -> Result<Option<Quote>, Error> {
        match &*self.quotes.borrow() {
            Some(Ok((q, ts))) if self.fresh(*ts) => Ok(Some((q.clone(), *ts))),
            Some(Err(e)) if !e.is_retryable() => Err(e.clone()),
            _ => Ok(None),
        }
    }

    fn fresh(&self, at: Timestamp) -> bool {
        now().is_ok_and(|clock| {
            clock.saturating_sub(at.0) <= 5000
                && at.0.saturating_sub(clock) <= exchange_port::DEFAULT_MAX_CLOCK_SKEW_MS as u64
        })
    }
}

#[async_trait]
impl Provider for LighterPaper {
    fn details(&self) -> ConnectionDetails {
        let connections = self.connections.load(Ordering::Relaxed);
        ConnectionDetails {
            provider: "lighter",
            symbol: self.market.pair.symbol.clone(),
            account: self.account.clone(),
            // An open socket without a fresh book is not usable for trading.
            link: if matches!(&*self.quotes.borrow(), Some(Ok((_, ts))) if self.fresh(*ts)) {
                LinkState::Live
            } else if connections == 0 {
                LinkState::Connecting
            } else {
                LinkState::Degraded
            },
            last_failure: *self
                .last_failure
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            reconnects: connections.saturating_sub(1),
            http_fallbacks: 0,
            mode: Mode::Paper,
        }
    }
    fn execution(&self) -> &dyn ExecutionClient {
        self.simulator.as_ref()
    }
    async fn pairs(&self, kind: Market) -> Result<Vec<Pair>, Error> {
        if kind != Market::Perpetual {
            return Err(invalid("only Lighter perpetuals supported"));
        }
        Ok(self
            .market
            .network
            .markets()
            .await?
            .into_iter()
            .map(|m| m.pair)
            .collect())
    }
    async fn select(&mut self, symbol: &Symbol) -> Result<(), Error> {
        if symbol != &self.market.pair.symbol {
            return Err(invalid("paper ledger is bound to another symbol"));
        }
        Ok(())
    }
    async fn fees(&self) -> Result<Fees, Error> {
        Ok(self.market.fees)
    }
    async fn carry(&self) -> Result<Carry, Error> {
        Ok(Carry::Funding {
            rate: self.settlement().await?.1,
            interval_seconds: 3600,
        })
    }
    async fn quote(&self) -> Result<Quote, Error> {
        let mut rx = self.quotes.clone();
        let mut last = None;
        let fresh = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match rx.borrow_and_update().clone() {
                    Some(Ok((q, ts))) if self.fresh(ts) => return Ok((q, ts)),
                    Some(Err(e)) if !e.is_retryable() => return Err(e),
                    Some(Err(e)) => last = Some(e),
                    _ => {}
                }
                rx.changed()
                    .await
                    .map_err(|_| transport("quote stream ended"))?;
            }
        })
        .await;
        fresh.unwrap_or_else(|_| Err(last.unwrap_or_else(|| transport("no fresh Lighter quote"))))
    }
    async fn history(
        &self,
        tf: Timeframe,
        depth: usize,
        as_of: Timestamp,
    ) -> Result<Vec<Candle>, Error> {
        self.market.history(tf, depth, as_of).await
    }
}

#[async_trait]
impl MarketDataStream for LighterPaper {
    async fn subscribe_candles(
        &self,
        symbol: &Symbol,
        tf: Timeframe,
    ) -> Result<mpsc::Receiver<Candle>, Error> {
        if symbol != &self.market.pair.symbol {
            return Err(invalid("wrong candle symbol"));
        }
        let interval = interval_ms(&tf)?;
        let market = self.market.clone();
        let mut end = (now()? / interval + 1) * interval;
        let (tx, rx) = mpsc::channel(16);
        // Request the exact closed bar. Never advance past missing evidence.
        tokio::spawn(async move {
            while let Ok(clock) = now() {
                tokio::select! {
                    _=tx.closed()=>break,
                    _=tokio::time::sleep(Duration::from_millis((end+1000).saturating_sub(clock)))=>{}
                }
                let fetch = || market.history(tf.clone(), 1, Timestamp(end));
                let bar = tokio::select! {
                    _ = tx.closed() => break,
                    bar = closed_bar(fetch, CANDLE_RETRY_DELAY) => bar,
                };
                let Some(bar) = bar else { break };
                if tx.send(bar).await.is_err() {
                    break;
                }
                end += interval;
            }
        });
        Ok(rx)
    }
}

#[async_trait]
impl exchange_port::PaperFeed for LighterPaper {
    fn latest_quote(&self) -> Result<Option<Quote>, Error> {
        LighterPaper::latest_quote(self)
    }

    async fn settlement(&self) -> Result<(Timestamp, Decimal), Error> {
        LighterPaper::settlement(self).await
    }

    async fn settlement_at(&self, at: Timestamp) -> Result<Decimal, Error> {
        LighterPaper::settlement_at(self, at).await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use domain::model::PriceSource;
    use futures::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_tungstenite::tungstenite::Message;

    async fn refuse(listener: &TcpListener, status: &str) {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let _ = tcp.read(&mut [0_u8; 4096]).await.unwrap();
        let reply = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        tcp.write_all(reply.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn quotes_resume_after_a_retryable_failure_and_stop_on_a_fatal_one() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (sender, mut quotes) = watch::channel(None);
        let stream = Quotes::at(url, 0);
        let last_failure = stream.last_failure.clone();
        let task = tokio::spawn(publish(stream, sender, Duration::from_millis(1)));

        refuse(&listener, "429 Too Many Requests").await;
        let (tcp, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("the stream must reconnect")
            .unwrap();
        assert_eq!(
            *last_failure.lock().unwrap(),
            Some(ConnectionFailure::Http),
            "the cause must be visible while reconnecting"
        );
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        ws.send(Message::text(json!({"type":"connected"}).to_string()))
            .await
            .unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::text(
            json!({"type":"subscribed/order_book","channel":"order_book:0","timestamp":now().unwrap(),
                "order_book":{"code":0,"nonce":7,"begin_nonce":0,
                    "bids":[{"price":"99","size":"3"}],"asks":[{"price":"101","size":"1"}]}})
            .to_string(),
        ))
        .await
        .unwrap();
        quotes
            .wait_for(
                |value| matches!(value, Some(Ok((quote, _))) if quote.bid == Decimal::from(99)),
            )
            .await
            .unwrap();

        drop(ws);
        refuse(&listener, "403 Forbidden").await;
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("a fatal error ends the stream")
            .unwrap();
        assert!(matches!(
            &*quotes.borrow(),
            Some(Err(Error::Http4xx { .. }))
        ));
    }

    #[tokio::test]
    async fn a_late_bar_is_retried_but_never_replaced() {
        let bar = Candle {
            symbol: Symbol::new("BTC-PERP", "testnet", "perp"),
            timeframe: Timeframe("5m".into()),
            open_time: Timestamp(0),
            close_time: Timestamp(299_999),
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ONE,
            source: PriceSource("lighter".into()),
            observed_at: Timestamp(300_000),
        };
        let run = |replies: Vec<Result<Vec<Candle>, Error>>| async move {
            let mut replies = replies.into_iter();
            closed_bar(
                || std::future::ready(replies.next().unwrap_or_else(|| Err(transport("down")))),
                Duration::ZERO,
            )
            .await
        };
        let late = || Err(super::super::protocol("missing closed Lighter candles"));
        assert_eq!(
            run(vec![late(), late(), Ok(vec![bar.clone()])]).await,
            Some(bar.clone())
        );
        assert!(run(vec![Err(invalid("fatal")), Ok(vec![bar])])
            .await
            .is_none());
        assert!(run(Vec::new()).await.is_none());
    }
}
