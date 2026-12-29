use async_trait::async_trait;
use domain::{
    model::{Candle, MarketQuote, Symbol, Timeframe, Timestamp},
    Decimal,
};
use exchange_port::{
    Carry, ConnectionDetails, ExecutionClient, Fees, Market, MarketDataStream, Mode, Pair,
    PaperExecution, Provider,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

use super::{interval_ms, invalid, stream::now, transport, Error, Perpetual};

type Quote = (MarketQuote, Timestamp);

/// A single market and ledger for the lifetime of the paper session.
pub struct LighterPaper {
    market: Perpetual,
    account: String,
    simulator: Arc<dyn PaperExecution>,
    quotes: watch::Receiver<Option<Result<Quote, Error>>>,
    connections: Arc<AtomicU64>,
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
        let mut stream = self.quotes();
        let connections = stream.connections.clone();
        let (sender, quotes) = watch::channel(None);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _=sender.closed()=>break,
                    result=stream.read_with_reset(||{sender.send_replace(None);})=>{
                        let failed=result.is_err();
                        if sender.send(Some(result)).is_err()||failed{break}
                    }
                }
            }
        });
        Ok(LighterPaper {
            market: self,
            account,
            simulator,
            quotes,
            connections,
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
            Some(Err(e)) => Err(e.clone()),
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
        ConnectionDetails {
            provider: "lighter",
            symbol: self.market.pair.symbol.clone(),
            account: self.account.clone(),
            websocket_connected: matches!(&*self.quotes.borrow(),Some(Ok((_,ts))) if self.fresh(*ts)),
            reconnects: self.connections.load(Ordering::Relaxed).saturating_sub(1),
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
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match rx.borrow_and_update().clone() {
                    Some(Ok((q, ts))) if self.fresh(ts) => return Ok((q, ts)),
                    Some(Err(e)) => return Err(e),
                    _ => {}
                }
                rx.changed()
                    .await
                    .map_err(|_| transport("quote stream ended"))?;
            }
        })
        .await
        .map_err(|_| transport("no fresh Lighter quote"))?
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
                let Ok(mut bars) = market.history(tf.clone(), 1, Timestamp(end)).await else {
                    break;
                };
                let Some(bar) = bars.pop() else { break };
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
