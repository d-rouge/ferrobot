//! Bridge Lighter testnet to the shared lease, risk and checkpoint workflow.
use crate::{
    qualification::{QualificationScope, QualificationVenue},
    risk_runtime::FundingForecast,
};
use async_trait::async_trait;
use domain::{
    model::{
        AccountSnapshot, ClientOrderId, Direction, InstrumentInfo, MarketQuote,
        OpenOrderSnapshot as DomainOpenOrder, ProtectionOrderIds, ProtectionRequest, Symbol,
        Timestamp,
    },
    Decimal,
};
use exchange_port::{ExchangeError, ExecutionClient, WriteError};
use lighter::{
    account::ReadToken,
    execution::{ProtectionSupervision, TestnetExecution},
};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

/// Required account and market data outside the order API. No fallback to
/// zero transfers or to the previous hour's settled rate.
#[async_trait]
pub trait RiskInputs: Send + Sync {
    async fn net_transfers_between(
        &self,
        account: u64,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError>;
    async fn funding_forecast(
        &self,
        symbol: &Symbol,
        quote: &MarketQuote,
        quoted_at: i64,
        now: i64,
    ) -> Result<FundingForecast, ExchangeError>;
}

pub struct TestnetRuntime {
    client: TestnetExecution,
    inputs: Box<dyn RiskInputs>,
    last: Mutex<Option<(MarketQuote, Timestamp)>>,
}

fn invalid(message: &str) -> ExchangeError {
    ExchangeError::InvalidOrder {
        message: message.into(),
    }
}

/// Stable across restarts. The durable journal rejects collisions before transmission.
fn client_index(intent: &str) -> String {
    let digest = Sha256::digest(intent.as_bytes());
    let index = digest
        .iter()
        .take(6)
        .fold(0_u64, |acc, b| (acc << 8) | u64::from(*b));
    index.max(1).to_string()
}

impl TestnetRuntime {
    pub fn new(client: TestnetExecution, inputs: Box<dyn RiskInputs>) -> Self {
        Self {
            client,
            inputs,
            last: Mutex::new(None),
        }
    }
    pub fn client(&self) -> &TestnetExecution {
        &self.client
    }
    pub async fn replace_token(&self, token: ReadToken) {
        self.client.replace_token(token).await;
    }
    pub async fn supervise_protection(
        &self,
        pair: &ProtectionOrderIds,
        quantity: Decimal,
        token: ReadToken,
        max_restarts: u32,
    ) -> Result<ProtectionSupervision, ExchangeError> {
        self.client
            .supervise_protection(pair, quantity, token, max_restarts)
            .await
    }
    fn check(&self, symbol: &Symbol) -> Result<(), ExchangeError> {
        if symbol != &self.client.market().pair.symbol {
            return Err(invalid("wrong Lighter runtime symbol"));
        }
        Ok(())
    }
    async fn quote(&self, symbol: &Symbol) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.check(symbol)?;
        let mut last = self.last.lock().await;
        *last = None;
        let observation = self.client.market().quotes().next_quote().await?;
        *last = Some(observation.clone());
        Ok(observation)
    }
}

#[async_trait]
impl QualificationVenue for TestnetRuntime {
    fn broker(&self) -> &'static str {
        "lighter"
    }
    fn scoped_symbol(&self, scope: &QualificationScope<'_>) -> Result<Symbol, String> {
        let symbol = &self.client.market().pair.symbol;
        if scope.network != "testnet"
            || scope.market != symbol.market
            || scope.account != self.client.account_index().to_string()
        {
            return Err(
                "Lighter checkpoint scope does not match the signing account and market".into(),
            );
        }
        Ok(symbol.clone())
    }
    fn client_order_id(&self, intent: &str) -> String {
        client_index(intent)
    }
    async fn recover_pending(&self) -> Result<(), ExchangeError> {
        self.client.recover().await.map(|_| ())
    }
    async fn renewal_due(
        &self,
        ids: &ProtectionOrderIds,
        quantity: Decimal,
    ) -> Result<bool, ExchangeError> {
        self.client.renewal_due(ids, quantity).await
    }
    async fn top_of_book_quote(
        &self,
        symbol: &Symbol,
        slippage_bps: f64,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        if !slippage_bps.is_finite() || slippage_bps < f64::from(self.client.slippage_bps()) {
            return Err(invalid(
                "Lighter execution exceeds the requested slippage band",
            ));
        }
        self.quote(symbol).await
    }
    async fn risk_book_quote(
        &self,
        symbol: &Symbol,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.quote(symbol).await
    }
    async fn net_transfers_between(
        &self,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError> {
        self.inputs
            .net_transfers_between(self.client.account_index(), start_ms, end_ms)
            .await
    }
    fn audit_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Option<Decimal> {
        self.client.limit_price(symbol, direction, quote).ok()
    }
    async fn entry_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Result<Decimal, ExchangeError> {
        self.client.limit_price(symbol, direction, quote)
    }
    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        self.client.trigger_price(symbol, direction, price)
    }
    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<domain::model::Fill, WriteError> {
        self.check(symbol).map_err(WriteError::Refused)?;
        let (_, at) = self
            .last
            .lock()
            .await
            .take()
            .filter(|(book, _)| book == quote)
            .ok_or_else(|| {
                WriteError::Refused(invalid("missing or superseded Lighter execution quote"))
            })?;
        self.client
            .execute_observed_ioc(
                symbol,
                direction,
                (quote, at),
                quantity,
                reduce_only,
                client_order_id,
            )
            .await
    }
    async fn definitively_unfilled(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<bool, ExchangeError> {
        self.check(symbol)?;
        Ok(self
            .client
            .find_order_fills(id.clone(), Timestamp(0))
            .await?
            .is_none())
    }
    async fn midnight_mark(
        &self,
        symbol: &Symbol,
        midnight: Timestamp,
    ) -> Result<Decimal, ExchangeError> {
        self.check(symbol)?;
        self.client
            .market()
            .history(domain::trace::Timeframe("5m".into()), 1, midnight)
            .await?
            .last()
            .filter(|c| c.open_time.0.checked_add(300_000) == Some(midnight.0))
            .map(|c| c.close)
            .ok_or_else(|| invalid("Lighter midnight candle unavailable"))
    }
    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        mut request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        for leg in std::iter::once(&mut request.stop).chain(request.target.iter_mut()) {
            leg.price = self
                .client
                .trigger_price(symbol, direction, leg.price)
                .map_err(WriteError::Refused)?;
        }
        self.client
            .place_protection_orders(
                symbol,
                direction,
                quantity,
                request,
                size_decimals,
                trade_id,
            )
            .await
    }
    async fn zero_funding_at(
        &self,
        symbol: &Symbol,
        settlement: Timestamp,
    ) -> Result<bool, ExchangeError> {
        self.check(symbol)?;
        Ok(self
            .client
            .market()
            .settlement_at(settlement)
            .await?
            .is_zero())
    }
    async fn funding_forecast(
        &self,
        symbol: &Symbol,
        quote: &MarketQuote,
        quote_ts: i64,
        now_ms: i64,
    ) -> Result<Option<FundingForecast>, ExchangeError> {
        self.check(symbol)?;
        self.inputs
            .funding_forecast(symbol, quote, quote_ts, now_ms)
            .await
            .map(Some)
    }
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        self.client.position_size(symbol).await
    }
    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<DomainOpenOrder>, ExchangeError> {
        self.client.open_orders(symbol).await
    }
    async fn prepare_market(
        &self,
        symbol: &Symbol,
        leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        self.client.prepare_market(symbol, leverage).await
    }
    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        self.client.account_snapshot().await
    }
    async fn get_account_state(&self) -> Result<domain::model::AccountState, ExchangeError> {
        self.client.get_account_state().await
    }
    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        self.client.get_instrument_info(symbol).await
    }
    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<domain::model::ClientOrderFill>, ExchangeError> {
        self.client
            .find_order_fills(client_order_id, start_time)
            .await
    }
    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        ids: &[ClientOrderId],
    ) -> Result<Vec<domain::model::ProtectiveFill>, ExchangeError> {
        self.client.protective_fills(symbol, start_time, ids).await
    }
    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        self.client
            .cancel_by_client_order_ids(symbol, client_order_ids)
            .await
    }
    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<domain::model::FundingCharge>, ExchangeError> {
        self.client.funding_charges(symbol, start, end).await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use lighter::{account::ReadToken, signing::TestnetSigner, Network};
    use secrecy::SecretString;
    struct Unavailable;
    #[async_trait]
    impl RiskInputs for Unavailable {
        async fn net_transfers_between(
            &self,
            _: u64,
            _: i64,
            _: i64,
        ) -> Result<Decimal, ExchangeError> {
            Err(invalid("missing transfers"))
        }
        async fn funding_forecast(
            &self,
            _: &Symbol,
            _: &MarketQuote,
            _: i64,
            _: i64,
        ) -> Result<FundingForecast, ExchangeError> {
            Err(invalid("missing forecast"))
        }
    }

    #[tokio::test]
    async fn runtime_binds_testnet_scope_and_refuses_unobserved_quotes_and_missing_inputs() {
        let path = std::env::temp_dir().join(format!(
            "lighter-runtime-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_micros()
        ));
        let market=Network::Testnet.decode_catalog(br#"{"code":200,"order_book_details":[
          {"market_id":1,"symbol":"BTC","market_type":"perp","status":"active","is_frozen":false,
          "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
          "min_initial_margin_fraction":500,"supported_size_decimals":3,"supported_price_decimals":2,
          "min_base_amount":"0.001","min_quote_amount":"10"}]}"#).unwrap().pop().unwrap();
        let symbol = market.pair.symbol.clone();
        let signer = TestnetSigner::new(
            100001,
            4,
            "0x7ce9271649b52e31bc17ceab41cb9a0c46d099a70be498ce9b645aae2f23b14c01cc34021f48d889",
        )
        .unwrap();
        let token = ReadToken::new(
            SecretString::new("synthetic".into()),
            Timestamp(chrono::Utc::now().timestamp_millis() as u64 + 60_000),
        )
        .unwrap();
        let journal = super::super::TestnetJournal::open(&path).unwrap();
        let client = TestnetExecution::new(
            market,
            signer,
            SecretString::new(String::new()),
            token,
            Box::new(journal),
            2,
            180_000,
        )
        .unwrap();
        let runtime = TestnetRuntime::new(client, Box::new(Unavailable));
        let venue: &dyn QualificationVenue = &runtime;
        let mut scope = QualificationScope {
            audit: None,
            bot: "bot",
            account: "100001",
            network: "testnet",
            market: "BTC-PERP",
            owner: "test",
            epoch: 1,
        };
        assert_eq!(venue.scoped_symbol(&scope).unwrap(), symbol);
        scope.account = "0100001";
        assert!(venue.scoped_symbol(&scope).is_err());
        scope.account = "100001";
        scope.network = "mainnet";
        assert!(venue.scoped_symbol(&scope).is_err());
        let id = venue.client_order_id("entry");
        assert_eq!(id, venue.client_order_id("entry"));
        assert_ne!(id, venue.client_order_id("stop"));
        assert!((1..(1u64 << 48)).contains(&id.parse::<u64>().unwrap()));
        let quote = MarketQuote {
            bid: Decimal::from(99),
            ask: Decimal::from(100),
            bid_size: Decimal::ONE,
            ask_size: Decimal::ONE,
            bid_levels: None,
            ask_levels: None,
        };
        assert!(venue.net_transfers_between(1, 2).await.is_err());
        assert!(venue.funding_forecast(&symbol, &quote, 1, 2).await.is_err());
        assert!(venue
            .execute_ioc(
                &symbol,
                Direction::Long,
                &quote,
                Decimal::ONE,
                false,
                ClientOrderId::new(id)
            )
            .await
            .is_err());
        venue.recover_pending().await.unwrap();
        drop(runtime);
        std::fs::remove_file(path).unwrap();
    }
}
