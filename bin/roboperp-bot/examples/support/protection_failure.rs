use async_trait::async_trait;
use domain::model::{
    AccountSnapshot, AccountState, ClientOrderFill, ClientOrderId, Direction, Fill, FundingCharge,
    InstrumentInfo, MarketQuote, OpenOrderSnapshot, ProtectionOrderIds, ProtectionRequest,
    ProtectiveFill, Symbol, Timestamp,
};
use domain::Decimal;
use exchange_port::{ExchangeError, WriteError};
use hyperliquid::HyperliquidAdapter;
use roboperp_bot::protection_policy::ProtectionVenue;
use roboperp_bot::qualification::QualificationVenue;
use roboperp_bot::risk_runtime::FundingForecast;

/// Keep all market observations and fills on the venue. Reject only the
/// protection write so the emergency can be reproduced without racing a
/// market move or manipulating testnet prices.
pub(super) struct RejectProtection<'a>(pub &'a HyperliquidAdapter);

fn rejection() -> ExchangeError {
    ExchangeError::InvalidOrder {
        message: "injected protection rejection in testnet qualification".into(),
    }
}

#[async_trait]
impl QualificationVenue for RejectProtection<'_> {
    fn broker(&self) -> &'static str {
        self.0.broker()
    }
    fn scoped_symbol(
        &self,
        scope: &roboperp_bot::qualification::QualificationScope<'_>,
    ) -> Result<Symbol, String> {
        self.0.scoped_symbol(scope)
    }
    fn client_order_id(&self, intent: &str) -> String {
        self.0.client_order_id(intent)
    }
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        QualificationVenue::position_size(self.0, symbol).await
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        QualificationVenue::open_orders(self.0, symbol).await
    }

    async fn top_of_book_quote(
        &self,
        symbol: &Symbol,
        slippage_bps: f64,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        QualificationVenue::top_of_book_quote(self.0, symbol, slippage_bps).await
    }

    async fn risk_book_quote(
        &self,
        symbol: &Symbol,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        QualificationVenue::risk_book_quote(self.0, symbol).await
    }

    async fn prepare_market(
        &self,
        symbol: &Symbol,
        leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        QualificationVenue::prepare_market(self.0, symbol, leverage).await
    }

    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        QualificationVenue::account_snapshot(self.0).await
    }

    async fn net_transfers_between(
        &self,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError> {
        QualificationVenue::net_transfers_between(self.0, start_ms, end_ms).await
    }

    fn audit_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Option<Decimal> {
        self.0.audit_limit_price(symbol, direction, quote)
    }
    async fn entry_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Result<Decimal, ExchangeError> {
        QualificationVenue::entry_limit_price(self.0, symbol, direction, quote).await
    }

    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        QualificationVenue::protection_trigger_price(self.0, symbol, direction, price).await
    }

    async fn get_account_state(&self) -> Result<AccountState, ExchangeError> {
        QualificationVenue::get_account_state(self.0).await
    }

    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        QualificationVenue::get_instrument_info(self.0, symbol).await
    }

    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError> {
        QualificationVenue::execute_ioc(
            self.0,
            symbol,
            direction,
            quote,
            quantity,
            reduce_only,
            client_order_id,
        )
        .await
    }

    async fn find_order_fills(
        &self,
        id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError> {
        QualificationVenue::find_order_fills(self.0, id, start_time).await
    }

    async fn definitively_unfilled(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<bool, ExchangeError> {
        QualificationVenue::definitively_unfilled(self.0, symbol, id).await
    }

    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start: Timestamp,
        ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, ExchangeError> {
        QualificationVenue::protective_fills(self.0, symbol, start, ids).await
    }

    async fn midnight_mark(
        &self,
        symbol: &Symbol,
        at: Timestamp,
    ) -> Result<Decimal, ExchangeError> {
        QualificationVenue::midnight_mark(self.0, symbol, at).await
    }

    async fn place_protection_orders(
        &self,
        _: &Symbol,
        _: Direction,
        _: Decimal,
        _: ProtectionRequest,
        _: u8,
        _: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        Err(WriteError::Refused(rejection()))
    }

    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        QualificationVenue::cancel_by_client_order_ids(self.0, symbol, ids).await
    }

    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<FundingCharge>, ExchangeError> {
        QualificationVenue::funding_charges(self.0, symbol, start, end).await
    }

    async fn zero_funding_at(&self, symbol: &Symbol, at: Timestamp) -> Result<bool, ExchangeError> {
        QualificationVenue::zero_funding_at(self.0, symbol, at).await
    }

    async fn funding_forecast(
        &self,
        symbol: &Symbol,
        quote: &MarketQuote,
        quoted_at: i64,
        now: i64,
    ) -> Result<Option<FundingForecast>, ExchangeError> {
        QualificationVenue::funding_forecast(self.0, symbol, quote, quoted_at, now).await
    }
}

#[async_trait]
impl ProtectionVenue for RejectProtection<'_> {
    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        QualificationVenue::protection_trigger_price(self, symbol, direction, price).await
    }

    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        QualificationVenue::position_size(self, symbol).await
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        QualificationVenue::open_orders(self, symbol).await
    }

    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        QualificationVenue::cancel_by_client_order_ids(self, symbol, ids).await
    }

    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        QualificationVenue::place_protection_orders(
            self,
            symbol,
            direction,
            quantity,
            request,
            size_decimals,
            trade_id,
        )
        .await
    }
}
