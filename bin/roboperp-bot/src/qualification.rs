//! Shared exchange-risk qualification path with mockable venue and durable
//! persistence boundaries. Used by the `testnet_risk_path` example and by
//! deterministic tests that verify cleanup scope and evidence accuracy.

use std::collections::BTreeSet;

use async_trait::async_trait;
use domain::model::{
    AccountSnapshot, ClientOrderId, Direction, InstrumentInfo, MarketQuote,
    OpenOrderSnapshot as DomainOpenOrder, ProtectionLeg, ProtectionOrderIds, ProtectionRequest,
    Symbol, Timestamp, FUNDING_SETTLEMENT_OFFSET_MS,
};
use domain::trace::Mode;
use domain::Decimal;
use exchange_port::{covers, ExchangeError, ExecutionClient, PositionProtection, WriteError};
use hyperliquid::HyperliquidAdapter;
use journal::{EventType, ExitPriceSource, ExitReason, JournalEvent, OpenPosition};
use risk_engine::{
    executable_close_price, AccountRiskLimits, Direction as RiskDirection, PerpetualRisk,
    PortfolioDecision, PositionRiskDecision, RiskConfig, RiskDecision, RiskQuote, RiskSignal,
    RiskTrigger, StopLoss,
};
use safety::{
    classify, ClassifyInput, EntryIntent, ExposureSnapshot, ExposureStatus, LedgerPosition,
    OpenOrderSnapshot, OwnershipLease, RuntimeConfig, RuntimeState,
};
use telemetry::MongoStore;

use crate::account_guard::{
    release_reservation, reservation_id, reserve_using_snapshot, AccountGuardRequest,
    AccountGuardScope,
};
use crate::recorder::Order;
use crate::risk_runtime::{FundingForecast, OpenRiskObservations, PersistedRiskState, RiskRuntime};

mod execution;
pub use execution::maintain_exchange;
use execution::{
    emergency_close, observation_time, place_and_verify_protection, protection_order_roles,
    reconcile_exchange_exits, record_exchange_open, recover_exchange_entry,
    release_verified_entry_reservation, review_exchange_open, signed_quantity, LiveState,
    ProtectionEvidence,
};

pub const ENTRY_INTERVAL: i64 = 900_000;
pub const LEASE_TTL_MS: i64 = 60_000;
pub const MAX_RISK_STEPS: usize = 4;

/// Risk settings used for the qualification scenario. Defaults mirror the
/// original qualification scenario; callers may supply verified venue fee
/// rates or an operator risk fraction.
#[derive(Debug, Clone, PartialEq)]
pub struct QualificationParameters {
    pub fee_bps: f64,
    pub slippage_bps: f64,
    pub risk_per_trade: f64,
    pub max_daily_loss: f64,
    pub entry_quote_band_bps: f64,
    pub review_slippage_bps: Option<f64>,
    pub portfolio_limits: AccountRiskLimits,
}

impl Default for QualificationParameters {
    fn default() -> Self {
        Self {
            fee_bps: 4.5,
            slippage_bps: 2.0,
            risk_per_trade: 0.001,
            max_daily_loss: 0.05,
            entry_quote_band_bps: 2.0,
            review_slippage_bps: None,
            portfolio_limits: AccountRiskLimits {
                max_notional_usd: 0.0,
                max_margin_utilization: 1.0,
                max_open_positions: 1,
                max_daily_loss_pct: 0.05,
            },
        }
    }
}

/// Source of wall-clock observation timestamps.
pub trait Clock {
    fn now_ms(&self) -> i64;
}

/// Venue operations needed by the qualification path. Implemented for the
/// exchange adapters and deterministic test doubles.
#[async_trait]
pub trait QualificationVenue: Send + Sync {
    /// Canonical provider namespace for account locks and reservations.
    fn broker(&self) -> &'static str;
    /// Validate the checkpoint scope and return the adapter's full symbol.
    fn scoped_symbol(&self, scope: &QualificationScope<'_>) -> Result<Symbol, String>;
    /// Stable venue-native ID for the same persisted intent across restarts.
    fn client_order_id(&self, intent: &str) -> String;
    async fn recover_pending(&self) -> Result<(), ExchangeError> {
        Ok(())
    }
    async fn renewal_due(
        &self,
        _ids: &ProtectionOrderIds,
        _quantity: Decimal,
    ) -> Result<bool, ExchangeError> {
        Ok(false)
    }
    fn qualification_kind(&self) -> QualificationOutcomeKind {
        QualificationOutcomeKind::VerifiedTestnet
    }
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError>;
    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<DomainOpenOrder>, ExchangeError>;
    async fn top_of_book_quote(
        &self,
        symbol: &Symbol,
        slippage_bps: f64,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError>;
    async fn risk_book_quote(
        &self,
        symbol: &Symbol,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError>;
    async fn prepare_market(&self, symbol: &Symbol, leverage: Decimal)
        -> Result<u8, ExchangeError>;
    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError>;
    /// Signed net external USDC transfers (deposits, withdrawals, transfers)
    /// on the venue ledger between the UTC day start and `end_ms`.
    async fn net_transfers_between(
        &self,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError>;
    fn audit_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Option<Decimal>;
    async fn entry_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Result<Decimal, ExchangeError>;
    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError>;
    async fn get_account_state(&self) -> Result<domain::model::AccountState, ExchangeError>;
    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError>;
    #[allow(clippy::too_many_arguments)]
    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<domain::model::Fill, WriteError>;
    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<domain::model::ClientOrderFill>, ExchangeError>;
    async fn definitively_unfilled(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<bool, ExchangeError>;
    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        ids: &[ClientOrderId],
    ) -> Result<Vec<domain::model::ProtectiveFill>, ExchangeError>;
    async fn midnight_mark(
        &self,
        _symbol: &Symbol,
        _midnight: Timestamp,
    ) -> Result<Decimal, ExchangeError> {
        Err(ExchangeError::Transport {
            message: "midnight price unavailable".into(),
        })
    }
    #[allow(clippy::too_many_arguments)]
    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError>;
    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError>;
    async fn funding_charges(
        &self,
        _symbol: &Symbol,
        _start: Timestamp,
        _end: Timestamp,
    ) -> Result<Vec<domain::model::FundingCharge>, ExchangeError> {
        Ok(Vec::new())
    }
    async fn zero_funding_at(
        &self,
        _symbol: &Symbol,
        _settlement: Timestamp,
    ) -> Result<bool, ExchangeError> {
        Ok(false)
    }
    async fn funding_forecast(
        &self,
        _symbol: &Symbol,
        _quote: &MarketQuote,
        _quote_ts: i64,
        _now_ms: i64,
    ) -> Result<Option<FundingForecast>, ExchangeError> {
        Ok(None)
    }
}

#[async_trait]
impl QualificationVenue for HyperliquidAdapter {
    fn broker(&self) -> &'static str {
        "hyperliquid"
    }
    fn scoped_symbol(&self, scope: &QualificationScope<'_>) -> Result<Symbol, String> {
        Ok(Symbol::from(scope.market))
    }
    fn client_order_id(&self, intent: &str) -> String {
        hyperliquid::client_order_id(intent)
    }
    async fn zero_funding_at(
        &self,
        symbol: &Symbol,
        settlement: Timestamp,
    ) -> Result<bool, ExchangeError> {
        HyperliquidAdapter::zero_funding_at(self, symbol, settlement).await
    }
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        <Self as ExecutionClient>::position_size(self, symbol).await
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<DomainOpenOrder>, ExchangeError> {
        <Self as ExecutionClient>::open_orders(self, symbol).await
    }

    async fn top_of_book_quote(
        &self,
        symbol: &Symbol,
        slippage_bps: f64,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        if symbol.market != self.market() {
            return Err(ExchangeError::InvalidOrder {
                message: "qualification symbol does not match adapter market".to_string(),
            });
        }
        self.top_of_book_quote(slippage_bps).await
    }

    async fn risk_book_quote(
        &self,
        symbol: &Symbol,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        if symbol.market != self.market() {
            return Err(ExchangeError::InvalidOrder {
                message: "qualification symbol does not match adapter market".into(),
            });
        }
        self.risk_book_quote().await
    }

    async fn prepare_market(
        &self,
        symbol: &Symbol,
        leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        <Self as ExecutionClient>::prepare_market(self, symbol, leverage).await
    }

    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        <Self as ExecutionClient>::account_snapshot(self).await
    }
    async fn net_transfers_between(
        &self,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError> {
        HyperliquidAdapter::net_transfers_between(self, start_ms, end_ms).await
    }

    fn audit_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Option<Decimal> {
        self.cached_ioc_limit_price(symbol, direction, quote)
    }
    async fn entry_limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Result<Decimal, ExchangeError> {
        self.ioc_limit_price(symbol, direction, quote).await
    }

    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        HyperliquidAdapter::protection_trigger_price(self, symbol, direction, price).await
    }

    async fn get_account_state(&self) -> Result<domain::model::AccountState, ExchangeError> {
        <Self as ExecutionClient>::get_account_state(self).await
    }

    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        <Self as ExecutionClient>::get_instrument_info(self, symbol).await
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
        <Self as ExecutionClient>::execute_ioc(
            self,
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
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<domain::model::ClientOrderFill>, ExchangeError> {
        <Self as ExecutionClient>::find_order_fills(self, client_order_id, start_time).await
    }

    async fn definitively_unfilled(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<bool, ExchangeError> {
        self.order_definitively_unfilled(symbol, id).await
    }

    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        ids: &[ClientOrderId],
    ) -> Result<Vec<domain::model::ProtectiveFill>, ExchangeError> {
        <Self as ExecutionClient>::protective_fills(self, symbol, start_time, ids).await
    }

    async fn midnight_mark(
        &self,
        symbol: &Symbol,
        midnight: Timestamp,
    ) -> Result<Decimal, ExchangeError> {
        if symbol.market != self.market() {
            return Err(ExchangeError::MalformedInput {
                message: "midnight mark market mismatch".into(),
            });
        }
        let candles = exchange_port::Provider::history(
            self,
            domain::trace::Timeframe("5m".into()),
            1,
            midnight,
        )
        .await?;
        candles
            .last()
            .filter(|candle| candle.open_time.0.checked_add(300_000) == Some(midnight.0))
            .map(|candle| candle.close)
            .ok_or_else(|| ExchangeError::Transport {
                message: "midnight price unavailable".into(),
            })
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
        <Self as ExecutionClient>::place_protection_orders(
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

    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        <Self as ExecutionClient>::cancel_by_client_order_ids(self, symbol, client_order_ids).await
    }

    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<domain::model::FundingCharge>, ExchangeError> {
        <Self as ExecutionClient>::funding_charges(self, symbol, start, end).await
    }

    async fn funding_forecast(
        &self,
        _symbol: &Symbol,
        quote: &MarketQuote,
        quote_ts: i64,
        now_ms: i64,
    ) -> Result<Option<FundingForecast>, ExchangeError> {
        use exchange_port::{Carry, Provider};
        let carry = <Self as Provider>::carry(self).await?;
        let Carry::Funding {
            rate,
            interval_seconds,
        } = carry
        else {
            return Ok(None);
        };
        if interval_seconds != 3_600 {
            return Err(ExchangeError::MalformedInput {
                message: "unsupported exchange funding interval".into(),
            });
        }
        let next_settlement_ms = next_utc_funding_hour(quote_ts.max(now_ms))
            .map_err(|message| ExchangeError::MalformedInput { message })?;
        let mark_price = quote
            .bid
            .checked_add(quote.ask)
            .and_then(|sum| sum.checked_div(Decimal::from(2)))
            .filter(|mark| *mark > Decimal::ZERO)
            .ok_or_else(|| ExchangeError::MalformedInput {
                message: "invalid funding mark".into(),
            })?;
        Ok(Some(FundingForecast {
            mark_price,
            funding_rate: rate,
            direction: RiskDirection::Long,
            observed_at_ms: quote_ts,
            next_settlement_ms,
        }))
    }
}

/// Risk and safety state restored from a single lease-bound revision.
#[derive(Clone, Debug)]
pub struct QualificationCheckpoint {
    pub revision: u64,
    pub safety: RuntimeState,
    pub risk: PersistedRiskState,
}

/// Durable state persistence used by the qualification path.
#[async_trait]
pub trait QualificationPersistence: Send + Sync {
    async fn reserve_entry(
        &self,
        venue: &dyn QualificationVenue,
        request: &AccountGuardRequest<'_>,
    ) -> Result<PortfolioDecision, String>;
    async fn release_entry(
        &self,
        scope: &AccountGuardScope<'_>,
        reservation_id: &str,
        now_ms: i64,
    ) -> Result<(), String>;
    async fn authorize_exchange_mutation(
        &self,
        scope: &QualificationScope<'_>,
        now_ms: i64,
    ) -> Result<(), String>;
    async fn load_checkpoint(
        &self,
        scope: &QualificationScope<'_>,
        now_ms: i64,
    ) -> Result<Option<QualificationCheckpoint>, String>;
    async fn save_checkpoint(
        &self,
        scope: &QualificationScope<'_>,
        expected_revision: u64,
        safety: &RuntimeState,
        risk: &PersistedRiskState,
        now_ms: i64,
    ) -> Result<u64, String>;
}

#[async_trait]
impl QualificationPersistence for MongoStore {
    async fn reserve_entry(
        &self,
        venue: &dyn QualificationVenue,
        request: &AccountGuardRequest<'_>,
    ) -> Result<PortfolioDecision, String> {
        Ok(reserve_using_snapshot(
            self,
            request,
            async || venue.account_snapshot().await,
            async |start_ms, end_ms| venue.net_transfers_between(start_ms, end_ms).await,
        )
        .await?
        .decision)
    }

    async fn release_entry(
        &self,
        scope: &AccountGuardScope<'_>,
        reservation_id: &str,
        now_ms: i64,
    ) -> Result<(), String> {
        release_reservation(self, scope, reservation_id, now_ms).await?;
        Ok(())
    }

    async fn authorize_exchange_mutation(
        &self,
        scope: &QualificationScope<'_>,
        now_ms: i64,
    ) -> Result<(), String> {
        let scope_id = scope.scope_id();
        let owned = self
            .renew_lease(&scope_id, scope.owner, scope.epoch, LEASE_TTL_MS, now_ms)
            .await
            .map_err(|error| error.to_string())?;
        if !owned {
            return Err("exchange mutation requires the current ownership lease".into());
        }
        let previous = self
            .bot_execution_scope(scope.bot)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(previous) = &previous {
            if previous.scope_id == scope_id {
                if previous.epoch > scope.epoch
                    || (previous.epoch == scope.epoch && previous.owner != scope.owner)
                {
                    return Err("exchange scope is fenced by a newer owner".into());
                }
            } else {
                if previous.expires_at_ms > now_ms {
                    return Err("another execution scope owns this bot".into());
                }
                let checkpoint = self
                    .previous_exchange_checkpoint(&previous.scope_id)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("previous execution scope has no verified checkpoint")?;
                let checkpoint: CheckpointPayload =
                    serde_json::from_value(checkpoint).map_err(|error| error.to_string())?;
                let verified_flat =
                    checkpoint
                        .safety
                        .reconciliation
                        .as_ref()
                        .is_some_and(|record| {
                            record.as_of_ms >= 0
                                && record.as_of_ms <= now_ms
                                && now_ms - record.as_of_ms <= 30_000
                                && record.snapshot.entry_block_reason().is_none()
                        });
                if !verified_flat
                    || checkpoint.safety.has_unresolved_action()
                    || checkpoint
                        .risk
                        .events
                        .last()
                        .is_some_and(|event| event.position.is_some())
                {
                    return Err(
                        "previous execution scope must be reconciled flat before switching".into(),
                    );
                }
            }
        }
        let owned = self
            .save_bot_execution_scope(
                scope.bot,
                previous.as_ref(),
                &telemetry::BotExecutionScope {
                    scope_id: scope_id.clone(),
                    owner: scope.owner.to_string(),
                    epoch: scope.epoch,
                    expires_at_ms: now_ms.saturating_add(LEASE_TTL_MS),
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        if !owned
            || !self
                .renew_lease(&scope_id, scope.owner, scope.epoch, LEASE_TTL_MS, now_ms)
                .await
                .map_err(|error| error.to_string())?
        {
            return Err("exchange ownership changed during scope verification".into());
        }
        Ok(())
    }

    async fn load_checkpoint(
        &self,
        scope: &QualificationScope<'_>,
        now_ms: i64,
    ) -> Result<Option<QualificationCheckpoint>, String> {
        let scope_id = scope.scope_id();
        let checkpoint = self
            .load_exchange_checkpoint(&scope_id, scope.owner, scope.epoch, now_ms)
            .await
            .map_err(|error| error.to_string())?;
        let (safety, risk) = if let Some(state) = checkpoint.state {
            let state: CheckpointPayload =
                serde_json::from_value(state).map_err(|error| error.to_string())?;
            (state.safety, state.risk)
        } else {
            let safety = self
                .load_safety_state(&scope_id)
                .await
                .map_err(|error| error.to_string())?;
            let risk = self
                .load_risk_state(&scope_id)
                .await
                .map_err(|error| error.to_string())?;
            match (safety, risk) {
                (Some(safety), Some(risk)) => (
                    serde_json::from_value(safety).map_err(|error| error.to_string())?,
                    serde_json::from_value(risk).map_err(|error| error.to_string())?,
                ),
                (None, None) => return Ok(None),
                _ => {
                    return Err(
                        "legacy exchange checkpoint is incomplete and requires reconciliation"
                            .into(),
                    )
                }
            }
        };
        Ok(Some(QualificationCheckpoint {
            revision: checkpoint.revision,
            safety,
            risk,
        }))
    }

    async fn save_checkpoint(
        &self,
        scope: &QualificationScope<'_>,
        expected_revision: u64,
        safety: &RuntimeState,
        risk: &PersistedRiskState,
        now_ms: i64,
    ) -> Result<u64, String> {
        let value = serde_json::json!({ "safety": safety, "risk": risk });
        self.save_exchange_checkpoint(
            &scope.scope_id(),
            scope.owner,
            scope.epoch,
            expected_revision,
            &value,
            now_ms,
        )
        .await
        .map_err(|error| error.to_string())
    }
}

/// Scope and identity for one qualification run.
#[derive(serde::Deserialize)]
struct CheckpointPayload {
    safety: RuntimeState,
    risk: PersistedRiskState,
}

#[derive(Debug, Clone)]
pub struct QualificationScope<'a> {
    pub audit: Option<crate::recorder::Recorder>,
    pub bot: &'a str,
    pub account: &'a str,
    pub network: &'a str,
    pub market: &'a str,
    pub owner: &'a str,
    pub epoch: u64,
}

impl QualificationScope<'_> {
    fn write_failure(&self, op: &'static str, error: &WriteError) {
        self.failure(op, &error.clone().into_exchange_error());
    }
    fn failure(&self, op: &'static str, error: &ExchangeError) {
        if let Some(rec) = &self.audit {
            rec.failure(op, error);
        }
    }
    async fn save(
        &self,
        persistence: &dyn QualificationPersistence,
        revision: u64,
        state: &RuntimeState,
        risk: &PersistedRiskState,
        at: i64,
    ) -> Result<u64, String> {
        let revision = persistence
            .save_checkpoint(self, revision, state, risk, at)
            .await?;
        if let Some(rec) = &self.audit {
            rec.intents(state, Some(at));
        }
        Ok(revision)
    }

    pub fn scope_id(&self) -> String {
        format!(
            "{}:{}:{}:exchange:{}",
            self.bot, self.network, self.market, self.account
        )
    }

    fn account_guard_scope<'a>(
        &'a self,
        scope_id: &'a str,
        broker: &'static str,
    ) -> AccountGuardScope<'a> {
        AccountGuardScope {
            bot_name: self.bot,
            venue: broker,
            network: self.network,
            account: self.account,
            scope_id,
        }
    }
}

/// Recorded identifiers and verified exposure owned by this run. Cleanup may
/// touch only these identifiers and exposures.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RunTracker {
    pub preflight_verified: bool,
    pub attempted_entry_cloid: Option<String>,
    pub account_reservation_id: Option<String>,
    pub entry_confirmed: bool,
    pub entry_quantity: Decimal,
    pub entry_price: Decimal,
    pub protective_cloids: Vec<String>,
    pub attempted_risk_cloids: Vec<String>,
    pub confirmed_risk_cloids: Vec<String>,
    pub risk_confirmed_quantity: Decimal,
    pub attempted_cleanup_cloids: Vec<String>,
    pub cleanup_closed_quantity: Decimal,
}

impl RunTracker {
    fn owned_cloids(&self) -> Vec<String> {
        let mut ids = BTreeSet::new();
        if let Some(entry) = &self.attempted_entry_cloid {
            ids.insert(entry.clone());
        }
        for id in &self.protective_cloids {
            ids.insert(id.clone());
        }
        for id in &self.attempted_risk_cloids {
            ids.insert(id.clone());
        }
        for id in &self.attempted_cleanup_cloids {
            ids.insert(id.clone());
        }
        ids.into_iter().collect()
    }

    pub fn expected_run_exposure(&self) -> Decimal {
        let entry = if self.entry_confirmed {
            self.entry_quantity
        } else {
            Decimal::ZERO
        };
        (entry - self.risk_confirmed_quantity - self.cleanup_closed_quantity).max(Decimal::ZERO)
    }
}

/// Distinguishes deterministic mock exercise from verified testnet outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualificationOutcomeKind {
    Simulated,
    VerifiedTestnet,
}

impl QualificationOutcomeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Simulated => "simulated",
            Self::VerifiedTestnet => "verified_testnet",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualificationReport {
    pub kind: QualificationOutcomeKind,
    pub decision: Option<PositionRiskDecision>,
    pub approved_budget: Option<Decimal>,
    pub entry_quantity: Decimal,
    pub entry_price: Decimal,
    pub risk_quantity: Decimal,
    pub remaining_quantity: Decimal,
    pub residual_stop_covered: bool,
    pub protection_detail: String,
    pub scope_id: String,
}

impl std::fmt::Display for QualificationReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} risk path complete: decision={:?} entry_qty={} entry_price={} risk_qty={} remaining={} residual_stop_covered={} protection={}",
            self.kind.as_str(),
            self.decision,
            self.entry_quantity,
            self.entry_price,
            self.risk_quantity,
            self.remaining_quantity,
            self.residual_stop_covered,
            self.protection_detail,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CleanupReport {
    pub performed: bool,
    pub cancelled_cloids: Vec<String>,
    pub closed_quantity: Decimal,
    pub remaining_position: Decimal,
    pub remaining_owned_orders: usize,
}

fn map_orders(orders: &[DomainOpenOrder]) -> Vec<OpenOrderSnapshot> {
    orders
        .iter()
        .map(|order| OpenOrderSnapshot {
            client_order_id: order.client_order_id.0.clone(),
            side: order.side,
            size: order.size.as_f64(),
            reduce_only: order.reduce_only,
            is_trigger: order.is_trigger,
            trigger_price: order.trigger_price.map(|price| price.as_f64()),
        })
        .collect()
}

fn classify_current(
    venue_size: Decimal,
    journal_position: Option<LedgerPosition>,
    orders: &[DomainOpenOrder],
) -> safety::ExposureSnapshot {
    classify(&ClassifyInput {
        venue_size: Some(venue_size.as_f64()),
        venue_error: None,
        ledger_available: true,
        journal_position,
        db_error: None,
        open_orders: Some(map_orders(orders)),
    })
}

fn ledger_from_position(
    position: &OpenPosition,
    stop_trigger: f64,
    target_trigger: Option<f64>,
    tick: f64,
    ids: Vec<String>,
) -> LedgerPosition {
    LedgerPosition {
        quantity: position.quantity.as_f64(),
        direction: position.direction,
        size_decimals: position.size_decimals,
        stop: position.stop.as_f64(),
        target: position.target.map(|target| target.as_f64()),
        stop_trigger: Some(stop_trigger),
        target_trigger,
        price_tick_size: Some(tick),
        protective_client_order_ids: ids,
    }
}

async fn resolve_fill(
    venue: &dyn QualificationVenue,
    cloid: ClientOrderId,
    submitted_at: Timestamp,
    acknowledged: Option<&domain::model::Fill>,
) -> Result<domain::model::ClientOrderFill, ExchangeError> {
    let mut last_error = None;
    for _ in 0..20 {
        match venue.find_order_fills(cloid.clone(), submitted_at).await {
            Ok(Some(fill))
                if fill.client_order_id == cloid
                    && fill.order_ids.len() == 1
                    && acknowledged.is_none_or(|ack| {
                        fill.order_ids.contains(&ack.order_id) && fill.quantity == ack.quantity
                    }) =>
            {
                return Ok(fill)
            }
            Ok(Some(_)) => {
                last_error = Some(ExchangeError::Ambiguous {
                    message: "indexed order does not match the IOC acknowledgement".into(),
                })
            }
            Ok(None) => {}
            Err(error) => last_error = Some(error),
        }
        tokio_sleep().await;
    }
    Err(last_error.unwrap_or_else(|| ExchangeError::Ambiguous {
        message: "fills were not indexed for client order id".to_string(),
    }))
}

async fn tokio_sleep() {
    #[cfg(target_arch = "wasm32")]
    {}
    // The qualification path is only used from async binaries/tests.
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
}

pub(crate) fn next_utc_funding_hour(at: i64) -> Result<i64, String> {
    use chrono::Timelike;
    chrono::DateTime::from_timestamp_millis(at)
        .and_then(|time| time.with_minute(0))
        .and_then(|time| time.with_second(0))
        .and_then(|time| time.with_nanosecond(0))
        .and_then(|time| time.checked_add_signed(chrono::TimeDelta::hours(1)))
        .map(|time| time.timestamp_millis())
        .ok_or_else(|| "invalid funding boundary".into())
}

async fn sync_funding_through(
    venue: &dyn QualificationVenue,
    runtime: &mut RiskRuntime,
    symbol: &Symbol,
    now_ms: i64,
) -> Result<(), String> {
    let now = Timestamp(u64::try_from(now_ms).map_err(|_| "invalid funding cutoff")?);
    let persisted = runtime.persisted_state();
    let watermark = persisted.funding_complete_through;
    if now <= watermark {
        return Ok(());
    }
    let from = i64::try_from(watermark.0).map_err(|_| "invalid funding watermark")?;
    let first = persisted
        .events
        .first()
        .map_or(watermark, |event| event.timestamp.max(watermark));
    let mut hour =
        next_utc_funding_hour(i64::try_from(first.0).map_err(|_| "invalid first execution time")?)?;
    if hour > now_ms {
        return runtime
            .mark_funding_complete_through(now)
            .map_err(|error| error.to_string());
    }
    let charges = venue
        .funding_charges(symbol, watermark, now)
        .await
        .map_err(|error| format!("funding history lookup failed: {error}"))?;
    let mut covered = now;
    while hour <= now_ms {
        let settlement =
            Timestamp(u64::try_from(hour).map_err(|_| "invalid settlement timestamp")?);
        if runtime.trade_held_before(settlement).is_some()
            && !charges.iter().any(|charge| {
                charge.charge_time >= settlement
                    && charge.charge_time.0
                        <= settlement.0.saturating_add(FUNDING_SETTLEMENT_OFFSET_MS)
            })
            && !venue
                .zero_funding_at(symbol, settlement)
                .await
                .map_err(|error| error.to_string())?
        {
            covered = Timestamp(settlement.0 - 1);
            break;
        }
        hour = next_utc_funding_hour(hour)?;
    }
    let covered_charges: Vec<_> = charges
        .into_iter()
        .filter(|charge| charge.charge_time <= covered)
        .collect();
    runtime
        .reconcile_funding_history(&covered_charges, Timestamp(from as u64), covered, now_ms)
        .map_err(|error| error.to_string())?;
    if covered < now {
        return Err("exchange funding settlement is awaiting authoritative payment".into());
    }
    Ok(())
}

/// Run the shared risk path against a venue, persisting durable intents
/// before each IOC and journaling confirmed fills.
#[allow(clippy::too_many_arguments)]
pub async fn qualify(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    funding: Option<&FundingForecast>,
    tracker: &mut RunTracker,
) -> Result<QualificationReport, String> {
    qualify_with_parameters(
        venue,
        persistence,
        clock,
        scope,
        funding,
        tracker,
        &QualificationParameters::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn qualify_with_parameters(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    funding: Option<&FundingForecast>,
    tracker: &mut RunTracker,
    parameters: &QualificationParameters,
) -> Result<QualificationReport, String> {
    if scope.network != "testnet" {
        return Err("exchange qualification requires testnet".into());
    }
    run_entry_cycle(
        venue,
        persistence,
        clock,
        scope,
        funding,
        tracker,
        EntryScenario::Qualification(parameters),
    )
    .await
}

pub struct ExchangeEntry<'a> {
    pub signal: &'a RiskSignal,
    pub config: &'a RiskConfig,
    pub capital: Decimal,
    pub portfolio_limits: AccountRiskLimits,
    pub entries_paused: bool,
    pub operator_paused: Option<&'a (dyn Fn() -> bool + Sync)>,
}

#[derive(Clone, Copy)]
enum EntryScenario<'a> {
    Qualification(&'a QualificationParameters),
    Live(&'a ExchangeEntry<'a>),
}

/// Admit a strategy signal through the same persistence, account guard and
/// exchange execution path as qualification.
pub async fn run_exchange_entry(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    tracker: &mut RunTracker,
    entry: &ExchangeEntry<'_>,
) -> Result<QualificationReport, String> {
    run_entry_cycle(
        venue,
        persistence,
        clock,
        scope,
        None,
        tracker,
        EntryScenario::Live(entry),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_entry_cycle(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    funding: Option<&FundingForecast>,
    tracker: &mut RunTracker,
    scenario: EntryScenario<'_>,
) -> Result<QualificationReport, String> {
    let symbol = venue.scoped_symbol(scope)?;
    // Verified preflight: any lookup error or pre-existing exposure aborts
    // before any venue mutation and leaves cleanup unnecessary.
    let preflight_position = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| format!("preflight position lookup failed: {error}"))?;
    let preflight_orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| format!("preflight order lookup failed: {error}"))?;
    if preflight_position != Decimal::ZERO || !preflight_orders.is_empty() {
        return Err(
            "testnet market already has a position or open orders; aborting before writes".into(),
        );
    }
    tracker.preflight_verified = true;

    let quote_band = match scenario {
        EntryScenario::Qualification(parameters) => parameters.entry_quote_band_bps,
        EntryScenario::Live(entry) => entry.config.slippage_bps,
    };
    let review_slippage = match scenario {
        EntryScenario::Qualification(parameters) => parameters.review_slippage_bps,
        EntryScenario::Live(_) => None,
    };
    let max_clock_skew_ms = match scenario {
        EntryScenario::Qualification(_) => risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        EntryScenario::Live(entry) => entry.config.max_clock_skew_ms,
    };
    let operator_paused = || match scenario {
        EntryScenario::Live(entry) => {
            entry.entries_paused || entry.operator_paused.is_some_and(|paused| paused())
        }
        EntryScenario::Qualification(_) => false,
    };
    let quote_observation = venue
        .top_of_book_quote(&symbol, quote_band)
        .await
        .inspect_err(|error| scope.failure("top_of_book_quote", error))
        .map_err(|error| format!("quote lookup failed: {error}"))?;
    let quote = quote_observation.0;
    let quote_ts = observation_time(quote_observation.1, clock, max_clock_skew_ms)?;
    let instrument = venue
        .get_instrument_info(&symbol)
        .await
        .inspect_err(|error| scope.failure("get_instrument_info", error))
        .map_err(|error| format!("instrument lookup failed: {error}"))?;
    let size_decimals = instrument.size_decimals;
    let account_state = venue
        .get_account_state()
        .await
        .inspect_err(|error| scope.failure("get_account_state", error))
        .map_err(|error| format!("account state lookup failed: {error}"))?;
    let (mut config, seed_capital, signal, portfolio_limits, entries_paused) = match scenario {
        EntryScenario::Qualification(parameters) => {
            let close_ms = quote_ts.div_euclid(ENTRY_INTERVAL) * ENTRY_INTERVAL;
            let candle_open = close_ms - ENTRY_INTERVAL;
            let entry_price_estimate = quote.ask.as_f64() * (1.0 + 2.0 / 10_000.0);
            let stop_estimate = entry_price_estimate * (1.0 - 0.005);
            (
                RiskConfig {
                    market: scope.market.to_string(),
                    max_daily_trades: 4,
                    max_daily_loss: parameters.max_daily_loss,
                    max_drawdown_pct: 0.0,
                    max_spread_bps: 0.0,
                    max_atr_pct: 0.0,
                    cooldown_candles: 2,
                    fee_bps: parameters.fee_bps,
                    slippage_bps: parameters.slippage_bps,
                    stop_gap_bps: risk_engine::DEFAULT_STOP_GAP_BPS,
                    thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
                    max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
                    risk_per_trade: parameters.risk_per_trade,
                    leverage: 1.0,
                    min_order_value_usd: instrument.min_order_value_usd.as_f64(),
                    max_margin_utilization: 1.0,
                    max_account_notional_usd: 0.0,
                    paper_capital_usd: account_state.equity.as_f64(),
                },
                account_state.equity,
                RiskSignal {
                    id: format!("{}:{candle_open}:LONG", scope.market),
                    market: scope.market.to_string(),
                    direction: RiskDirection::Long,
                    candle_open_time: candle_open,
                    candle_close_time: close_ms,
                    entry_interval_ms: ENTRY_INTERVAL,
                    atr: None,
                    stop_loss: StopLoss::Price(stop_estimate),
                    take_profit: Some(risk_engine::TakeProfit::RiskMultiple(1.5)),
                },
                parameters.portfolio_limits,
                false,
            )
        }
        EntryScenario::Live(entry) => (
            entry.config.clone(),
            entry.capital,
            entry.signal.clone(),
            entry.portfolio_limits,
            entry.entries_paused,
        ),
    };
    if account_state.equity <= Decimal::ZERO || seed_capital <= Decimal::ZERO {
        return Err("positive exchange equity and allocation are required".into());
    }
    config.min_order_value_usd = config
        .min_order_value_usd
        .max(instrument.min_order_value_usd.as_f64());
    let leverage = Decimal::try_from(config.leverage).map_err(|error| error.to_string())?;
    if !leverage.fract().is_zero() || leverage < Decimal::ONE || leverage > instrument.max_leverage
    {
        return Err("configured leverage is outside venue limits".into());
    }
    let direction = match signal.direction {
        RiskDirection::Long => Direction::Long,
        RiskDirection::Short => Direction::Short,
    };
    let candle_open = signal.candle_open_time;
    let checkpoint = persistence.load_checkpoint(scope, clock.now_ms()).await?;
    let (mut revision, mut safety_state, mut runtime) = match checkpoint {
        Some(checkpoint) => {
            if checkpoint.safety.has_unresolved_action()
                || checkpoint
                    .risk
                    .events
                    .last()
                    .is_some_and(|event| event.position.is_some())
            {
                return Err("exchange checkpoint has unresolved exposure or intents".into());
            }
            if checkpoint
                .risk
                .scope
                .as_ref()
                .map(|binding| binding.account.as_str())
                != Some(scope.account)
            {
                return Err("exchange checkpoint account does not match".into());
            }
            let runtime = RiskRuntime::restore(
                scope.bot,
                scope.network,
                scope.market,
                Mode::Exchange,
                config.clone(),
                30_000,
                PerpetualRisk::CONTRACT.id,
                checkpoint.risk,
            )
            .map_err(|error| error.to_string())?;
            (checkpoint.revision, checkpoint.safety, runtime)
        }
        None => {
            let runtime = RiskRuntime::new_with_account(
                scope.bot,
                scope.account,
                scope.network,
                scope.market,
                Mode::Exchange,
                config.clone(),
                30_000,
                seed_capital,
                PerpetualRisk::CONTRACT.id,
            )
            .map_err(|error| error.to_string())?;
            (0, RuntimeState::default(), runtime)
        }
    };
    runtime.set_audit(scope.audit.clone());
    if revision == 0 && runtime.persisted_state().events.is_empty() {
        runtime
            .mark_funding_complete_through(Timestamp(quote_ts as u64))
            .map_err(|error| error.to_string())?;
    } else {
        sync_funding_through(venue, &mut runtime, &symbol, quote_ts).await?;
    }
    let opening_balance = runtime
        .accounting(quote_ts, None)
        .map_err(|error| error.to_string())?
        .settled_balance;
    let day = runtime.day();
    if day.is_none_or(|day| !day.covers_day(quote_ts)) {
        let (balance, allocation) = if day.is_some() {
            let at = chrono::DateTime::from_timestamp_millis(quote_ts)
                .ok_or("invalid exchange opening time")?;
            let midnight = at
                .date_naive()
                .and_hms_opt(0, 0, 0)
                .ok_or("invalid exchange day cutoff")?
                .and_utc()
                .timestamp_millis();
            let balance = runtime
                .accounting_before(midnight, None)
                .map_err(|error| error.to_string())?
                .settled_balance;
            (balance, runtime.active_allocation(midnight - 1))
        } else {
            (opening_balance, runtime.active_allocation(quote_ts))
        };
        runtime
            .open_day(quote_ts, balance, Decimal::ZERO, allocation)
            .map_err(|error| error.to_string())?;
    }

    let api_quote = RiskQuote {
        market: Some(scope.market.to_string()),
        sz_decimals: Some(size_decimals),
        timestamp: quote_ts,
        bid: quote.bid.as_f64(),
        ask: quote.ask.as_f64(),
        bid_size: quote.bid_size.as_f64(),
        ask_size: quote.ask_size.as_f64(),
    };
    let entry_funding = match funding {
        Some(forecast) => Some(forecast.clone()),
        None => venue
            .funding_forecast(&symbol, &quote, quote_ts, quote_ts)
            .await
            .inspect_err(|error| scope.failure("funding_forecast", error))
            .map_err(|error| format!("funding forecast lookup failed: {error}"))?,
    };
    let assessment = runtime
        .review_entry_with_funding(
            &signal,
            &api_quote,
            quote_ts,
            None,
            account_state.available_margin,
            entries_paused || operator_paused() || safety_state.entries_paused,
            false,
            entry_funding.as_ref(),
        )
        .map_err(|error| error.to_string())?;
    let RiskDecision::Allowed { plan } = assessment.decision else {
        return Err(format!("risk blocked entry: {:?}", assessment.decision));
    };
    let approved_budget = assessment
        .approved_trade_budget
        .ok_or("approved budget missing")?;

    let trade_id = signal.id.clone();
    let scope_id = scope.scope_id();
    let cloid = |suffix: &str| {
        venue.client_order_id(&format!(
            "{scope_id}:{}:{trade_id}:{suffix}",
            PerpetualRisk::CONTRACT.id
        ))
    };
    let entry_cloid = ClientOrderId::new(cloid("entry"));
    let stop_cloid = ClientOrderId::new(cloid("stop"));
    let target_cloid = plan.target.map(|_| ClientOrderId::new(cloid("target")));
    let quantity = Decimal::try_from(plan.quantity).map_err(|error| error.to_string())?;
    let fill_relative_protection = signal.fill_relative_protection().map_err(|error| error.0)?;
    let limit_price = venue
        .entry_limit_price(&symbol, direction, &quote)
        .await
        .inspect_err(|error| scope.failure("entry_limit_price", error))
        .map_err(|error| error.to_string())?;
    let notional = quantity
        .checked_mul(limit_price.max(quote.ask))
        .ok_or("entry notional overflow")?;
    let guard_scope = scope.account_guard_scope(&scope_id, venue.broker());
    let reservation = reservation_id(&scope_id, &entry_cloid.0);
    let guard_now = clock.now_ms();
    let guard = AccountGuardRequest {
        audit: scope
            .audit
            .as_ref()
            .map(|audit| (audit, signal.id.as_str())),
        scope: guard_scope.clone(),
        reservation_id: &reservation,
        notional_usd: notional.as_f64(),
        margin_usd: notional
            .checked_div(leverage)
            .ok_or("entry margin overflow")?
            .as_f64(),
        limits: portfolio_limits,
        // The guard measures venue transfers from the stored daily baseline.
        daily_start_equity_usd: None,
        daily_net_transfers_usd: 0.0,
        now_ms: guard_now,
        max_snapshot_age_ms: 30_000,
        max_clock_skew_ms: config.max_clock_skew_ms,
        reservation_ttl_ms: 120_000,
        lock_ttl_ms: 10_000,
    };
    if let PortfolioDecision::Blocked { reason } = persistence.reserve_entry(venue, &guard).await? {
        return Err(format!("portfolio blocked entry: {reason}"));
    }
    tracker.account_reservation_id = Some(reservation.clone());

    safety_state
        .record_heartbeat(quote_ts)
        .map_err(|error| error.to_string())?;
    safety_state.set_lease(OwnershipLease {
        owner: scope.owner.to_string(),
        fencing_epoch: scope.epoch,
        expires_at_ms: quote_ts.saturating_add(LEASE_TTL_MS),
    });
    if let Some(rec) = &scope.audit {
        rec.intents(&safety_state, None);
    }
    let mut intent = EntryIntent::prepare(
        scope.bot,
        scope.network,
        scope.market,
        Mode::Exchange,
        &signal.id,
        &trade_id,
        direction,
        quantity,
        Decimal::try_from(plan.price).map_err(|error| error.to_string())?,
        Decimal::try_from(plan.stop).map_err(|error| error.to_string())?,
        plan.target
            .map(Decimal::try_from)
            .transpose()
            .map_err(|error| error.to_string())?,
        size_decimals,
        approved_budget,
        &entry_cloid.0,
        &stop_cloid.0,
        target_cloid.as_ref().map(|id| id.0.as_str()),
        scope.epoch,
        quote_ts,
    )
    .map_err(|error| error.to_string())?;
    intent.fill_relative_protection = fill_relative_protection;
    intent.set_policy_version(PerpetualRisk::CONTRACT.id);
    intent.account_reservation_id = Some(reservation.clone());
    intent.observation = Some(safety::OrderObservation {
        bid: quote.bid,
        ask: quote.ask,
        quoted_at_ms: quote_ts,
        signal_candle_open_ms: candle_open,
    });
    let mut intent = safety_state
        .prepare_entry_action(scope.owner, scope.epoch, quote_ts, intent)
        .map_err(|error| error.to_string())?;
    safety_state
        .update_intent(intent.clone())
        .map_err(|error| error.to_string())?;
    persistence
        .authorize_exchange_mutation(scope, clock.now_ms())
        .await?;
    let prepared_size_decimals = venue
        .prepare_market(&symbol, leverage)
        .await
        .inspect_err(|error| scope.failure("prepare_market", error))
        .map_err(|error| format!("prepare market failed: {error}"))?;
    if prepared_size_decimals != size_decimals {
        return Err("venue size precision changed before entry".into());
    }
    revision = scope
        .save(
            persistence,
            revision,
            &safety_state,
            runtime.persisted_state(),
            clock.now_ms(),
        )
        .await?;

    let flat = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?
        .is_zero()
        && venue
            .open_orders(&symbol)
            .await
            .inspect_err(|error| scope.failure("open_orders", error))
            .map_err(|error| error.to_string())?
            .is_empty();
    if !flat
        || operator_paused()
        || observation_time(quote_observation.1, clock, max_clock_skew_ms).is_err()
    {
        intent.state = safety::IntentState::Closed;
        intent.updated_at_ms = clock.now_ms();
        safety_state
            .update_intent(intent)
            .map_err(|error| error.to_string())?;
        scope
            .save(
                persistence,
                revision,
                &safety_state,
                runtime.persisted_state(),
                clock.now_ms(),
            )
            .await?;
        return Err("venue exposure or quote changed before IOC".into());
    }
    intent.state = safety::IntentState::Dispatching;
    intent.updated_at_ms = clock.now_ms();
    safety_state
        .update_intent(intent.clone())
        .map_err(|error| error.to_string())?;
    revision = scope
        .save(
            persistence,
            revision,
            &safety_state,
            runtime.persisted_state(),
            clock.now_ms(),
        )
        .await?;
    persistence
        .authorize_exchange_mutation(scope, clock.now_ms())
        .await?;
    tracker.attempted_entry_cloid = Some(entry_cloid.0.clone());
    if let Some(rec) = &scope.audit {
        Order::entry(&intent).submitted(
            rec,
            clock.now_ms(),
            direction,
            quantity,
            limit_price,
            false,
        );
    }
    let entry_fill = match venue
        .execute_ioc(
            &symbol,
            direction,
            &quote,
            quantity,
            false,
            entry_cloid.clone(),
        )
        .await
    {
        Ok(fill) => fill,
        Err(error) => {
            if let Some(rec) = &scope.audit {
                Order::entry(&intent).failed(rec, clock.now_ms(), &error);
            }
            intent.mark_submission_unknown(clock.now_ms());
            let _ = safety_state.update_intent(intent);
            scope
                .save(
                    persistence,
                    revision,
                    &safety_state,
                    runtime.persisted_state(),
                    clock.now_ms(),
                )
                .await?;
            return Err(match error {
                WriteError::Refused(cause) => format!("entry submission refused: {cause}"),
                WriteError::Unknown(cause) => format!("entry submission ambiguous: {cause}"),
            });
        }
    };
    let entry_totals = resolve_fill(
        venue,
        entry_cloid.clone(),
        Timestamp(quote_ts as u64),
        Some(&entry_fill),
    )
    .await
    .inspect_err(|error| {
        if let Some(rec) = &scope.audit {
            Order::entry(&intent).outcome(
                rec,
                clock.now_ms(),
                ::audit::OrderOutcomeKind::Ambiguous,
                Some(error),
            );
            rec.failure("resolve_entry_fill", error);
        }
    })
    .map_err(|error| format!("entry fill reconciliation failed: {error}"))?;
    let mut state = LiveState {
        runtime,
        safety: safety_state,
        revision,
        verified_mark: None,
    };
    let position = record_exchange_open(
        &mut state,
        scope,
        &intent.intent_id,
        &entry_totals,
        clock.now_ms(),
    )?;
    tracker.entry_confirmed = true;
    tracker.entry_quantity = entry_totals.quantity;
    tracker.entry_price = entry_totals.price;
    state.save(persistence, scope, clock.now_ms()).await?;
    let protection = ProtectionEvidence::load(venue, &symbol, &state, &position).await?;
    tracker.protective_cloids = protection.ids();
    place_and_verify_protection(
        venue,
        persistence,
        clock,
        scope,
        &mut state,
        &position,
        &protection,
    )
    .await?;
    if release_verified_entry_reservation(
        venue,
        persistence,
        scope,
        &mut state,
        &position.trade_id,
        clock.now_ms(),
    )
    .await?
    {
        tracker.account_reservation_id = None;
    }

    let mut decision = None;
    let mut last_action = None;
    for _step in 0..MAX_RISK_STEPS {
        let Some(position) = state.position() else {
            break;
        };
        let outcome = review_exchange_open(
            venue,
            persistence,
            clock,
            scope,
            &mut state,
            &position,
            funding,
            review_slippage,
            tracker,
        )
        .await?;
        if matches!(
            outcome,
            PositionRiskDecision::Hold | PositionRiskDecision::Reconcile { .. }
        ) {
            decision = Some(outcome);
            break;
        }
        last_action = Some(outcome);
    }
    let current_position = state.position();
    let remaining_orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| format!("final order lookup failed: {error}"))?;
    let remaining_size = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| format!("final position lookup failed: {error}"))?;
    let residual_stop_covered = if remaining_size == Decimal::ZERO {
        true
    } else {
        let stop_order = remaining_orders
            .iter()
            .find(|order| order.client_order_id == protection.stop);
        match (stop_order, &current_position) {
            (Some(order), Some(position)) => covers(
                order,
                &PositionProtection {
                    direction: position.direction,
                    quantity: position.quantity,
                    stop_trigger: protection.stop_trigger,
                    target_trigger: None,
                },
                protection.stop_trigger,
            ),
            _ => false,
        }
    };
    if remaining_size != Decimal::ZERO && !residual_stop_covered {
        return Err(format!(
            "residual stop coverage is unverified (remaining={remaining_size})"
        ));
    }
    let readiness = state.safety.readiness(
        clock.now_ms(),
        &RuntimeConfig {
            max_heartbeat_age_ms: 15_000,
            max_reconciliation_age_ms: 120_000,
        },
    );
    if remaining_size != Decimal::ZERO {
        // An open (verified protected) position correctly blocks *new*
        // entries with `position_or_scope_unverified`; qualification only
        // fails here if the runtime is otherwise unsafe (offline, lease lost,
        // stale reconciliation, unresolved action) or protection is not
        // verified.
        match readiness.reason() {
            Some("position_or_scope_unverified") => {}
            other => {
                return Err(format!("runtime not ready after risk path: {other:?}"));
            }
        }
    }
    Ok(QualificationReport {
        kind: venue.qualification_kind(),
        decision: last_action.or(decision),
        approved_budget: Some(approved_budget),
        entry_quantity: entry_totals.quantity,
        entry_price: entry_totals.price,
        risk_quantity: tracker.risk_confirmed_quantity,
        remaining_quantity: remaining_size,
        residual_stop_covered,
        protection_detail: state
            .safety
            .reconciliation
            .as_ref()
            .map(|record| record.snapshot.detail.clone())
            .unwrap_or_else(|| "protection_unverified".into()),
        scope_id,
    })
}

/// Cleanup restricted to identifiers and exposure verified to belong to this
/// run. Called only after a verified preflight. The caller must hold the
/// ownership lease through cleanup.
pub async fn cleanup_run(
    venue: &dyn QualificationVenue,
    persistence: &dyn QualificationPersistence,
    clock: &dyn Clock,
    scope: &QualificationScope<'_>,
    tracker: &mut RunTracker,
) -> Result<CleanupReport, String> {
    let symbol = venue.scoped_symbol(scope)?;
    if !tracker.preflight_verified {
        return Ok(CleanupReport::default());
    }
    if tracker.attempted_entry_cloid.is_none() && tracker.attempted_risk_cloids.is_empty() {
        if let Some(reservation) = tracker.account_reservation_id.as_deref() {
            let scope_id = scope.scope_id();
            persistence
                .release_entry(
                    &scope.account_guard_scope(&scope_id, venue.broker()),
                    reservation,
                    clock.now_ms(),
                )
                .await?;
            tracker.account_reservation_id = None;
        }
        return Ok(CleanupReport::default());
    }
    if scope.network != "testnet" {
        return Err("qualification cleanup requires testnet".into());
    }
    let scope_id = scope.scope_id();
    let now = clock.now_ms();
    persistence.authorize_exchange_mutation(scope, now).await?;
    venue.recover_pending().await.map_err(|e| e.to_string())?;
    let checkpoint = persistence
        .load_checkpoint(scope, now)
        .await?
        .ok_or("cleanup requires durable safety/lease state")?;
    if let Some(rec) = &scope.audit {
        rec.intents(&checkpoint.safety, None);
    }
    let seed = checkpoint.risk.seed_capital;
    let config = RiskConfig {
        market: scope.market.to_string(),
        max_daily_trades: 4,
        max_daily_loss: 0.05,
        max_drawdown_pct: 0.0,
        max_spread_bps: 0.0,
        max_atr_pct: 0.0,
        cooldown_candles: 2,
        fee_bps: 0.0,
        slippage_bps: 2.0,
        stop_gap_bps: risk_engine::DEFAULT_STOP_GAP_BPS,
        thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
        max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
        risk_per_trade: 0.001,
        leverage: 1.0,
        min_order_value_usd: 10.0,
        max_margin_utilization: 1.0,
        max_account_notional_usd: 0.0,
        paper_capital_usd: seed.as_f64(),
    };
    let mut state = LiveState {
        runtime: RiskRuntime::restore(
            scope.bot,
            scope.network,
            scope.market,
            Mode::Exchange,
            config,
            30_000,
            PerpetualRisk::CONTRACT.id,
            checkpoint.risk,
        )
        .map_err(|error| error.to_string())?,
        safety: checkpoint.safety,
        revision: checkpoint.revision,
        verified_mark: None,
    };
    let entry_cloid = tracker
        .attempted_entry_cloid
        .clone()
        .ok_or("cleanup entry order is missing")?;
    let entry = state
        .safety
        .intents
        .values()
        .find(|intent| intent.entry_client_order_id == entry_cloid)
        .ok_or("cleanup entry intent is missing")?
        .clone();
    recover_exchange_entry(venue, persistence, clock, scope, &mut state, &symbol).await?;

    let mut exposure = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| format!("cleanup position lookup failed: {error}"))?;
    if let Some(position) = state.position() {
        if entry.trade_id != position.trade_id
            || (!exposure.is_zero()
                && exposure.is_sign_negative() != signed_quantity(&position).is_sign_negative())
        {
            return Err("cleanup exposure does not match the run".into());
        }
        reconcile_exchange_exits(
            venue, clock, scope, &mut state, &symbol, &position, exposure,
        )
        .await?;
        state.save(persistence, scope, clock.now_ms()).await?;
    }
    let mut closed = Decimal::ZERO;
    if let Some(position) = state.position() {
        if exposure != signed_quantity(&position) {
            return Err("cleanup exposure does not match the run".into());
        }
        closed = emergency_close(
            venue,
            persistence,
            clock,
            scope,
            &mut state,
            &position,
            tracker,
        )
        .await?;
        tracker.cleanup_closed_quantity = closed;
        exposure = venue
            .position_size(&symbol)
            .await
            .inspect_err(|error| scope.failure("position_size", error))
            .map_err(|error| error.to_string())?;
    }
    if !exposure.is_zero() || state.position().is_some() || state.safety.has_unresolved_action() {
        return Err("cleanup exposure or accounting remains unresolved".into());
    }

    let orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| error.to_string())?;
    let mut owned: BTreeSet<_> = tracker.owned_cloids().into_iter().collect();
    owned.extend(protection_order_roles(&entry).into_keys());
    let cancel: Vec<_> = orders
        .iter()
        .filter(|order| owned.contains(&order.client_order_id.0))
        .map(|order| order.client_order_id.clone())
        .collect();
    let mut cancelled = Vec::new();
    if !cancel.is_empty() {
        persistence
            .authorize_exchange_mutation(scope, clock.now_ms())
            .await?;
        venue
            .cancel_by_client_order_ids(&symbol, &cancel)
            .await
            .inspect_err(|error| scope.failure("cancel_by_client_order_ids", error))
            .map_err(|error| format!("cleanup cancel run orders failed: {error}"))?;
        cancelled = cancel.into_iter().map(|id| id.0).collect();
    }
    let positions = venue
        .position_size(&symbol)
        .await
        .inspect_err(|error| scope.failure("position_size", error))
        .map_err(|error| error.to_string())?;
    let orders = venue
        .open_orders(&symbol)
        .await
        .inspect_err(|error| scope.failure("open_orders", error))
        .map_err(|error| error.to_string())?;
    let remaining_owned = orders
        .iter()
        .filter(|order| owned.contains(&order.client_order_id.0))
        .count();
    if !positions.is_zero() || remaining_owned != 0 {
        return Err(
            "cleanup could not verify flat exposure and removal of run-owned orders".into(),
        );
    }
    let now = clock.now_ms();
    let ids: Vec<_> = cancelled.iter().map(ClientOrderId::new).collect();
    execution::record_cancellations(scope, &state.safety, &ids, now);
    let snapshot = classify_current(positions, None, &orders);
    state.observe(now, scope, snapshot)?;
    state.save(persistence, scope, now).await?;
    if release_verified_entry_reservation(
        venue,
        persistence,
        scope,
        &mut state,
        &entry.trade_id,
        now,
    )
    .await?
    {
        tracker.account_reservation_id = None;
    } else if let Some(reservation) = tracker.account_reservation_id.as_deref() {
        persistence
            .release_entry(
                &scope.account_guard_scope(&scope_id, venue.broker()),
                reservation,
                now,
            )
            .await?;
        tracker.account_reservation_id = None;
    }
    Ok(CleanupReport {
        performed: true,
        cancelled_cloids: cancelled,
        closed_quantity: closed,
        remaining_position: positions,
        remaining_owned_orders: remaining_owned,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expected_run_exposure_tracks_confirmed_fills_only() {
        let mut tracker = RunTracker::default();
        assert_eq!(tracker.expected_run_exposure(), Decimal::ZERO);
        tracker.entry_confirmed = true;
        tracker.entry_quantity = Decimal::from(2);
        tracker.risk_confirmed_quantity = Decimal::new(5, 1);
        assert_eq!(tracker.expected_run_exposure(), Decimal::new(15, 1));
    }
}
