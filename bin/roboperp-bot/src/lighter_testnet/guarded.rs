//! Fail-closed driver for the optional Lighter testnet runtime.
//!
//! Entries start disabled and require an explicit arm call plus a fresh
//! maintenance status. This wrapper never enables mainnet and never maps a
//! paused/not-ready state to an entry.
use crate::qualification::{
    maintain_exchange, run_exchange_entry, Clock, ExchangeEntry, QualificationPersistence,
    QualificationReport, QualificationScope, QualificationVenue, RunTracker,
};
use domain::model::{ClientOrderId, ProtectionOrderIds, Symbol};
use domain::Decimal;
use exchange_port::ExchangeError;
use lighter::{account::ReadToken, execution::ProtectionSupervision};
use risk_engine::{AccountRiskLimits, RiskConfig, RiskSignal};

use super::runtime::TestnetRuntime;

const MAX_STATUS_AGE_MS: i64 = 15_000;

pub struct GuardedTestnet<'a> {
    venue: &'a TestnetRuntime,
    persistence: &'a dyn QualificationPersistence,
    clock: &'a dyn Clock,
    scope: QualificationScope<'a>,
    config: RiskConfig,
    capital: Decimal,
    entries_armed: bool,
    last_status: Option<serde_json::Value>,
    last_maintain_ms: Option<i64>,
}

impl<'a> GuardedTestnet<'a> {
    pub fn new(
        venue: &'a TestnetRuntime,
        persistence: &'a dyn QualificationPersistence,
        clock: &'a dyn Clock,
        scope: QualificationScope<'a>,
        config: RiskConfig,
        capital: Decimal,
    ) -> Result<Self, String> {
        if scope.network != "testnet" || venue.broker() != "lighter" {
            return Err("guarded Lighter runtime requires a testnet Lighter scope".into());
        }
        let symbol = venue.scoped_symbol(&scope)?;
        if config.market != scope.market
            || config.market != symbol.market
            || capital <= Decimal::ZERO
        {
            return Err("guarded Lighter runtime configuration does not match scope".into());
        }
        Ok(Self {
            venue,
            persistence,
            clock,
            scope,
            config,
            capital,
            entries_armed: false,
            last_status: None,
            last_maintain_ms: None,
        })
    }

    pub fn scope(&self) -> &QualificationScope<'a> {
        &self.scope
    }
    pub fn symbol(&self) -> Result<Symbol, String> {
        self.venue.scoped_symbol(&self.scope)
    }
    pub fn entries_armed(&self) -> bool {
        self.entries_armed
    }
    /// Arm entry review. The next `maintain` must report ready before `enter`.
    pub fn arm_entries(&mut self) {
        self.entries_armed = true;
        self.last_status = None;
        self.last_maintain_ms = None;
    }
    pub fn disarm_entries(&mut self) {
        self.entries_armed = false;
        self.last_status = None;
        self.last_maintain_ms = None;
    }

    /// Reconcile exposure, replace/verify protection, post fills and publish
    /// the effective state. Runs paused unless the operator explicitly armed
    /// entries, and fails closed by disarming whenever readiness is lost.
    pub async fn maintain(&mut self) -> Result<serde_json::Value, String> {
        let result = maintain_exchange(
            self.venue,
            self.persistence,
            self.clock,
            &self.scope,
            &self.config,
            self.capital,
            !self.entries_armed,
        )
        .await;
        match result {
            Ok(status) => {
                let allowed = status
                    .get("entriesAllowed")
                    .and_then(serde_json::Value::as_bool)
                    == Some(true);
                if self.entries_armed && !allowed {
                    self.entries_armed = false;
                }
                self.last_maintain_ms = Some(self.clock.now_ms());
                self.last_status = Some(status.clone());
                Ok(status)
            }
            Err(error) => {
                self.disarm_entries();
                Err(error)
            }
        }
    }

    /// Submit one strategy signal through the shared guarded entry path. Only
    /// a fresh, ready maintenance status and an explicitly armed runtime can
    /// reach the venue.
    pub async fn enter(
        &mut self,
        signal: &RiskSignal,
        portfolio_limits: AccountRiskLimits,
    ) -> Result<QualificationReport, String> {
        if !self.entries_armed {
            return Err("guarded Lighter testnet entries are disabled".into());
        }
        let now = self.clock.now_ms();
        let status = self
            .last_status
            .as_ref()
            .ok_or("guarded Lighter testnet runtime requires maintenance before entry")?;
        let maintained_at = self
            .last_maintain_ms
            .ok_or("guarded Lighter testnet runtime maintenance time missing")?;
        if maintained_at > now || now.saturating_sub(maintained_at) > MAX_STATUS_AGE_MS {
            return Err("guarded Lighter testnet maintenance status is stale".into());
        }
        if status
            .get("entriesAllowed")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
        {
            return Err("guarded Lighter testnet runtime is not ready for entries".into());
        }
        // A submission attempt consumes the status; reconcile before another.
        self.last_status = None;
        self.last_maintain_ms = None;
        let mut tracker = RunTracker::default();
        let entry = ExchangeEntry {
            signal,
            config: &self.config,
            capital: self.capital,
            portfolio_limits,
            entries_paused: false,
            operator_paused: None,
        };
        run_exchange_entry(
            self.venue,
            self.persistence,
            self.clock,
            &self.scope,
            &mut tracker,
            &entry,
        )
        .await
    }

    pub async fn supervise_protection(
        &self,
        pair: &ProtectionOrderIds,
        quantity: Decimal,
        token: ReadToken,
        max_restarts: u32,
    ) -> Result<ProtectionSupervision, ExchangeError> {
        self.venue
            .supervise_protection(pair, quantity, token, max_restarts)
            .await
    }

    /// Recover the confirmed protective pair from the durable checkpoint,
    /// then supervise it with a fresh feed and bounded restarts. A restart
    /// reconstructs the same pair instead of opening a new reservation.
    pub async fn supervise_checkpoint_protection(
        &self,
        token: ReadToken,
        max_restarts: u32,
    ) -> Result<Option<ProtectionSupervision>, String> {
        let now = self.clock.now_ms();
        let Some(checkpoint) = self.persistence.load_checkpoint(&self.scope, now).await? else {
            return Ok(None);
        };
        let Some(position) = checkpoint
            .risk
            .events
            .last()
            .and_then(|event| event.position.as_ref())
        else {
            return Ok(None);
        };
        let entry = checkpoint
            .safety
            .intents
            .values()
            .find(|entry| entry.trade_id == position.trade_id)
            .ok_or("confirmed Lighter position has no durable protection identity")?;
        let pair = ProtectionOrderIds {
            stop: ClientOrderId::new(entry.stop_client_order_id.clone()),
            target: entry
                .target_client_order_id
                .as_ref()
                .map(ClientOrderId::new),
        };
        self.venue
            .supervise_protection(&pair, position.quantity, token, max_restarts)
            .await
            .map(Some)
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::account_guard::AccountGuardRequest;
    use crate::qualification::QualificationCheckpoint;
    use crate::risk_runtime::FundingForecast;
    use async_trait::async_trait;
    use domain::model::{MarketQuote, Symbol, Timestamp};
    use domain::Decimal;
    use lighter::account::ReadToken;
    use lighter::signing::TestnetSigner;
    use lighter::Network;
    use secrecy::SecretString;
    use std::sync::Mutex;

    struct Unavailable;
    #[async_trait]
    impl super::super::runtime::RiskInputs for Unavailable {
        async fn net_transfers_between(
            &self,
            _: u64,
            _: i64,
            _: i64,
        ) -> Result<Decimal, ExchangeError> {
            Err(ExchangeError::InvalidOrder {
                message: "missing transfers".into(),
            })
        }
        async fn funding_forecast(
            &self,
            _: &Symbol,
            _: &MarketQuote,
            _: i64,
            _: i64,
        ) -> Result<FundingForecast, ExchangeError> {
            Err(ExchangeError::InvalidOrder {
                message: "missing forecast".into(),
            })
        }
    }

    struct ClockNow;
    impl Clock for ClockNow {
        fn now_ms(&self) -> i64 {
            chrono::Utc::now().timestamp_millis()
        }
    }

    struct NoPersistence(Mutex<Option<QualificationCheckpoint>>);
    #[async_trait]
    impl QualificationPersistence for NoPersistence {
        async fn reserve_entry(
            &self,
            _: &dyn QualificationVenue,
            _: &AccountGuardRequest<'_>,
        ) -> Result<risk_engine::PortfolioDecision, String> {
            Err("unexpected venue call".into())
        }
        async fn release_entry(
            &self,
            _: &crate::account_guard::AccountGuardScope<'_>,
            _: &str,
            _: i64,
        ) -> Result<(), String> {
            Err("unexpected venue call".into())
        }
        async fn authorize_exchange_mutation(
            &self,
            _: &QualificationScope<'_>,
            _: i64,
        ) -> Result<(), String> {
            Err("unexpected venue call".into())
        }
        async fn load_checkpoint(
            &self,
            _: &QualificationScope<'_>,
            _: i64,
        ) -> Result<Option<QualificationCheckpoint>, String> {
            Ok(self.0.lock().unwrap().clone())
        }
        async fn save_checkpoint(
            &self,
            _: &QualificationScope<'_>,
            _: u64,
            _: &safety::RuntimeState,
            _: &crate::risk_runtime::PersistedRiskState,
            _: i64,
        ) -> Result<u64, String> {
            Err("unexpected checkpoint write".into())
        }
    }

    fn risk_config(market: &str) -> RiskConfig {
        RiskConfig {
            market: market.into(),
            max_daily_trades: 4,
            max_daily_loss: 0.02,
            max_drawdown_pct: 0.0,
            max_spread_bps: 0.0,
            max_atr_pct: 0.0,
            cooldown_candles: 2,
            fee_bps: 4.5,
            slippage_bps: 2.0,
            stop_gap_bps: risk_engine::DEFAULT_STOP_GAP_BPS,
            thin_book_bps: risk_engine::DEFAULT_THIN_BOOK_BPS,
            max_clock_skew_ms: risk_engine::DEFAULT_MAX_CLOCK_SKEW_MS,
            risk_per_trade: 0.01,
            leverage: 1.0,
            min_order_value_usd: 10.0,
            max_margin_utilization: 1.0,
            max_account_notional_usd: 0.0,
            paper_capital_usd: 1000.0,
        }
    }

    fn signal() -> RiskSignal {
        let now = chrono::Utc::now().timestamp_millis();
        RiskSignal {
            id: format!("BTC:{now}:LONG"),
            market: "BTC".into(),
            direction: risk_engine::Direction::Long,
            candle_open_time: now - 900_000,
            candle_close_time: now,
            entry_interval_ms: 900_000,
            atr: None,
            stop_loss: risk_engine::StopLoss::Price(90.0),
            take_profit: None,
        }
    }

    #[tokio::test]
    async fn guarded_runtime_stays_paused_until_armed_and_never_accepts_mainnet() {
        let path = std::env::temp_dir().join(format!(
            "lighter-guarded-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_micros()
        ));
        let market=Network::Testnet.decode_catalog(br#"{"code":200,"order_book_details":[
          {"market_id":1,"symbol":"BTC","market_type":"perp","status":"active","is_frozen":false,
          "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
          "min_initial_margin_fraction":500,"supported_size_decimals":3,"supported_price_decimals":2,
          "min_base_amount":"0.001","min_quote_amount":"10"}]}"#).unwrap().pop().unwrap();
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
        let client = TestnetRuntime::new(
            lighter::execution::TestnetExecution::new(
                market,
                signer,
                SecretString::new(String::new()),
                token,
                Box::new(journal),
                2,
                180_000,
            )
            .unwrap(),
            Box::new(Unavailable),
        );
        let persistence = NoPersistence(Mutex::new(None));
        let clock = ClockNow;
        let scope = QualificationScope {
            audit: None,
            bot: "lighter-guard",
            account: "100001",
            network: "testnet",
            market: "BTC-PERP",
            owner: "operator",
            epoch: 1,
        };
        let guard = GuardedTestnet::new(
            &client,
            &persistence,
            &clock,
            scope.clone(),
            risk_config("BTC-PERP"),
            Decimal::from(1000),
        )
        .unwrap();
        assert!(!guard.entries_armed());
        assert_eq!(guard.symbol().unwrap().market, "BTC-PERP");
        assert!(GuardedTestnet::new(
            &client,
            &persistence,
            &clock,
            QualificationScope {
                network: "mainnet",
                ..scope.clone()
            },
            risk_config("BTC-PERP"),
            Decimal::from(1000),
        )
        .is_err());
        assert!(GuardedTestnet::new(
            &client,
            &persistence,
            &clock,
            scope.clone(),
            risk_config("ETH-PERP"),
            Decimal::from(1000),
        )
        .is_err());
        assert!(GuardedTestnet::new(
            &client,
            &persistence,
            &clock,
            scope.clone(),
            risk_config("BTC-PERP"),
            Decimal::ZERO,
        )
        .is_err());
        drop(scope);
        let mut guard = GuardedTestnet::new(
            &client,
            &persistence,
            &clock,
            QualificationScope {
                audit: None,
                bot: "lighter-guard",
                account: "100001",
                network: "testnet",
                market: "BTC-PERP",
                owner: "operator",
                epoch: 1,
            },
            risk_config("BTC-PERP"),
            Decimal::from(1000),
        )
        .unwrap();
        let limits = AccountRiskLimits {
            max_notional_usd: 1000.0,
            max_margin_utilization: 1.0,
            max_open_positions: 1,
            max_daily_loss_pct: 0.05,
        };
        assert!(guard.enter(&signal(), limits).await.is_err());
        guard.arm_entries();
        assert!(guard.entries_armed());
        assert!(guard.enter(&signal(), limits).await.is_err());
        assert!(guard.maintain().await.is_err());
        assert!(!guard.entries_armed());
        guard.arm_entries();
        guard.disarm_entries();
        assert!(!guard.entries_armed());
        drop(guard);
        drop(client);
        std::fs::remove_file(path).unwrap();
    }
}
