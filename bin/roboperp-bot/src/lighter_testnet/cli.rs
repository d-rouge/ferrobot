//! Explicit testnet-only CLI. A signal can be consumed once per invocation.
use std::{env, io::Write};

use crate::lighter_testnet::{GuardedTestnet, RiskInputs, TestnetJournal, TestnetRuntime};
use crate::qualification::{Clock, QualificationScope, LEASE_TTL_MS};
use crate::risk_runtime::FundingForecast;
use async_trait::async_trait;
use domain::model::{MarketQuote, Symbol, Timestamp};
use domain::Decimal;
use exchange_port::ExchangeError;
use lighter::{account::ReadToken, execution::TestnetExecution, Network, Perpetual};
use risk_engine::{AccountRiskLimits, RiskConfig, RiskSignal};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use telemetry::MongoStore;

struct SystemClock;
impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GuardConfig {
    bot_name: String,
    market: String,
    capital: Decimal,
    risk: RiskConfig,
    portfolio_limits: Option<AccountRiskLimits>,
}

fn required(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("{name} is required"))
}

fn single_line(name: &str) -> Result<SecretString, String> {
    let value = required(name)?;
    if value.trim().is_empty() || value.contains(['\r', '\n']) {
        return Err(format!("{name} must be a single nonempty line"));
    }
    Ok(SecretString::new(value))
}

struct Inputs {
    market: Perpetual,
    account: u64,
    token: ReadToken,
    forecast_path: Option<String>,
}

#[async_trait]
impl RiskInputs for Inputs {
    async fn net_transfers_between(
        &self,
        account: u64,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Decimal, ExchangeError> {
        if account != self.account {
            return Err(ExchangeError::InvalidOrder {
                message: "wrong Lighter transfer account".into(),
            });
        }
        let start = u64::try_from(start_ms).map_err(|_| ExchangeError::InvalidOrder {
            message: "invalid transfer start".into(),
        })?;
        let end = u64::try_from(end_ms).map_err(|_| ExchangeError::InvalidOrder {
            message: "invalid transfer end".into(),
        })?;
        self.market
            .account_feed(self.account, self.token.clone())
            .net_transfers_between(Timestamp(start), Timestamp(end))
            .await
    }

    async fn funding_forecast(
        &self,
        symbol: &Symbol,
        _quote: &MarketQuote,
        quoted_at: i64,
        now: i64,
    ) -> Result<FundingForecast, ExchangeError> {
        let bytes = self
            .forecast_path
            .as_ref()
            .and_then(|path| std::fs::read(path).ok())
            .ok_or_else(invalid_forecast)?;
        forecast(&bytes, symbol, quoted_at, now)
    }
}

fn invalid_forecast() -> ExchangeError {
    ExchangeError::InvalidOrder {
        message: "missing, stale or invalid Lighter testnet funding forecast".into(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    network: String,
    market: String,
    mark_price: Decimal,
    funding_rate: Decimal,
    observed_at_ms: i64,
    next_settlement_ms: i64,
}

fn forecast(
    bytes: &[u8],
    symbol: &Symbol,
    quoted_at: i64,
    now: i64,
) -> Result<FundingForecast, ExchangeError> {
    let obs: Observation = serde_json::from_slice(bytes).map_err(|_| invalid_forecast())?;
    if obs.network != "testnet"
        || obs.network != symbol.network
        || obs.market != symbol.market
        || symbol.product != "perp"
        || obs.mark_price <= Decimal::ZERO
        || obs.observed_at_ms < 0
        || obs.observed_at_ms > now
        || now.saturating_sub(obs.observed_at_ms) > 30_000
        || obs.next_settlement_ms <= now.max(quoted_at)
        || crate::qualification::next_utc_funding_hour(obs.observed_at_ms).ok()
            != Some(obs.next_settlement_ms)
    {
        return Err(invalid_forecast());
    }
    Ok(FundingForecast {
        mark_price: obs.mark_price,
        funding_rate: obs.funding_rate,
        // RiskRuntime binds this to the actual signal or open position.
        direction: risk_engine::Direction::Long,
        observed_at_ms: obs.observed_at_ms,
        next_settlement_ms: obs.next_settlement_ms,
    })
}

type ResultBox<T> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, PartialEq)]
enum Action {
    Once,
    Monitor,
    Enter(String),
}

fn parse(args: &[String]) -> ResultBox<Action> {
    let mut args = args.iter().skip(1);
    let mut mode = false;
    let mut provider = false;
    let mut testnet = false;
    let mut arm = false;
    let mut signal = None;
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--mode" if !mode && args.next().is_some_and(|v| v == "exchange") => mode = true,
            "--provider" if !provider && args.next().is_some_and(|v| v == "lighter") => {
                provider = true
            }
            "--testnet" if !testnet => testnet = true,
            "--arm" if !arm => arm = true,
            "--signal" if signal.is_none() => {
                signal = Some(
                    args.next()
                        .filter(|v| !v.is_empty() && !v.starts_with('-'))
                        .ok_or("missing signal path")?
                        .clone(),
                );
            }
            _ => return Err("unsupported or duplicate Lighter testnet option".into()),
        }
    }
    match (mode && provider && testnet, arm, signal) {
        (true, false, None) => Ok(Action::Monitor),
        (true, true, Some(path)) => Ok(Action::Enter(path)),
        _ => Err(
            "expected --mode exchange --provider lighter --testnet [--arm --signal FILE]".into(),
        ),
    }
}

async fn session(action: Action) -> ResultBox<()> {
    for (name, expected) in [("BROKER", "lighter"), ("LIGHTER_NETWORK", "testnet")] {
        if env::var_os(name).is_some_and(|value| value != expected) {
            return Err(format!("{name} does not match Lighter testnet").into());
        }
    }
    let config_path = required("ROBOPER_LIGHTER_CONFIG")?;
    let config: GuardConfig = serde_json::from_str(&std::fs::read_to_string(config_path)?)?;
    if env::var_os("BOT_ID").is_some_and(|value| value != config.bot_name.as_str())
        || config.bot_name.trim().is_empty()
        || config.capital <= Decimal::ZERO
        || config.market != config.risk.market
    {
        return Err("invalid Lighter guard scope or capital".into());
    }
    let forecast_path = env::var("ROBOPER_LIGHTER_FORECAST").ok();
    let entry = if let Action::Enter(path) = &action {
        let signal: RiskSignal = serde_json::from_slice(&std::fs::read(path)?)?;
        if signal.market != config.market || signal.id.trim().is_empty() || forecast_path.is_none()
        {
            return Err("entry requires a matching signal and ROBOPER_LIGHTER_FORECAST".into());
        }
        Some((
            signal,
            config
                .portfolio_limits
                .ok_or("entry requires portfolio_limits")?,
        ))
    } else {
        None
    };
    let account_text = required("ROBOPER_LIGHTER_ACCOUNT")?;
    let account_index: u64 = account_text.parse()?;
    if account_index.to_string() != account_text {
        return Err("ROBOPER_LIGHTER_ACCOUNT must be canonical".into());
    }
    let api_key_index: u8 = required("ROBOPER_LIGHTER_API_KEY_INDEX")?.parse()?;
    let public_key = required("ROBOPER_LIGHTER_PUBLIC_KEY")?;
    let private_key = single_line("ROBOPER_LIGHTER_PRIVATE_KEY")?;
    let token = ReadToken::new(
        single_line("ROBOPER_LIGHTER_READ_TOKEN")?,
        Timestamp(required("ROBOPER_LIGHTER_READ_TOKEN_EXPIRES_AT_MS")?.parse()?),
    )?;
    let journal_path = required("ROBOPER_LIGHTER_JOURNAL")?;
    let slippage_bps: u16 = env::var("ROBOPER_LIGHTER_SLIPPAGE_BPS")
        .unwrap_or_else(|_| "10".into())
        .parse()?;
    let protection_lifetime_ms: u64 = env::var("ROBOPER_LIGHTER_PROTECTION_LIFETIME_MS")
        .unwrap_or_else(|_| "1800000".into())
        .parse()?;

    let market = Network::Testnet
        .markets()
        .await?
        .into_iter()
        .find(|market| market.pair.symbol.market == config.market)
        .ok_or("unknown Lighter testnet perpetual")?;
    crate::exchange_policy::validate_execution_costs(
        &config.risk,
        f64::from(slippage_bps),
        market.fees,
    )?;
    let input_market = market.clone();
    let signer = lighter::signing::TestnetSigner::new(account_index, api_key_index, &public_key)?;
    let journal = TestnetJournal::open(std::path::Path::new(&journal_path))?;
    let client = TestnetExecution::new(
        market,
        signer,
        private_key,
        token.clone(),
        Box::new(journal),
        slippage_bps,
        protection_lifetime_ms,
    )?;
    let runtime = TestnetRuntime::new(
        client,
        Box::new(Inputs {
            market: input_market,
            account: account_index,
            token,
            forecast_path,
        }),
    );
    let uri = single_line("MONGODB_URI")?;
    let store = MongoStore::connect(uri.expose_secret())
        .await
        .map_err(|_| "MongoDB connection failed")?;
    store.install_account_reservation_ttl().await?;
    let owner = format!(
        "lighter-guard-{}-{}",
        std::process::id(),
        SystemClock.now_ms()
    );
    let account = account_index.to_string();
    let scope = QualificationScope {
        audit: None,
        bot: &config.bot_name,
        account: &account,
        network: "testnet",
        market: &config.market,
        owner: &owner,
        epoch: 0,
    };
    let lease_id = scope.scope_id();
    let acquired = store
        .acquire_lease(
            &lease_id,
            owner.as_str(),
            LEASE_TTL_MS,
            SystemClock.now_ms(),
        )
        .await?;
    let scope = QualificationScope {
        epoch: acquired.epoch,
        ..scope
    };
    let clock = SystemClock;
    let result: ResultBox<()> = async {
        let mut guard =
            GuardedTestnet::new(&runtime, &store, &clock, scope, config.risk, config.capital)?;
        let status = guard.maintain().await?;
        writeln!(std::io::stdout(), "{status}")?;
        if action == Action::Once {
            return Ok(());
        }
        if let Some((signal, limits)) = entry {
            guard.arm_entries();
            guard.maintain().await?;
            let result = guard.enter(&signal, limits).await;
            guard.disarm_entries();
            // Always reconcile after an attempt, including an ambiguous delivery.
            let status = guard.maintain().await;
            let status =
                status.map_err(|error| format!("post-entry reconciliation failed: {error}"))?;
            writeln!(std::io::stdout(), "{status}")?;
            let report = result?;
            writeln!(
                std::io::stdout(),
                "entry_qty={} remaining={} residual_stop_covered={}",
                report.entry_quantity,
                report.remaining_quantity,
                report.residual_stop_covered
            )?;
        }
        loop {
            tokio::select! {
                stopped = tokio::signal::ctrl_c() => { stopped?; return Ok(()); }
                _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
            }
            let status = guard.maintain().await?;
            writeln!(std::io::stdout(), "{status}")?;
        }
    }
    .await;
    let released = store
        .release_lease(&lease_id, &owner, acquired.epoch, SystemClock.now_ms())
        .await;
    result?;
    released?;
    Ok(())
}

fn execute(action: Action) -> ResultBox<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(session(action))
}

pub fn run(args: &[String]) -> ResultBox<()> {
    execute(parse(args)?)
}

pub fn maintain_once() -> ResultBox<()> {
    execute(Action::Once)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_explicit_testnet_signal_can_arm() {
        let options = |tail: &str| {
            let args = format!("bot --mode exchange --provider lighter --testnet {tail}");
            parse(
                &args
                    .split_whitespace()
                    .map(str::to_owned)
                    .collect::<Vec<_>>(),
            )
        };
        assert!(matches!(options(""), Ok(Action::Monitor)));
        assert!(
            matches!(options("--signal trade.json --arm"), Ok(Action::Enter(path)) if path == "trade.json")
        );
        for tail in [
            "--arm",
            "--signal trade.json",
            "--arm --signal",
            "--arm --signal --testnet",
            "--mainnet",
            "--network mainnet",
            "--mode exchange",
            "--testnet",
            "--arm --arm --signal trade.json",
            "--arm --signal a --signal b",
        ] {
            assert!(options(tail).is_err(), "{tail}");
        }
    }

    #[test]
    fn forecast_requires_fresh_matching_observation_for_next_hour() {
        let symbol = Symbol::new("BTC-PERP", "testnet", "perp");
        let at = 1_800_000_000_000;
        let next = crate::qualification::next_utc_funding_hour(at).unwrap();
        let data = json!({"market":"BTC-PERP","network":"testnet","mark_price":"100",
            "funding_rate":"-0.0002","observed_at_ms":at,"next_settlement_ms":next});
        let read = |value: &serde_json::Value, now| {
            forecast(value.to_string().as_bytes(), &symbol, at, now)
        };
        let valid = read(&data, at).unwrap();
        assert!(valid.funding_rate < Decimal::ZERO);
        assert!(read(&data, at - 1).is_err());
        assert!(read(&data, at + 30_001).is_err());
        for (field, value) in [
            ("network", json!("mainnet")),
            ("market", json!("ETH-PERP")),
            ("mark_price", json!(0)),
            ("next_settlement_ms", json!(next + 1)),
            ("funding_rate", json!(null)),
        ] {
            let mut bad = data.clone();
            bad[field] = value;
            assert!(read(&bad, at).is_err());
        }
        let mut expired = data;
        expired["observed_at_ms"] = json!(next - 1);
        assert!(read(&expired, next).is_err());
    }
}
