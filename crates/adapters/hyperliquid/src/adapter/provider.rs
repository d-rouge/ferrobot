use std::collections::{HashMap, HashSet};

use exchange_port::{Carry, ConnectionDetails, Fees, Market, Mode, Pair, PaperExecution, Provider};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

use super::*;
use crate::transport::lock;
use std::time::Instant;

const CARRY_AGE: Duration = Duration::from_secs(60);
const INTERVAL_AGE: Duration = Duration::from_secs(3_600);

#[derive(Clone, Copy)]
pub(super) struct RecentCarry {
    carry: Carry,
    read: Instant,
    interval_read: Instant,
}
use domain::model::LinkState;

pub(super) struct Spot {
    pub(super) pair: Pair,
    pub(super) coin: String,
    pub(super) spec: MarketSpec,
}

#[derive(Deserialize)]
struct Token {
    index: usize,
    name: String,
    #[serde(rename = "szDecimals")]
    precision: u8,
}

#[derive(Deserialize)]
struct Listing {
    index: usize,
    name: String,
    tokens: [usize; 2],
    #[serde(default, rename = "isDelisted")]
    delisted: bool,
}

#[derive(Deserialize)]
struct SpotMeta {
    tokens: Vec<Token>,
    universe: Vec<Listing>,
}

#[derive(Deserialize)]
pub(crate) struct PerpMeta {
    universe: Vec<Perp>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Perp {
    name: String,
    max_leverage: u64,
    sz_decimals: i64,
    #[serde(default)]
    is_delisted: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Rates {
    user_add_rate: Decimal,
    pub(crate) user_cross_rate: Decimal,
    user_spot_add_rate: Decimal,
    user_spot_cross_rate: Decimal,
}

impl PerpMeta {
    fn validate(&self) -> Result<(), ExchangeError> {
        let mut names = HashSet::new();
        for row in self.universe.iter().filter(|row| !row.is_delisted) {
            if row.name.is_empty()
                || !names.insert(&row.name)
                || row.max_leverage == 0
                || !(0..=6).contains(&row.sz_decimals)
            {
                return Err(protocol("invalid perpetual metadata"));
            }
        }
        Ok(())
    }
}

/// Name and maximum leverage of every perpetual that is not delisted.
pub(crate) fn active_perps(meta: PerpMeta) -> Result<Vec<(String, u64)>, ExchangeError> {
    meta.validate()?;
    let active = meta.universe.into_iter().filter(|row| !row.is_delisted);
    Ok(active.map(|row| (row.name, row.max_leverage)).collect())
}

fn protocol(message: &str) -> ExchangeError {
    ExchangeError::Protocol {
        message: message.into(),
    }
}

fn validate_funding_interval_hours(hours: u32) -> Result<u32, ExchangeError> {
    if !(1..=24).contains(&hours) {
        return Err(protocol("implausible funding interval"));
    }
    Ok(hours)
}

/// Read the Hyperliquid funding interval for `market` from a
/// `predictedFundings` reply shaped `[[coin, [[venue, {..}], ..]], ..]`.
/// Only the `HlPerp` venue applies; other venues (Binance, Bybit) settle on
/// their own schedules.
fn parse_funding_interval_hours(payload: &Value, market: &str) -> Result<u32, ExchangeError> {
    let coins = payload
        .as_array()
        .ok_or_else(|| protocol("malformed predicted funding response"))?;
    let mut found: Option<u32> = None;
    for entry in coins {
        let Some([coin, venues]) = entry.as_array().map(Vec::as_slice) else {
            continue;
        };
        if coin.as_str() != Some(market) {
            continue;
        }
        let venues = venues
            .as_array()
            .ok_or_else(|| protocol("malformed predicted funding venues"))?;
        for venue in venues {
            let Some([name, data]) = venue.as_array().map(Vec::as_slice) else {
                continue;
            };
            if name.as_str() != Some("HlPerp") {
                continue;
            }
            let hours = data
                .get("fundingIntervalHours")
                .and_then(Value::as_u64)
                .and_then(|hours| u32::try_from(hours).ok())
                .ok_or_else(|| protocol("invalid funding interval"))?;
            let hours = validate_funding_interval_hours(hours)?;
            if found.is_some_and(|previous| previous != hours) {
                return Err(protocol("conflicting funding intervals"));
            }
            found = Some(hours);
        }
    }
    found.ok_or_else(|| protocol("missing funding interval"))
}

fn catalog(meta: SpotMeta, network: &str) -> Result<Vec<Spot>, ExchangeError> {
    let mut tokens = HashMap::new();
    for token in meta.tokens {
        if token.name.is_empty() || tokens.insert(token.index, token).is_some() {
            return Err(protocol("invalid or duplicate spot token"));
        }
    }
    let mut assets = HashSet::new();
    let mut names = HashSet::new();
    let mut pairs = HashSet::new();
    let mut result = Vec::new();
    for listing in meta.universe.into_iter().filter(|row| !row.delisted) {
        let [base, quote] = listing.tokens;
        let base = tokens
            .get(&base)
            .ok_or_else(|| protocol("unknown spot base"))?;
        let quote = tokens
            .get(&quote)
            .ok_or_else(|| protocol("unknown spot quote"))?;
        let name = format!("{}/{}", base.name, quote.name);
        if base.precision > 8
            || base.index == quote.index
            || listing.name.is_empty()
            || !assets.insert(listing.index)
            || !names.insert(listing.name.clone())
            || !pairs.insert(name.clone())
        {
            return Err(protocol("invalid or ambiguous spot listing"));
        }
        result.push(Spot {
            coin: listing.name,
            pair: Pair {
                symbol: Symbol::new(name, network, "spot"),
                base: base.name.clone(),
                quote: quote.name.clone(),
                max_leverage: 1,
                native_protection: false,
            },
            spec: MarketSpec {
                asset: 10_000usize
                    .checked_add(listing.index)
                    .ok_or_else(|| overflow("spot index"))?,
                sz_decimals: base.precision,
                max_leverage: 1,
                tick_size: Decimal::new(1, u32::from(8 - base.precision)),
                step_size: step_size_for(base.precision),
                table: PriceTick::for_spot(i64::from(base.precision)),
            },
        });
    }
    Ok(result)
}

impl HyperliquidAdapter {
    /// No private key is accepted. Only the simulator is exposed as execution client.
    pub async fn paper(
        account: &str,
        chain: Chain,
        symbol: &Symbol,
        simulator: Box<dyn PaperExecution>,
        endpoints: Endpoints,
        config: ConnectionConfig,
    ) -> Result<impl Provider, ExchangeError> {
        let connection = HyperliquidConnection::connect(
            chain,
            parse_address(account, "account")?,
            None,
            endpoints,
            config,
        )?;
        let mut adapter = Self::from_connection(connection, String::new(), Some(simulator));
        adapter.select(symbol).await?;
        let spec = adapter.resolve_market().await?;
        let paper = adapter.execution().get_instrument_info(symbol).await?;
        if paper.size_decimals != spec.sz_decimals
            || paper.max_leverage > Decimal::from(spec.max_leverage)
            || paper.max_leverage < Decimal::ONE
            || !paper.max_leverage.fract().is_zero()
        {
            return Err(invalid(
                "paper precision or leverage conflicts with venue metadata",
            ));
        }
        Ok(adapter)
    }

    fn network(&self) -> &'static str {
        if self.connection.chain().is_mainnet() {
            "mainnet"
        } else {
            "testnet"
        }
    }

    async fn read<T: DeserializeOwned>(&self, request: Value) -> Result<T, ExchangeError> {
        let value = self
            .connection
            .info(request)
            .await
            .map_err(TransportError::into_exchange_error)?;
        serde_json::from_value(value).map_err(|_| protocol("malformed Hyperliquid info response"))
    }

    pub(super) async fn spots(&self) -> Result<Vec<Spot>, ExchangeError> {
        catalog(self.read(json!({"type":"spotMeta"})).await?, self.network())
    }

    async fn perp_meta(&self) -> Result<PerpMeta, ExchangeError> {
        let meta: PerpMeta = self.read(json!({"type":"meta"})).await?;
        meta.validate()?;
        Ok(meta)
    }

    pub(super) async fn perp_spec(&self, coin: &str) -> Result<MarketSpec, ExchangeError> {
        let meta = self.perp_meta().await?;
        let (asset, row) = meta
            .universe
            .iter()
            .enumerate()
            .find(|(_, row)| row.name == coin && !row.is_delisted)
            .ok_or_else(|| invalid("unavailable perpetual"))?;
        let sz_decimals = validate_sz_decimals(row.sz_decimals, coin)?;
        Ok(MarketSpec {
            asset,
            sz_decimals,
            max_leverage: row.max_leverage,
            tick_size: tick_size_for(sz_decimals),
            step_size: step_size_for(sz_decimals),
            table: PriceTick::for_perp(row.sz_decimals),
        })
    }

    async fn funding_interval_hours(&self) -> Result<u32, ExchangeError> {
        let payload = self
            .connection
            .info(json!({"type":"predictedFundings"}))
            .await
            .map_err(TransportError::into_exchange_error)?;
        parse_funding_interval_hours(&payload, &self.market)
    }

    /// The carry as of at most a minute ago. The rate of the running hour moves
    /// slowly, and its interval practically never changes: that is read once an
    /// hour, from a reply with every market of every venue.
    pub async fn recent_carry(&self) -> Result<Carry, ExchangeError> {
        let known = *lock(&self.recent_carry);
        if let Some(known) = known.filter(|known| known.read.elapsed() < CARRY_AGE) {
            return Ok(known.carry);
        }
        let interval = known.filter(|known| known.interval_read.elapsed() < INTERVAL_AGE);
        let hours = interval.and_then(|known| match known.carry {
            Carry::Funding {
                interval_seconds, ..
            } => u32::try_from(interval_seconds / 3_600).ok(),
            _ => None,
        });
        let carry = self.read_carry(hours).await?;
        let read = Instant::now();
        *lock(&self.recent_carry) = Some(RecentCarry {
            carry,
            read,
            interval_read: interval.map_or(read, |known| known.interval_read),
        });
        Ok(carry)
    }

    async fn read_carry(&self, known_interval_hours: Option<u32>) -> Result<Carry, ExchangeError> {
        if self.spot.is_some() {
            return Ok(Carry::None);
        }
        let (meta, contexts): (PerpMeta, Vec<Value>) =
            self.read(json!({"type":"metaAndAssetCtxs"})).await?;
        if meta.universe.len() != contexts.len() {
            return Err(protocol("funding contexts do not match the universe"));
        }
        let index = meta
            .universe
            .iter()
            .position(|row| row.name == self.market && !row.is_delisted)
            .ok_or_else(|| invalid("no funding market"))?;
        let context = contexts
            .get(index)
            .ok_or_else(|| protocol("missing funding context"))?;
        let rate: Decimal = context
            .get("funding")
            .and_then(Value::as_str)
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| protocol("missing or invalid funding rate"))?;
        // Hyperliquid clamps funding well below this bound; a larger value is
        // a malformed or hostile response, not a tradable rate.
        if rate.abs() > Decimal::new(5, 2) {
            return Err(protocol("implausible funding rate"));
        }
        let interval_hours = match context.get("fundingIntervalHours") {
            Some(value) => validate_funding_interval_hours(
                value
                    .as_u64()
                    .and_then(|hours| u32::try_from(hours).ok())
                    .ok_or_else(|| protocol("invalid funding interval"))?,
            )?,
            None => match known_interval_hours {
                Some(hours) => hours,
                None => self.funding_interval_hours().await?,
            },
        };
        Ok(Carry::Funding {
            rate,
            interval_seconds: u64::from(interval_hours)
                .checked_mul(3_600)
                .ok_or_else(|| protocol("funding interval overflow"))?,
        })
    }

    pub(super) async fn spot_available(&self, coin: &str) -> Result<Decimal, ExchangeError> {
        let balances = self
            .connection
            .user_balances(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        match balances.iter().find(|balance| balance.coin == coin) {
            None => Ok(Decimal::ZERO),
            Some(balance) => balance
                .total
                .checked_sub(balance.hold)
                .filter(|available| *available >= Decimal::ZERO && balance.hold >= Decimal::ZERO)
                .ok_or_else(|| protocol("invalid spot balance")),
        }
    }
}

#[async_trait]
impl Provider for HyperliquidAdapter {
    fn details(&self) -> ConnectionDetails {
        let health = self.connection.health();
        ConnectionDetails {
            provider: self.broker_name(),
            symbol: self
                .spot
                .as_ref()
                .map(|s| s.pair.symbol.clone())
                .unwrap_or_else(|| {
                    Symbol::new(format!("{}-PERP", self.market), self.network(), "perp")
                }),
            account: self.connection.account().to_string(),
            link: match health.state {
                ConnectionState::Connected => LinkState::Live,
                ConnectionState::Disconnected if health.connects == 0 => LinkState::Connecting,
                ConnectionState::Disconnected => LinkState::Degraded,
            },
            last_failure: health.last_error_class,
            reconnects: health.reconnects,
            http_fallbacks: health.http_fallbacks,
            mode: if self.paper.is_some() {
                Mode::Paper
            } else {
                Mode::Execution
            },
        }
    }

    fn execution(&self) -> &dyn ExecutionClient {
        match &self.paper {
            Some(paper) => paper.as_ref(),
            None => self,
        }
    }

    async fn pairs(&self, market: Market) -> Result<Vec<Pair>, ExchangeError> {
        if market == Market::Spot {
            return Ok(self
                .spots()
                .await?
                .into_iter()
                .map(|spot| spot.pair)
                .collect());
        }
        let meta = self.perp_meta().await?;
        Ok(meta
            .universe
            .into_iter()
            .filter(|row| !row.is_delisted)
            .map(|row| Pair {
                symbol: Symbol::new(format!("{}-PERP", row.name), self.network(), "perp"),
                base: row.name,
                quote: "USDC".into(),
                max_leverage: row.max_leverage,
                native_protection: true,
            })
            .collect())
    }

    async fn select(&mut self, symbol: &Symbol) -> Result<(), ExchangeError> {
        if self.connection.active_subscriptions() > 0 {
            return Err(invalid(
                "cannot change market while subscriptions are active",
            ));
        }
        if self
            .paper
            .as_ref()
            .is_some_and(|paper| paper.market() != symbol.market)
        {
            return Err(invalid("paper ledger is bound to another market"));
        }
        if symbol.network != self.network() {
            return Err(invalid("wrong symbol network"));
        }
        let (coin, spot, spec) = match symbol.product.as_str() {
            "spot" => {
                let spot = self
                    .spots()
                    .await?
                    .into_iter()
                    .find(|s| &s.pair.symbol == symbol)
                    .ok_or_else(|| invalid("unknown spot pair or network"))?;
                (spot.coin.clone(), Some(spot), None)
            }
            "perp" => {
                let coin = symbol
                    .market
                    .strip_suffix("-PERP")
                    .ok_or_else(|| invalid("expected BASE-PERP"))?;
                (coin.to_owned(), None, Some(self.perp_spec(coin).await?))
            }
            _ => return Err(invalid("unknown market type")),
        };
        self.market = coin;
        self.spot = spot;
        self.spec = OnceCell::new_with(spec);
        self.recent_carry = Mutex::default();
        Ok(())
    }

    async fn fees(&self) -> Result<Fees, ExchangeError> {
        let rates: Rates = self
            .read(json!({"type":"userFees","user":self.connection.account().to_string()}))
            .await?;
        Ok(if self.spot.is_some() {
            Fees {
                maker: rates.user_spot_add_rate,
                taker: rates.user_spot_cross_rate,
            }
        } else {
            Fees {
                maker: rates.user_add_rate,
                taker: rates.user_cross_rate,
            }
        })
    }

    async fn carry(&self) -> Result<Carry, ExchangeError> {
        self.read_carry(None).await
    }

    async fn quote(&self) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.top_of_book_quote(self.slippage_bps).await
    }

    async fn history(
        &self,
        timeframe: Timeframe,
        depth: usize,
        as_of: Timestamp,
    ) -> Result<Vec<Candle>, ExchangeError> {
        let local_now = now_ms();
        let max_future =
            local_now.saturating_add(u64::try_from(self.max_clock_skew_ms).unwrap_or(0));
        if !(1..=5000).contains(&depth) || as_of.0 > max_future {
            return Err(invalid(
                "history requires 1..=5000 closed bars and a timestamp within the clock-skew tolerance",
            ));
        }
        let (interval, step) = candle_interval(&timeframe)?;
        let symbol = self.details().symbol;
        let from = as_of
            .0
            .saturating_sub(step.saturating_mul(depth as u64 + 1));
        let mut bars = self
            .connection
            .candle_snapshot(&self.market, interval, from, as_of.0.saturating_sub(1))
            .await
            .map_err(TransportError::into_exchange_error)?;
        // The skew tolerance only admits `as_of`. A bar counts as closed only
        // once its close time has passed on the venue clock, estimated as the
        // local clock plus the measured venue lead, so a future `as_of` can
        // never turn a still-forming candle into a closed one.
        let closed_before = as_of
            .0
            .min(local_now.saturating_add(self.venue_clock_lead_ms()));
        bars.retain(|bar| bar.open_time >= from && bar.close_time < closed_before);
        bars.sort_by_key(|bar| bar.open_time);
        let observed = Timestamp(now_ms());
        let mut result: Vec<Candle> = Vec::with_capacity(depth);
        for bar in bars {
            validate_bar(&bar, &self.market, &timeframe, step)?;
            let mut candle = domain_candle(&symbol, &timeframe, bar);
            candle.observed_at = observed;
            if let Some(previous) = result.last() {
                if previous.open_time == candle.open_time {
                    if previous != &candle {
                        return Err(protocol("conflicting historical candles"));
                    }
                    continue;
                }
            }
            result.push(candle);
        }
        let skip = result
            .len()
            .checked_sub(depth)
            .ok_or_else(|| protocol("insufficient candle history"))?;
        result.drain(..skip);
        if result
            .last()
            .is_none_or(|bar| as_of.0.saturating_sub(bar.open_time.0) >= step * 2)
            || result
                .windows(2)
                .any(|bars| matches!(bars, [a,b] if b.open_time.0 - a.open_time.0 != step))
        {
            return Err(protocol("stale or non-contiguous candle history"));
        }
        Ok(result)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn funding_interval_is_read_from_the_live_predicted_fundings_shape() {
        // Captured from the public mainnet `predictedFundings` endpoint.
        let payload = json!([
            ["BTC", [
                ["BinPerp", {"fundingRate": "0.0000326", "nextFundingTime": 1797350400000_u64, "fundingIntervalHours": 8}],
                ["HlPerp", {"fundingRate": "0.0000064633", "nextFundingTime": 1797336000000_u64, "fundingIntervalHours": 1}],
                ["BybitPerp", {"fundingRate": "0.0", "nextFundingTime": 1797350400000_u64, "fundingIntervalHours": 8}]
            ]]
        ]);
        assert_eq!(parse_funding_interval_hours(&payload, "BTC").unwrap(), 1);
        assert!(parse_funding_interval_hours(&payload, "ETH").is_err());
    }
}
