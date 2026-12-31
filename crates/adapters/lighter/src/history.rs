use super::{invalid, protocol, stream::now, Error, Perpetual};
use chrono::{DurationRound, TimeDelta, Utc};
use domain::{
    model::{Candle, PriceSource, Timeframe, Timestamp},
    Decimal,
};
use serde::Deserialize;

pub fn interval_ms(tf: &Timeframe) -> Result<u64, Error> {
    match tf.0.as_str() {
        "1m" => Ok(60_000),
        "5m" => Ok(300_000),
        "15m" => Ok(900_000),
        "30m" => Ok(1_800_000),
        "1h" => Ok(3_600_000),
        "4h" => Ok(14_400_000),
        "1d" => Ok(86_400_000),
        _ => Err(invalid("unsupported Lighter resolution")),
    }
}

#[derive(Deserialize)]
struct History {
    code: u32,
    r: String,
    c: Vec<Bar>,
}
#[derive(Deserialize)]
struct Bar {
    t: u64,
    o: Decimal,
    h: Decimal,
    l: Decimal,
    c: Decimal,
    v: Decimal,
}

impl Perpetual {
    pub async fn history(
        &self,
        tf: Timeframe,
        depth: usize,
        as_of: Timestamp,
    ) -> Result<Vec<Candle>, Error> {
        let interval = interval_ms(&tf)?;
        let clock = now()?;
        if !(1..=500).contains(&depth)
            || as_of.0 > clock.saturating_add(exchange_port::DEFAULT_MAX_CLOCK_SKEW_MS as u64)
        {
            return Err(invalid(
                "expected 1..=500 closed candles through a non-future time",
            ));
        }
        let end = as_of.0.min(clock) / interval * interval;
        let start = end
            .checked_sub(interval * depth as u64)
            .ok_or_else(|| invalid("history before epoch"))?;
        let path=format!(
            "candles?market_id={}&resolution={}&start_timestamp={start}&end_timestamp={end}&count_back={depth}",
            self.market_id,tf.0
        );
        let body = self.network.get(&path).await?;
        self.decode_history(&body, &tf, start, end, now()?)
    }

    fn decode_history(
        &self,
        body: &[u8],
        tf: &Timeframe,
        start: u64,
        end: u64,
        observed: u64,
    ) -> Result<Vec<Candle>, Error> {
        let mut data: History =
            serde_json::from_slice(body).map_err(|_| protocol("invalid candles"))?;
        if data.code != 200 || data.r != tf.0 {
            return Err(protocol("unexpected candle response"));
        }
        let interval = interval_ms(tf)?;
        data.c.sort_by_key(|b| b.t);
        let mut expected = start;
        let mut bars = Vec::new();
        for b in data.c.into_iter().filter(|b| b.t >= start && b.t < end) {
            if b.t != expected
                || b.l <= Decimal::ZERO
                || b.l > b.o.min(b.c)
                || b.h < b.o.max(b.c)
                || b.v < Decimal::ZERO
            {
                return Err(protocol("invalid or noncontiguous Lighter candles"));
            }
            expected += interval;
            bars.push(Candle {
                symbol: self.pair.symbol.clone(),
                timeframe: tf.clone(),
                open_time: Timestamp(b.t),
                close_time: Timestamp(expected - 1),
                open: b.o,
                high: b.h,
                low: b.l,
                close: b.c,
                volume: b.v,
                source: PriceSource("lighter".into()),
                observed_at: Timestamp(observed),
            });
        }
        if expected != end {
            return Err(protocol("missing closed Lighter candles"));
        }
        Ok(bars)
    }

    /// Last settled hourly rate as a signed notional fraction, never a forecast.
    pub async fn settlement(&self) -> Result<(Timestamp, Decimal), Error> {
        let current = Utc::now();
        let hour = current
            .duration_trunc(TimeDelta::hours(1))
            .map_err(|_| protocol("invalid settlement clock"))?;
        let at = Timestamp(
            u64::try_from(hour.timestamp_millis()).map_err(|_| protocol("invalid funding time"))?,
        );
        Ok((at, self.settlement_at(at).await?))
    }

    /// Fetch one exact historical hour, including after a paper restart.
    pub async fn settlement_at(&self, at: Timestamp) -> Result<Decimal, Error> {
        let hour = i64::try_from(at.0)
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .filter(|t| t.duration_trunc(TimeDelta::hours(1)).ok() == Some(*t) && *t <= Utc::now())
            .ok_or_else(|| invalid("expected a settled UTC hour"))?;
        let start = hour
            .checked_sub_signed(TimeDelta::hours(1))
            .ok_or_else(|| invalid("invalid funding window"))?;
        let end = hour
            .checked_add_signed(TimeDelta::seconds(1))
            .ok_or_else(|| invalid("invalid funding window"))?;
        let path =
            format!(
            "fundings?market_id={}&resolution=1h&start_timestamp={}&end_timestamp={}&count_back=2",
            self.market_id,start.timestamp(),end.timestamp()
        );
        funding(&self.network.get(&path).await?, at.0 / 1000)
    }

    /// Settled hourly rates after `from`, up to and including `to`, oldest
    /// first. Both are UTC hours, at most [`MAX_SETTLEMENTS`] apart. Hours the
    /// venue does not report are left out.
    pub async fn settlements(
        &self,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<(Timestamp, Decimal)>, Error> {
        let hours = to.0.saturating_sub(from.0) / HOUR_MS;
        if !from.0.is_multiple_of(HOUR_MS)
            || !to.0.is_multiple_of(HOUR_MS)
            || !(1..=MAX_SETTLEMENTS).contains(&hours)
            || to.0 > now()?
        {
            return Err(invalid("expected a settled range of whole UTC hours"));
        }
        let path = format!(
            "fundings?market_id={}&resolution=1h&start_timestamp={}&end_timestamp={}&count_back={hours}",
            self.market_id,
            from.0 / 1000 + 1,
            // The venue leaves the last timestamp out.
            to.0 / 1000 + 1,
        );
        let mut rates = Vec::new();
        for row in decode_fundings(&self.network.get(&path).await?)? {
            let at = Timestamp(row.timestamp.saturating_mul(1000));
            if at > from && at <= to {
                rates.push((at, row.fraction()?));
            }
        }
        rates.sort_by_key(|(at, _)| *at);
        if !rates.is_sorted_by(|a, b| a.0 < b.0) {
            return Err(protocol("ambiguous funding response"));
        }
        Ok(rates)
    }
}

const HOUR_MS: u64 = 3_600_000;
/// The venue answers with no more rows than this.
pub const MAX_SETTLEMENTS: u64 = 750;

#[derive(Deserialize)]
struct Fundings {
    code: u32,
    resolution: String,
    fundings: Vec<Settlement>,
}
#[derive(Deserialize)]
struct Settlement {
    timestamp: u64,
    rate: String,
    direction: String,
}

fn decode_fundings(body: &[u8]) -> Result<Vec<Settlement>, Error> {
    let data: Fundings = serde_json::from_slice(body).map_err(|_| protocol("invalid fundings"))?;
    if data.code != 200 || data.resolution != "1h" {
        return Err(protocol("ambiguous funding response"));
    }
    Ok(data.fundings)
}

impl Settlement {
    /// The published percentage as a signed fraction. Longs pay a positive one.
    fn fraction(&self) -> Result<Decimal, Error> {
        let rate = Decimal::from_str_exact(&self.rate)
            .ok()
            .filter(|v| *v >= Decimal::ZERO && *v < Decimal::ONE_HUNDRED)
            .ok_or_else(|| protocol("invalid funding rate"))?
            / Decimal::ONE_HUNDRED;
        match self.direction.as_str() {
            "long" => Ok(rate),
            "short" => Ok(-rate),
            _ => Err(protocol("invalid funding direction")),
        }
    }
}

fn funding(body: &[u8], at: u64) -> Result<Decimal, Error> {
    let mut rows = decode_fundings(body)?
        .into_iter()
        .filter(|row| row.timestamp == at);
    let row = rows
        .next()
        .ok_or_else(|| protocol("latest funding settlement unavailable"))?;
    if rows.next().is_some() {
        return Err(protocol("ambiguous funding response"));
    }
    row.fraction()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::Network;
    use serde_json::json;

    #[test]
    fn exact_closed_window_rejects_gaps_duplicates_and_invalid_prices() {
        let market=Network::Testnet.decode_catalog(br#"{"code":200,"order_book_details":[
          {"market_id":9,"symbol":"ETH","market_type":"perp","status":"active","is_frozen":false,
          "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
          "min_initial_margin_fraction":500,"supported_size_decimals":3,"supported_price_decimals":2,
          "min_base_amount":"0.001","min_quote_amount":"10"}]}"#).unwrap().pop().unwrap();
        let bar = |t, low| json!({"t":t,"o":10.25,"h":12,"l":low,"c":11,"v":0.5});
        let decode = |rows| {
            market.decode_history(
                json!({"code":200,"r":"5m","c":rows}).to_string().as_bytes(),
                &Timeframe("5m".into()),
                300000,
                900000,
                900100,
            )
        };
        let first = bar(300000, 10);
        let last = bar(600000, 9);
        let result = decode(json!([last, bar(900000, 10), first])).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.first().unwrap().open, Decimal::new(1025, 2));
        assert_eq!(result.last().unwrap().close_time, Timestamp(899999));
        for bad in [
            json!([first]),
            json!([last]),
            json!([first, first, last]),
            json!([first, bar(600000, 11)]),
        ] {
            assert!(decode(bad).is_err());
        }
    }

    #[test]
    fn settlement_requires_the_requested_hour_and_signed_fraction() {
        let row = |direction| json!({"timestamp":3600,"rate":"0.0012","direction":direction});
        let parse = |rows| {
            funding(
                json!({"code":200,"resolution":"1h","fundings":rows})
                    .to_string()
                    .as_bytes(),
                3600,
            )
        };
        let long = row("long");
        let short = row("short");
        assert_eq!(parse(json!([long])).unwrap(), Decimal::new(12, 6));
        assert_eq!(parse(json!([short])).unwrap(), Decimal::new(-12, 6));
        for bad in [
            json!([]),
            json!([long, short]),
            json!([row("unknown")]),
            json!([{"timestamp":0,"rate":"0","direction":"long"}]),
        ] {
            assert!(parse(bad).is_err());
        }
    }
}
