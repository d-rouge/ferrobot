//! Explicit NDJSON requests keep the paper session in charge of all decisions.
use domain::model::{Timeframe, Timestamp};
use exchange_port::PaperFeed;
use lighter::{LighterPaper, Network};
use roboperp_bot::{
    paper_runtime::{PaperRuntime, PaperRuntimeConfig},
    paper_session::{PaperEvent, PaperQuote},
};
use serde::Deserialize;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(crate) async fn bind(
    config: &PaperRuntimeConfig,
    runtime: &mut PaperRuntime,
) -> Result<LighterPaper> {
    let network = match config.network.as_str() {
        "mainnet" => Network::Mainnet,
        "testnet" => Network::Testnet,
        _ => return Err("Lighter requires mainnet or testnet".into()),
    };
    let market = network
        .markets()
        .await?
        .into_iter()
        .find(|m| m.pair.symbol.market == config.market)
        .ok_or("unknown Lighter perpetual (expected BASE-PERP)")?;
    let bps = market.fees.taker.as_f64() * 10_000.;
    if config.paper.fee_bps < bps
        || config.risk.fee_bps < config.paper.fee_bps
        || config.risk.leverage > config.paper.leverage
        || config.risk.min_order_value_usd < config.paper.min_order_value_usd
    {
        return Err(
            "paper risk limits conflict with Lighter fees, leverage or minimum notional".into(),
        );
    }
    let simulator = runtime.bind_paper_market(market.info.min_order_size)?;
    Ok(market.paper(config.account.clone(), simulator).await?)
}

#[derive(Deserialize)]
#[serde(tag = "event", deny_unknown_fields)]
enum Request {
    #[serde(rename = "lighter_book")]
    Book { event_id: String },
    #[serde(rename = "lighter_candle")]
    Candle { timeframe: String },
    #[serde(rename = "lighter_funding")]
    Funding {},
}

async fn quote(provider: &dyn PaperFeed) -> Result<(PaperQuote, i64)> {
    let (book, time) = provider.quote().await?;
    Ok((
        PaperQuote {
            bid: book.bid,
            ask: book.ask,
            bid_size: book.bid_size,
            ask_size: book.ask_size,
            bid_levels: book.bid_levels,
            ask_levels: book.ask_levels,
        },
        time.0.try_into()?,
    ))
}

pub(crate) async fn event(provider: &dyn PaperFeed, line: &str) -> Result<PaperEvent> {
    if let Ok(event) = serde_json::from_str::<PaperEvent>(line) {
        return match event {
            PaperEvent::Pause { .. } | PaperEvent::NextWakeup { .. } => Ok(event),
            _ => Err("external paper data is disabled with --provider lighter".into()),
        };
    }
    match serde_json::from_str(line)? {
        Request::Funding {} => {
            let (time, rate) = provider.settlement().await?;
            Ok(PaperEvent::FundingRate {
                time: time.0.try_into()?,
                rate,
            })
        }
        Request::Book { event_id } => {
            if event_id.is_empty() {
                return Err("missing book event id".into());
            }
            let (quote, observed_at_ms) = quote(provider).await?;
            Ok(PaperEvent::Book {
                event_id,
                quote,
                observed_at_ms,
                funding: None,
            })
        }
        Request::Candle { timeframe } => {
            let as_of = Timestamp(chrono::Utc::now().timestamp_millis().try_into()?);
            let bar = provider
                .history(Timeframe(timeframe.clone()), 1, as_of)
                .await?
                .pop()
                .ok_or("no closed candle")?;
            let (quote, observed_at_ms) = quote(provider).await?;
            // Paper uses an exclusive close, while the port includes the final millisecond.
            let close_time = i64::try_from(
                bar.close_time
                    .0
                    .checked_add(1)
                    .ok_or("invalid candle close")?,
            )?;
            if observed_at_ms < close_time {
                return Err("quote precedes candle close".into());
            }
            Ok(PaperEvent::Candle {
                timeframe,
                open_time: bar.open_time.0.try_into()?,
                close_time,
                open: bar.open.as_f64(),
                high: bar.high.as_f64(),
                low: bar.low.as_f64(),
                close: bar.close.as_f64(),
                volume: Some(bar.volume),
                observed_at_ms,
                quote: Some(quote),
                funding: None,
            })
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use exchange_port::{Market, Mode, Provider};

    #[tokio::test]
    async fn paper_session_is_bound_to_the_simulator_and_rejects_external_prices() {
        let input = include_str!("../../../../crates/adapters/lighter/examples/paper.ndjson");
        let start = match serde_json::from_str(input.lines().next().unwrap()).unwrap() {
            PaperEvent::Start(start) => Some(start),
            _ => None,
        }
        .unwrap();
        let (config, _) = start.build().unwrap();
        let mut runtime = PaperRuntime::new(config.clone()).unwrap();
        let market=Network::Testnet.decode_catalog(br#"{"code":200,"order_book_details":[
          {"market_id":4096,"symbol":"BTC","market_type":"perp","status":"active","is_frozen":false,
          "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
          "min_initial_margin_fraction":500,"supported_size_decimals":5,"supported_price_decimals":1,
          "min_base_amount":"0.00020","min_quote_amount":"10"}]}"#).unwrap().pop().unwrap();
        let simulator = runtime
            .bind_paper_market(market.info.min_order_size)
            .unwrap();
        let fees = market.fees;
        let mut feed = market.paper(config.account, simulator).await.unwrap();
        exchange_port::run_session_tests(&mut feed, Mode::Paper, "paper", fees)
            .await
            .unwrap();
        assert_eq!(feed.details().mode, Mode::Paper);
        assert_eq!(feed.execution().broker_name(), "paper");
        let original = feed.details().symbol;
        let mut other = original.clone();
        other.network = "mainnet".into();
        assert!(feed.select(&other).await.is_err());
        assert_eq!(feed.details().symbol, original);
        assert!(feed.pairs(Market::Spot).await.is_err());
        assert!(
            event(&feed, r#"{"event":"funding_rate","time":100,"rate":"0"}"#)
                .await
                .is_err()
        );
        assert!(event(
            &feed,
            r#"{"event":"lighter_book","event_id":"wrong","bid":100}"#
        )
        .await
        .is_err());
    }
}
