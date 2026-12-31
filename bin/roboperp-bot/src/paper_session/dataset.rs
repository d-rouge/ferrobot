//! Historical OHLCV feed. A simulated open and an observed closed candle are
//! distinct events. Only the former supplies execution liquidity.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use chrono::{DateTime, NaiveDate};
use domain::{Decimal, Timestamp};
use market_data::dataset::{
    CandleRecord, FundingManifest, HyperliquidManifest, Manifest, Range, Requirement, Settlement,
    StreamId, StreamManifest,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    BookLevel, HistoricalBatch, HistoricalOrder, HistoricalResult, PaperClock, PaperEvent,
    PaperQuote, PaperSession,
};
use crate::paper_runtime::{next_funding_hour, position_before, timeframe_ms};

pub struct DatasetWindow<'a> {
    pub root: &'a Path,
    pub identity: &'a str,
    pub source: &'a str,
    pub range: Range,
}

/// Fixed full spread and one executable level per side, in base units.
/// No seed or calibration data is used.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QuoteSettings {
    pub spread_bps: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct QuoteModel {
    pub version: &'static str,
    pub settings: QuoteSettings,
    pub tick_size: Decimal,
    pub size_decimals: u8,
    pub hyperliquid_ticks: bool,
}

#[derive(Debug, Serialize)]
pub struct FundingGap {
    pub settled_at: Timestamp,
    pub trade_id: String,
    pub missing_rate: bool,
    pub missing_oracle: bool,
}

/// Exact 5m market observations for post-run valuation. The close and
/// extrema are unavailable until observed_at.
pub struct ValuationBar {
    pub open_time: Timestamp,
    pub midpoint: Decimal,
    pub observed: Option<ObservedPrices>,
}

#[derive(Clone, Copy)]
pub struct ObservedPrices {
    pub at: Timestamp,
    pub close_time: Timestamp,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
}

pub struct DatasetReplay {
    pub dataset_bytes: u64,
    pub bars: Vec<ValuationBar>,
    pub hyperliquid: Option<HyperliquidManifest>,
    pub funding_gaps: Vec<FundingGap>,
    pub model: QuoteModel,
    pub result: HistoricalResult,
}

impl QuoteModel {
    fn new(session: &PaperSession, settings: QuoteSettings) -> Result<Self, String> {
        let venue = &session.runtime.paper_config().paper;
        let size_decimals = venue.size_decimals;
        if settings.spread_bps <= Decimal::ZERO
            || settings.spread_bps >= Decimal::from(10_000)
            || [settings.bid_size, settings.ask_size].iter().any(|size| {
                *size <= Decimal::ZERO || size.trunc_with_scale(size_decimals.into()) != *size
            })
        {
            return Err("invalid synthetic spread or off-grid book size".into());
        }
        let tick_size = Decimal::try_from(venue.tick_size).map_err(|_| "invalid synthetic tick")?;
        if tick_size <= Decimal::ZERO {
            return Err("invalid synthetic tick".into());
        }
        Ok(Self {
            version: if session.runtime.requires_oracle() {
                "open-5m/hyperliquid/v1"
            } else {
                "open-5m/fixed-spread/v1"
            },
            hyperliquid_ticks: session.runtime.requires_oracle(),
            settings,
            tick_size,
            size_decimals,
        })
    }

    // Intentionally accept only the open. Fees and slippage belong to
    // the existing paper IOC policy, never to the quote generator.
    fn book(&self, at: i64, open: Decimal) -> Result<PaperEvent, String> {
        let error = "unrepresentable synthetic quote";
        let half = self
            .settings
            .spread_bps
            .checked_div(Decimal::from(20_000))
            .and_then(|rate| open.checked_mul(rate))
            .ok_or(error)?;
        let ticks = |price: Option<Decimal>| {
            price
                .and_then(|p| p.checked_div(self.tick_size))
                .ok_or(error)
        };
        let bid = ticks(open.checked_sub(half))?
            .floor()
            .checked_mul(self.tick_size)
            .ok_or(error)?;
        let ask = ticks(open.checked_add(half))?
            .ceil()
            .checked_mul(self.tick_size)
            .ok_or(error)?;
        let (bid, ask) = if self.hyperliquid_ticks {
            (
                hyperliquid::perp_book_price(bid, self.size_decimals, false).ok_or(error)?,
                hyperliquid::perp_book_price(ask, self.size_decimals, true).ok_or(error)?,
            )
        } else {
            (bid, ask)
        };
        if bid <= Decimal::ZERO || ask <= bid || bid.as_f64() >= ask.as_f64() {
            return Err(error.into());
        }
        let QuoteSettings {
            bid_size, ask_size, ..
        } = self.settings;
        Ok(PaperEvent::Book {
            event_id: format!("open-5m:{at}"),
            observed_at_ms: at,
            funding: None,
            quote: PaperQuote {
                bid,
                ask,
                bid_size,
                ask_size,
                bid_levels: Some(vec![BookLevel {
                    price: bid,
                    size: bid_size,
                }]),
                ask_levels: Some(vec![BookLevel {
                    price: ask,
                    size: ask_size,
                }]),
            },
        })
    }
}

fn millis(time: Timestamp) -> Result<i64, String> {
    i64::try_from(time.0).map_err(|_| "invalid dataset timestamp".into())
}

fn date(time: Timestamp) -> Result<NaiveDate, String> {
    DateTime::from_timestamp_millis(millis(time)?)
        .map(|t| t.date_naive())
        .ok_or_else(|| "invalid UTC date".into())
}

impl PaperSession {
    /// Verify all required streams before any transition. Read daily files
    /// again with digest checks, flushing observations in time order.
    pub async fn replay_dataset(
        &self,
        window: DatasetWindow<'_>,
        settings: QuoteSettings,
        clock: &mut impl PaperClock,
        emit: impl FnMut(i64, Value) -> Result<(), String>,
    ) -> Result<DatasetReplay, String> {
        self.replay_dataset_with_fee_stress(window, settings, None, clock, emit)
            .await
    }

    /// The simulated fee may only increase from the verified historical tier.
    /// The caller sets both risk sizing and the venue to the stressed rate.
    pub async fn replay_dataset_with_fee_stress(
        &self,
        window: DatasetWindow<'_>,
        settings: QuoteSettings,
        original_fee_bps: Option<f64>,
        clock: &mut impl PaperClock,
        emit: impl FnMut(i64, Value) -> Result<(), String>,
    ) -> Result<DatasetReplay, String> {
        let mut model = QuoteModel::new(self, settings)?;
        let config = self.runtime.paper_config();
        let range = window.range;
        let mut frames = BTreeSet::from(["5m".to_string(), self.runtime.entry_frame()]);
        if let Some((strategy, _)) = &self.strategy {
            frames.insert(timeframe_ms(strategy.trend_duration_ms()));
        }
        if let Some(exit) = &config.strategy_exit {
            frames.insert(timeframe_ms(exit.interval_ms));
        }
        let required: Vec<_> = frames
            .into_iter()
            .map(|timeframe| Requirement {
                id: StreamId {
                    network: config.network.clone(),
                    market: config.market.clone(),
                    product: "perp".into(),
                    source: window.source.into(),
                    timeframe,
                },
                range,
            })
            .collect();
        let manifest = Manifest::verify_paper(window.root, window.identity, &required)
            .map_err(|e| e.to_string())?;
        let dataset_bytes = dataset_size(window.root, &manifest).map_err(|e| e.to_string())?;
        let hyperliquid = if self.runtime.requires_oracle() {
            let rules = manifest.hyperliquid.ok_or(
                "Hyperliquid profile requires pinned instrument, fee tier and funding stream",
            )?;
            let venue = &config.paper;
            if rules.stream.network != config.network
                || rules.stream.market != config.market
                || rules.stream.source != window.source
                || rules.size_decimals != venue.size_decimals
                || rules.taker_fee_bps.as_f64() != original_fee_bps.unwrap_or(venue.fee_bps)
                || original_fee_bps.is_some_and(|base| venue.fee_bps <= base)
                || rules.min_order_value_usd.as_f64() != venue.min_order_value_usd
                || venue.leverage > f64::from(rules.max_leverage)
                || model.tick_size != Decimal::new(1, u32::from(6 - rules.size_decimals))
            {
                return Err("Hyperliquid profile conflicts with pinned market, fee tier or instrument rules".into());
            }
            model.settings.bid_size = model.settings.bid_size.min(rules.max_order_size);
            model.settings.ask_size = model.settings.ask_size.min(rules.max_order_size);
            Some(rules)
        } else {
            None
        };
        let streams: Vec<_> = manifest
            .streams
            .into_iter()
            .filter(|s| required.iter().any(|r| r.id == s.stream.id))
            .collect();
        let start = date(range.start)?;
        let end = date(range.end)?;
        let mut days = streams
            .iter()
            .flat_map(|s| s.stream.days.iter().copied())
            .filter(|day| *day >= start && *day <= end)
            .collect::<BTreeSet<_>>();
        let mut pending = BTreeMap::<i64, Vec<PaperEvent>>::new();
        let mut evidence = BTreeMap::new();
        if let Some(inputs) = &hyperliquid {
            evidence = inputs.settlements(window.root).map_err(|e| e.to_string())?;
            for (&time, row) in evidence.range(range.start..=range.end) {
                if let (Some(rate), Some(oracle)) = (&row.rate, &row.oracle) {
                    let available = rate.observed_at.max(oracle.observed_at);
                    if available <= range.end {
                        pending.entry(millis(available)?).or_default().push(
                            PaperEvent::OracleSettlement {
                                time: millis(time)?,
                                rate: rate.value,
                                oracle: oracle.value,
                            },
                        );
                    }
                }
            }
        }
        if self.dataset_funding {
            let funding = manifest
                .funding
                .ok_or("this profile requires hourly funding rates")?;
            let id = &funding.stream;
            if id.network != config.network
                || id.market != config.market
                || id.source != window.source
            {
                return Err("funding rates belong to another market".into());
            }
            let rates = funding.complete(window.root, range);
            for (time, rate) in rates.map_err(|e| e.to_string())? {
                let time = millis(time)?;
                pending
                    .entry(time)
                    .or_default()
                    .push(PaperEvent::FundingRate { time, rate });
            }
        }
        let mut bars = Vec::new();
        if self.zero_funding {
            let mut time = next_funding_hour(millis(range.start)?)?;
            while time <= millis(range.end)? {
                pending
                    .entry(time)
                    .or_default()
                    .push(PaperEvent::FundingRate {
                        time,
                        rate: Decimal::ZERO,
                    });
                time = next_funding_hour(time)?;
            }
        }
        let batches = std::iter::from_fn(|| -> Option<Result<HistoricalBatch, String>> {
            loop {
                // A close observed at midnight must share the batch with
                // the next day's opening book. Late closes stay queued.
                if let Some((&at, _)) = pending.first_key_value() {
                    if days.first().is_none_or(|day| {
                        DateTime::from_timestamp_millis(at).is_some_and(|t| t.date_naive() < *day)
                    }) {
                        let (at_ms, mut events) = pending.pop_first()?;
                        events.sort_by_key(|event| match event {
                            PaperEvent::Candle { .. } => 0,
                            PaperEvent::OracleSettlement { .. }
                            | PaperEvent::FundingRate { .. } => 1,
                            _ => 2,
                        });
                        return Some(Ok(HistoricalBatch { at_ms, events }));
                    }
                }
                let day = days.pop_first()?;
                if let Err(error) =
                    load_day(&window, &streams, day, &model, &mut pending, &mut bars)
                {
                    return Some(Err(error));
                }
            }
        });
        let result = self
            .replay_checked(
                HistoricalOrder::Generated,
                batches,
                millis(range.end)?,
                clock,
                emit,
            )
            .await?;
        let funding_gaps = if hyperliquid.is_some() {
            self.funding_gaps(range, &evidence)?
        } else {
            Vec::new()
        };
        Ok(DatasetReplay {
            dataset_bytes,
            bars,
            model,
            result,
            hyperliquid,
            funding_gaps,
        })
    }

    fn funding_gaps(
        &self,
        range: Range,
        evidence: &BTreeMap<Timestamp, Settlement>,
    ) -> Result<Vec<FundingGap>, String> {
        let risk = self.runtime.persisted_risk();
        let mut gaps = Vec::new();
        let mut hour = next_funding_hour(millis(range.start)?)?;
        let cutoff = millis(range.end)?;
        while hour <= cutoff {
            let time = Timestamp(hour as u64);
            if let Some(position) = position_before(&risk.events, time) {
                let row = evidence.get(&time);
                let missing_rate = row
                    .and_then(|r| r.rate.as_ref())
                    .is_none_or(|v| v.observed_at > range.end);
                let missing_oracle = row
                    .and_then(|r| r.oracle.as_ref())
                    .is_none_or(|v| v.observed_at > range.end);
                if missing_rate || missing_oracle {
                    gaps.push(FundingGap {
                        settled_at: time,
                        trade_id: position.trade_id.clone(),
                        missing_rate,
                        missing_oracle,
                    });
                } else if !risk
                    .funding
                    .iter()
                    .any(|p| p.settled_at == time && p.trade_id == position.trade_id)
                {
                    return Err(format!("unreconciled funding settlement at {hour}"));
                }
            }
            hour = next_funding_hour(hour)?;
        }
        Ok(gaps)
    }
}

fn load_day(
    window: &DatasetWindow<'_>,
    streams: &[StreamManifest],
    day: NaiveDate,
    model: &QuoteModel,
    pending: &mut BTreeMap<i64, Vec<PaperEvent>>,
    bars: &mut Vec<ValuationBar>,
) -> Result<(), String> {
    for stream in streams {
        if stream.stream.days.binary_search(&day).is_err() {
            continue;
        }
        for bar in stream
            .read_day(window.root, day)
            .map_err(|e| e.to_string())?
        {
            if bar.open_time < window.range.start || bar.open_time >= window.range.end {
                continue;
            }
            if bar.stream.timeframe == "5m" {
                let at = millis(bar.open_time)?;
                let book = model.book(at, bar.open)?;
                if let PaperEvent::Book { quote, .. } = &book {
                    let midpoint = quote
                        .bid
                        .checked_add(quote.ask)
                        .and_then(|v| v.checked_div(Decimal::TWO))
                        .ok_or("quote midpoint overflow")?;
                    bars.try_reserve(1).map_err(|e| e.to_string())?;
                    bars.push(ValuationBar {
                        open_time: bar.open_time,
                        midpoint,
                        observed: (bar.observed_at <= window.range.end).then_some(ObservedPrices {
                            at: bar.observed_at,
                            close_time: bar.close_time,
                            high: bar.high,
                            low: bar.low,
                            close: bar.close,
                        }),
                    });
                }
                pending.entry(at).or_default().push(book);
            }
            if bar.observed_at <= window.range.end {
                let at = millis(bar.observed_at)?;
                pending.entry(at).or_default().push(closed(bar, at)?);
            }
        }
    }
    Ok(())
}

fn closed(bar: CandleRecord, observed_at_ms: i64) -> Result<PaperEvent, String> {
    Ok(PaperEvent::Candle {
        timeframe: bar.stream.timeframe,
        open_time: millis(bar.open_time)?,
        close_time: millis(bar.close_time)?,
        open: bar.open.as_f64(),
        high: bar.high.as_f64(),
        low: bar.low.as_f64(),
        close: bar.close.as_f64(),
        volume: Some(bar.volume),
        observed_at_ms,
        quote: None,
        funding: None,
    })
}

fn dataset_size(root: &Path, manifest: &Manifest) -> std::io::Result<u64> {
    let mut total = 0u64;
    let mut count = |name: &str| -> std::io::Result<()> {
        total = total
            .checked_add(root.join(name).metadata()?.len())
            .ok_or_else(|| std::io::Error::other("input size overflow"))?;
        Ok(())
    };
    count("manifest.json")?;
    for stream in &manifest.streams {
        for day in &stream.stream.days {
            count(&stream.stream.id.filename(*day)?)?;
        }
    }
    if let Some(hl) = &manifest.hyperliquid {
        for day in hl.files.keys() {
            count(&hl.filename(*day)?)?;
        }
    }
    if let Some(funding) = &manifest.funding {
        for day in funding.files.keys() {
            count(&FundingManifest::filename(&funding.stream, *day)?)?;
        }
    }
    Ok(total)
}
