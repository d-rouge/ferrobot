//! Shared paper event dispatch for live input and deterministic historical feeds.

mod dataset;
pub use dataset::{
    DatasetReplay, DatasetWindow, FundingGap, QuoteModel, QuoteSettings, ValuationBar,
};
mod historical;
mod router;

pub use historical::{HistoricalBatch, HistoricalOrder, HistoricalResult};

use std::sync::Arc;

use domain::model::{BookLevel, MarketQuote};
use domain::Decimal;
use paper_venue::{Candle, PaperConfig};
use risk_engine::{Direction as RiskDirection, RiskConfig, RiskSchedule, RiskSignal, RiskWakeup};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::paper_runtime::{
    DecisionActivation, Decisions, FundingRateEntry, PaperActionResult, PaperRuntime,
    PaperRuntimeConfig, PaperStrategyExitConfig, StrategyExecutionSettings,
};
use crate::risk_runtime::FundingForecast;

#[derive(Debug, Deserialize, serde::Serialize)]
pub struct PaperQuote {
    pub bid: Decimal,
    pub ask: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub bid_levels: Option<Vec<BookLevel>>,
    pub ask_levels: Option<Vec<BookLevel>>,
}

impl PaperQuote {
    fn into_market_quote(self) -> MarketQuote {
        MarketQuote {
            bid: self.bid,
            ask: self.ask,
            bid_size: self.bid_size,
            ask_size: self.ask_size,
            bid_levels: self.bid_levels,
            ask_levels: self.ask_levels,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct PaperVenueSettings {
    pub size_decimals: u8,
    pub leverage: f64,
    pub fee_bps: f64,
    pub slippage_bps: f64,
    pub exit_slippage_bps: f64,
    pub partial_exit_ratio: f64,
    pub tick_size: f64,
    pub min_order_value_usd: f64,
}

#[derive(Debug, Deserialize)]
pub struct PaperFundingForecast {
    pub mark_price: Decimal,
    pub funding_rate: Decimal,
    pub direction: RiskDirection,
    pub observed_at_ms: i64,
    pub next_settlement_ms: i64,
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PaperStrategySettings {
    pub trend_interval_ms: i64,
    pub fast_period: u32,
    pub slow_period: u32,
    pub signal_period: u32,
    pub atr_period: u32,
    #[serde(default)]
    pub execution: StrategyExecutionSettings,
}

impl PaperStrategySettings {
    fn build(
        self,
        market: &str,
        entry_interval_ms: i64,
    ) -> Result<strategies::EmaAtrPullback, String> {
        if self.trend_interval_ms % 60_000 != 0 || entry_interval_ms % 60_000 != 0 {
            return Err("paper strategy intervals must be whole minutes".into());
        }
        strategies::EmaAtrPullback::with_timeframes(
            strategies::EmaAtrParameters {
                fast_period: self.fast_period,
                slow_period: self.slow_period,
                signal_period: self.signal_period,
                atr_period: self.atr_period,
            },
            market,
            self.trend_interval_ms,
            entry_interval_ms,
        )
        .map_err(|error| error.to_string())
    }
}

impl PaperFundingForecast {
    fn into_forecast(self) -> FundingForecast {
        FundingForecast {
            mark_price: self.mark_price,
            funding_rate: self.funding_rate,
            direction: self.direction,
            observed_at_ms: self.observed_at_ms,
            next_settlement_ms: self.next_settlement_ms,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaperStart {
    pub bot_name: String,
    pub account: String,
    pub network: String,
    pub market: String,
    pub seed_capital: Decimal,
    pub max_data_age_ms: i64,
    pub entry_interval_ms: i64,
    pub risk: RiskConfig,
    pub paper: PaperVenueSettings,
    pub schedule: RiskSchedule,
    pub strategy: Option<PaperStrategySettings>,
    #[serde(default)]
    pub strategy_exit: Option<PaperStrategyExitConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum PaperEvent {
    Start(PaperStart),
    Candle {
        timeframe: String,
        open_time: i64,
        close_time: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        volume: Option<Decimal>,
        observed_at_ms: i64,
        quote: Option<PaperQuote>,
        funding: Option<PaperFundingForecast>,
    },
    #[serde(skip)]
    OracleSettlement {
        time: i64,
        rate: Decimal,
        oracle: Decimal,
    },
    FundingRate {
        time: i64,
        rate: Decimal,
    },
    Signal {
        event_id: String,
        signal: RiskSignal,
        quote: PaperQuote,
        observed_at_ms: i64,
        #[serde(default)]
        funding: Option<PaperFundingForecast>,
    },
    Book {
        event_id: String,
        quote: PaperQuote,
        observed_at_ms: i64,
        #[serde(default)]
        funding: Option<PaperFundingForecast>,
    },
    FundingSettled {
        event_id: String,
        observed_at_ms: i64,
        #[serde(default)]
        funding: Option<PaperFundingForecast>,
    },
    Protection {
        event_id: String,
        observed_at_ms: i64,
    },
    Pause {
        paused: bool,
        #[serde(default)]
        reason: Option<String>,
    },
    NextWakeup {
        now_ms: i64,
    },
    AdvanceTime {
        now_ms: i64,
    },
}

impl PaperEvent {
    fn observation_time(&self) -> Option<i64> {
        match self {
            Self::Candle { observed_at_ms, .. }
            | Self::Signal { observed_at_ms, .. }
            | Self::Book { observed_at_ms, .. }
            | Self::FundingSettled { observed_at_ms, .. }
            | Self::Protection { observed_at_ms, .. } => Some(*observed_at_ms),
            Self::AdvanceTime { now_ms } => Some(*now_ms),
            _ => None,
        }
    }
}

pub type ConfiguredStrategy = (strategies::EmaAtrPullback, StrategyExecutionSettings);

impl PaperStart {
    pub fn build(self) -> Result<(PaperRuntimeConfig, Option<ConfiguredStrategy>), String> {
        let Self {
            bot_name,
            account,
            network,
            market,
            seed_capital,
            max_data_age_ms,
            entry_interval_ms,
            risk,
            paper,
            schedule,
            strategy,
            strategy_exit,
        } = self;
        let strategy = strategy
            .map(|settings| {
                let execution = settings.execution;
                let strategy = settings.build(&market, entry_interval_ms)?;
                let execution = execution.validate_for(&strategy)?;
                Ok::<_, String>((strategy, execution))
            })
            .transpose()?;
        let config = PaperRuntimeConfig {
            bot_name,
            account,
            network,
            market: market.clone(),
            risk,
            paper: PaperConfig {
                market,
                size_decimals: paper.size_decimals,
                capital_usd: seed_capital.as_f64(),
                leverage: paper.leverage,
                fee_bps: paper.fee_bps,
                slippage_bps: paper.slippage_bps,
                exit_slippage_bps: paper.exit_slippage_bps,
                partial_exit_ratio: paper.partial_exit_ratio,
                tick_size: paper.tick_size,
                min_order_value_usd: paper.min_order_value_usd,
            },
            max_data_age_ms,
            seed_capital,
            schedule,
            entry_interval_ms,
            strategy_exit,
        };
        Ok((config, strategy))
    }
}

/// Times are observations in the feed's time domain, in Unix milliseconds.
pub trait PaperClock {
    fn now(&self) -> Option<i64>;
    fn observe(&mut self, at_ms: i64);
}

/// A clock advanced by market observations or explicit time events.
#[derive(Default)]
pub struct EventClock(Option<i64>);

impl PaperClock for EventClock {
    fn now(&self) -> Option<i64> {
        self.0
    }

    fn observe(&mut self, at_ms: i64) {
        self.0 = Some(self.0.map_or(at_ms, |now| now.max(at_ms)));
    }
}

pub struct PaperSession {
    router: Option<tokio::sync::Mutex<router::Run>>,
    zero_funding: bool,
    /// Historical runs settle the hourly rates that the dataset supplies.
    dataset_funding: bool,
    activation: Option<DecisionActivation>,
    runtime: Arc<PaperRuntime>,
    strategy: Option<ConfiguredStrategy>,
}

impl PaperSession {
    pub fn new(
        runtime: Arc<PaperRuntime>,
        strategy: Option<ConfiguredStrategy>,
        clock: &mut impl PaperClock,
    ) -> Self {
        let observed_at = runtime.observation_time();
        if observed_at > 0 {
            clock.observe(observed_at);
        }
        Self {
            runtime,
            strategy,
            activation: None,
            router: None,
            zero_funding: false,
            dataset_funding: false,
        }
    }

    /// Require a published rate for every hour of a historical run.
    pub fn with_dataset_funding(mut self) -> Result<Self, String> {
        if self.zero_funding || self.runtime.requires_oracle() {
            return Err("conflicting funding model".into());
        }
        self.dataset_funding = true;
        Ok(self)
    }

    /// Activated paper and historical sessions feed earlier candles without
    /// evaluating or trading until the pinned primary candle is available.
    pub fn with_activation(
        mut self,
        open_ms: i64,
        anchor: Option<domain::strategy::StrategyAnchor>,
    ) -> Result<Self, String> {
        let (strategy, execution) = self
            .strategy
            .as_ref()
            .ok_or("activation requires a strategy")?;
        if open_ms < 0 || open_ms % strategy.entry_duration_ms() != 0 {
            return Err("activation is off the primary grid".into());
        }
        let configuration_hash = crate::strategy_runtime::configuration_hash(strategy, *execution)
            .map_err(|e| e.to_string())?;
        self.activation = Some(DecisionActivation {
            configuration_hash,
            open_ms,
            anchor,
        });
        Decisions::resume(&self)?;
        Ok(self)
    }

    pub fn runtime(&self) -> &PaperRuntime {
        &self.runtime
    }

    /// Drive one event from any feed. Persist the transition before checking
    /// timers so the caller can resume if a timer operation fails.
    pub async fn dispatch(
        &self,
        event: PaperEvent,
        clock: &mut impl PaperClock,
        mut persist: impl FnMut(&PaperRuntime) -> Result<(), String>,
    ) -> Result<Value, String> {
        if self.activation.is_none() && self.runtime.staged_decisions().is_some() {
            return Err("restore the staged strategy activation before dispatch".into());
        }
        let mut observed = event.observation_time();
        let advances_time = matches!(event, PaperEvent::AdvanceTime { .. });
        let mut response = if self.activation.is_some()
            && !matches!(
                event,
                PaperEvent::AdvanceTime { .. } | PaperEvent::NextWakeup { .. }
            ) {
            // Rates have settlement time only. The caller advances the clock
            // to publication time before dispatching them.
            let at = observed
                .or_else(|| clock.now())
                .ok_or("missing observation time")?;
            if clock.now().is_some_and(|now| at < now) {
                return Err("paper observation clock moved backwards".into());
            }
            historical::validate_observation(&event, at)?;
            observed = Some(at);
            Decisions::resume(self)?.observe(self, event, at).await?
        } else {
            self.apply(event, None).await?
        };
        if !advances_time {
            persist(&self.runtime)?;
        }
        if let Some(at_ms) = observed {
            clock.observe(at_ms);
            // An event is evaluated as of its observation even if the
            // real-time clock advanced while decoding or applying it.
            if let Some(timer) = self.wake_due(at_ms, persist).await? {
                if let Some(fields) = response.as_object_mut() {
                    fields.insert("timer".into(), timer);
                }
            }
        }
        Ok(response)
    }

    pub fn next_wakeup(&self, now_ms: i64) -> Result<Option<RiskWakeup>, String> {
        self.runtime
            .needs_wakeup()
            .then(|| {
                self.runtime
                    .next_wakeup(now_ms.max(self.runtime.observation_time()))
            })
            .transpose()
    }

    pub async fn wake_due(
        &self,
        now_ms: i64,
        mut persist: impl FnMut(&PaperRuntime) -> Result<(), String>,
    ) -> Result<Option<Value>, String> {
        let now_ms = now_ms.max(self.runtime.observation_time());
        let Some(wakeup) = self
            .next_wakeup(now_ms)?
            .filter(|wakeup| wakeup.at_ms <= now_ms)
        else {
            return Ok(None);
        };
        let action = self.runtime.on_wakeup(wakeup).await?;
        persist(&self.runtime)?;
        Ok(Some(
            json!({"event": "wakeup", "wakeup": wakeup, "action": action}),
        ))
    }

    pub async fn shutdown(
        &self,
        mut persist: impl FnMut(&PaperRuntime) -> Result<(), String>,
    ) -> Result<(), String> {
        if self.strategy.is_some() {
            self.runtime.shutdown_strategy().await?;
            persist(&self.runtime)?;
        }
        Ok(())
    }

    async fn apply(
        &self,
        event: PaperEvent,
        history: Option<&mut Decisions>,
    ) -> Result<Value, String> {
        let rt = &self.runtime;
        let response = match event {
            PaperEvent::Start(_) => return Err("paper session already started".into()),
            PaperEvent::Candle {
                timeframe,
                open_time,
                close_time,
                open,
                high,
                low,
                close,
                volume,
                observed_at_ms,
                quote,
                funding,
            } => {
                rt.feed_candle_with_volume(
                    &timeframe,
                    Candle {
                        open_time,
                        close_time,
                        open,
                        high,
                        low,
                        close,
                    },
                    volume,
                    observed_at_ms,
                )?;
                let mut response = json!({"event": "candle_accepted", "timeframe": timeframe, "close_time": close_time});
                if let Some(history) = history {
                    history
                        .closed(
                            self,
                            &timeframe,
                            strategies::Candle {
                                open_time,
                                close_time,
                                open,
                                high,
                                low,
                                close,
                                volume: volume.map(|v| v.as_f64()),
                            },
                            observed_at_ms,
                            &mut response,
                        )
                        .await?;
                } else if let (Some((strategy, execution)), Some(quote), Some(fields)) =
                    (&self.strategy, quote, response.as_object_mut())
                {
                    let forecast = funding.map(PaperFundingForecast::into_forecast);
                    if let Some(action) = rt
                        .on_configured_strategy_quote(
                            strategy,
                            *execution,
                            &quote.into_market_quote(),
                            observed_at_ms,
                            forecast.as_ref(),
                        )
                        .await?
                    {
                        fields.insert("strategy_action".into(), action_json(action));
                    }
                }
                response
            }
            PaperEvent::OracleSettlement { time, rate, oracle } => {
                if history.is_none() {
                    return Err("oracle settlement requires historical replay".into());
                }
                rt.feed_settlement(FundingRateEntry { time, rate }, Some(oracle))?;
                json!({"event":"funding_rate_accepted","time":time,"rate":rate,"oracle":oracle})
            }
            PaperEvent::FundingRate { time, rate } => {
                rt.feed_funding_entry(FundingRateEntry { time, rate })?;
                json!({"event": "funding_rate_accepted", "time": time})
            }
            PaperEvent::Signal {
                event_id,
                signal,
                quote,
                observed_at_ms,
                funding,
            } => {
                if let Some(history) = history {
                    return history.signal(event_id, signal, observed_at_ms);
                }
                let forecast = funding.map(PaperFundingForecast::into_forecast);
                let result = rt
                    .on_signal(
                        &event_id,
                        &signal,
                        &quote.into_market_quote(),
                        observed_at_ms,
                        forecast.as_ref(),
                    )
                    .await?;
                action_json(result)
            }
            PaperEvent::Book {
                event_id,
                quote,
                observed_at_ms,
                funding,
            } => {
                let forecast = funding.map(PaperFundingForecast::into_forecast);
                let trace_quote = history.as_ref().map(|_| json!(quote));
                let quote = quote.into_market_quote();
                let result = rt
                    .on_book(&event_id, &quote, observed_at_ms, forecast.as_ref())
                    .await?;
                let mut response = action_json(result);
                if let Some(quote) = trace_quote {
                    add_field(&mut response, "quote", quote)?;
                }
                if let Some(history) = history {
                    if let Some(action) = history
                        .execute(
                            rt,
                            &quote,
                            observed_at_ms,
                            forecast.as_ref(),
                            self.router.is_some(),
                        )
                        .await?
                    {
                        add_field(&mut response, "strategy_action", action)?;
                    }
                } else if let Some((strategy, execution)) = &self.strategy {
                    if let Some(action) = rt
                        .on_configured_strategy_quote(
                            strategy,
                            *execution,
                            &quote,
                            observed_at_ms,
                            forecast.as_ref(),
                        )
                        .await?
                    {
                        if let Some(response) = response.as_object_mut() {
                            response.insert("strategy_action".into(), action_json(action));
                        }
                    }
                }
                response
            }
            PaperEvent::FundingSettled {
                event_id,
                observed_at_ms,
                funding,
            } => {
                let forecast = funding.map(PaperFundingForecast::into_forecast);
                let result = rt
                    .on_funding_settled(&event_id, observed_at_ms, forecast.as_ref())
                    .await?;
                action_json(result)
            }
            PaperEvent::Protection {
                event_id,
                observed_at_ms,
            } => {
                let result = rt.on_protection_event(&event_id, observed_at_ms).await?;
                action_json(result)
            }
            PaperEvent::Pause { paused, reason } => {
                rt.operator_pause(paused, reason.as_deref());
                json!({"event": "paused", "paused": paused, "reason": reason})
            }
            PaperEvent::NextWakeup { now_ms } => {
                let wakeup = rt.next_wakeup(now_ms)?;
                json!({"event": "next_wakeup", "wakeup": wakeup})
            }
            PaperEvent::AdvanceTime { now_ms } => {
                if now_ms < rt.observation_time() {
                    return Err("paper observation clock moved backwards".into());
                }
                json!({"event": "time_advanced", "at_ms": now_ms})
            }
        };
        Ok(response)
    }
}

fn add_field(response: &mut Value, key: &str, value: Value) -> Result<(), String> {
    response
        .as_object_mut()
        .ok_or("invalid paper response")?
        .insert(key.into(), value);
    Ok(())
}

fn action_json(result: PaperActionResult) -> serde_json::Value {
    match serde_json::to_value(&result) {
        Ok(value) => value,
        Err(error) => serde_json::json!({
            "event_id": result.event_id,
            "serializationError": error.to_string(),
        }),
    }
}
