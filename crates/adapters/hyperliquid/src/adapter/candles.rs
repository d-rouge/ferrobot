//! Closed candles with gap filling after a reconnect.

use super::*;

impl HyperliquidAdapter {
    /// Subscribe to closed candles with explicit readiness and gap recovery.
    ///
    /// The stream is contiguous: an initial `candleSnapshot` seeds the series,
    /// a live gap or a reconnect is filled from `candleSnapshot`, and a gap
    /// that cannot be resolved closes the stream and reports
    /// [`MarketDataState::Degraded`] instead of delivering a silent hole.
    pub async fn subscribe_candles_with_state(
        &self,
        symbol: &Symbol,
        timeframe: Timeframe,
    ) -> Result<(mpsc::Receiver<Candle>, watch::Receiver<MarketDataState>), ExchangeError> {
        self.validate_symbol(symbol)?;
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(ExchangeError::MalformedInput {
                message: "subscribe_candles must be called inside a Tokio runtime".to_string(),
            });
        }
        let (interval, duration_ms) = candle_interval(&timeframe)?;

        let subscription = Subscription::Candle {
            coin: self.market.clone(),
            interval: timeframe.0.clone(),
        };
        let (lease, incoming) = self
            .connection
            .subscribe(subscription)
            .map_err(TransportError::into_exchange_error)?;
        let connection_state = self.connection.state_receiver();
        let (sender, receiver) = mpsc::channel(64);
        let (state_tx, state_rx) = watch::channel(MarketDataState::Connecting);
        let connection = self.connection.clone();
        let market = self.market.clone();
        let symbol = symbol.clone();
        let timeframe = timeframe.clone();

        tokio::spawn(async move {
            run_candle_stream(
                connection,
                market,
                symbol,
                timeframe,
                interval,
                duration_ms,
                lease,
                incoming,
                connection_state,
                sender,
                state_tx,
            )
            .await;
        });

        Ok((receiver, state_rx))
    }

    /// The last `bars` closed candles, oldest first and without holes. The
    /// stream starts with a few candles only, too few to warm up indicators.
    pub async fn closed_candles(
        &self,
        symbol: &Symbol,
        timeframe: &Timeframe,
        bars: u64,
    ) -> Result<Vec<Candle>, ExchangeError> {
        self.validate_symbol(symbol)?;
        let (interval, duration_ms) = candle_interval(timeframe)?;
        let now = now_ms();
        let from = now.saturating_sub(duration_ms.saturating_mul(bars.saturating_add(1)));
        let mut candles = self
            .connection
            .candle_snapshot(&self.market, interval, from, now)
            .await
            .map_err(TransportError::into_exchange_error)?;
        candles.retain(|candle| candle.open_time >= from && candle.close_time <= now);
        candles.sort_by_key(|candle| candle.open_time);
        let mut previous = None;
        for candle in &candles {
            validate_bar(candle, &self.market, timeframe, duration_ms)?;
            if previous
                .is_some_and(|open: u64| open.saturating_add(duration_ms) != candle.open_time)
            {
                return Err(ExchangeError::Protocol {
                    message: format!("candle history has a gap before {}", candle.open_time),
                });
            }
            previous = Some(candle.open_time);
        }
        Ok(candles
            .into_iter()
            .map(|candle| domain_candle(symbol, timeframe, candle))
            .collect())
    }
}

pub(super) fn candle_interval(
    timeframe: &Timeframe,
) -> Result<(CandleInterval, u64), ExchangeError> {
    let interval: CandleInterval = timeframe
        .0
        .parse()
        .map_err(|_| invalid("invalid candle interval"))?;
    if matches!(interval, CandleInterval::OneMonth) {
        return Err(invalid("calendar months are not fixed-duration bars"));
    }
    let step = u64::try_from(interval.to_duration().as_millis())
        .map_err(|_| invalid("candle interval overflow"))?;
    Ok((interval, step))
}

pub(super) fn validate_bar(
    bar: &hypersdk::hypercore::types::Candle,
    market: &str,
    timeframe: &Timeframe,
    step: u64,
) -> Result<(), ExchangeError> {
    let duration = bar.close_time.checked_sub(bar.open_time);
    if bar.coin != market
        || bar.interval != timeframe.0
        || !(duration == Some(step - 1) || duration == Some(step))
        || bar.low <= Decimal::ZERO
        || bar.high < bar.open.max(bar.close)
        || bar.low > bar.open.min(bar.close)
        || bar.volume < Decimal::ZERO
    {
        return Err(ExchangeError::Protocol {
            message: "invalid candle provenance, duration or OHLCV".into(),
        });
    }
    Ok(())
}

#[async_trait]
impl MarketDataStream for HyperliquidAdapter {
    async fn subscribe_candles(
        &self,
        symbol: &Symbol,
        timeframe: Timeframe,
    ) -> Result<mpsc::Receiver<Candle>, ExchangeError> {
        self.subscribe_candles_with_state(symbol, timeframe)
            .await
            .map(|(receiver, _)| receiver)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_candle_stream(
    connection: HyperliquidConnection,
    market: String,
    symbol: Symbol,
    timeframe: Timeframe,
    interval: CandleInterval,
    duration_ms: u64,
    lease: SubscriptionLease,
    mut incoming: mpsc::Receiver<Incoming>,
    mut connection_state: watch::Receiver<ConnectionState>,
    sender: mpsc::Sender<Candle>,
    state: watch::Sender<MarketDataState>,
) {
    // The lease keeps the venue subscription alive; dropping it unsubscribes.
    let _lease = lease;
    let mut last_open: Option<u64> = None;
    let mut needs_resync = true;
    let mut connects = connection.health().connects;

    loop {
        if needs_resync {
            let _ = state.send(MarketDataState::GapFilling);
            let to = now_ms();
            let expected_last = last_open.map(|last| {
                let elapsed = to.saturating_sub(last) / duration_ms;
                last.saturating_add(elapsed.saturating_sub(1).saturating_mul(duration_ms))
            });
            if let Err(error) = resync_candles(
                &connection,
                &market,
                interval,
                duration_ms,
                last_open,
                to,
                expected_last,
                &mut last_open,
                &symbol,
                &timeframe,
                &sender,
            )
            .await
            {
                let _ = state.send(MarketDataState::Degraded(error));
                return;
            }
            needs_resync = false;
            connects = connection.health().connects;
            let _ = state.send(MarketDataState::Live);
        }

        tokio::select! {
            _ = sender.closed() => return,
            changed = connection_state.changed() => {
                if changed.is_err() {
                    return;
                }
                if *connection_state.borrow_and_update() == ConnectionState::Disconnected {
                    let _ = state.send(MarketDataState::Connecting);
                } else if connection.health().connects != connects {
                    needs_resync = true;
                }
            }
            message = incoming.recv() => {
                let Some(message) = message else {
                    return;
                };
                let Incoming::Candle(candle) = message else {
                    continue;
                };
                if let Err(error) = validate_bar(&candle, &market, &timeframe, duration_ms) {
                    let _ = state.send(MarketDataState::Degraded(error.to_string()));
                    return;
                }
                if candle.close_time > now_ms() {
                    if last_open.is_some_and(|last| candle.open_time > last.saturating_add(duration_ms)) {
                        needs_resync = true;
                    }
                    continue;
                }
                if let Some(last) = last_open {
                    let expected = last.saturating_add(duration_ms);
                    if candle.open_time < expected {
                        continue;
                    }
                    if candle.open_time > expected {
                        let _ = state.send(MarketDataState::GapFilling);
                        let expected_last = candle.open_time.saturating_sub(duration_ms);
                        if let Err(error) = resync_candles(
                            &connection,
                            &market,
                            interval,
                            duration_ms,
                            last_open,
                            candle.open_time.saturating_sub(1),
                            Some(expected_last),
                            &mut last_open,
                            &symbol,
                            &timeframe,
                            &sender,
                        )
                        .await
                        {
                            let _ = state.send(MarketDataState::Degraded(error));
                            return;
                        }
                        let _ = state.send(MarketDataState::Live);
                    }
                }
                let open_time = candle.open_time;
                if sender
                    .send(domain_candle(&symbol, &timeframe, candle))
                    .await
                    .is_err()
                {
                    return;
                }
                last_open = Some(open_time);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resync_candles(
    connection: &HyperliquidConnection,
    market: &str,
    interval: CandleInterval,
    duration_ms: u64,
    last_open: Option<u64>,
    to: u64,
    expected_last: Option<u64>,
    last: &mut Option<u64>,
    symbol: &Symbol,
    timeframe: &Timeframe,
    sender: &mpsc::Sender<Candle>,
) -> Result<(), String> {
    let from = match last_open {
        Some(open) => open.saturating_add(duration_ms),
        None => to.saturating_sub(duration_ms.saturating_mul(5)),
    };
    if last_open.is_some() && last_open == expected_last {
        return Ok(());
    }
    if from > to {
        return match expected_last {
            Some(expected) => Err(format!("candle snapshot cannot cover {expected}")),
            None => Ok(()),
        };
    }
    let candles = connection
        .candle_snapshot(market, interval, from, to)
        .await
        .map_err(|error| error.to_string())?;
    let now = now_ms();
    let mut bars: Vec<_> = candles
        .into_iter()
        .filter(|candle| {
            candle.open_time >= from && candle.open_time <= to && candle.close_time <= now
        })
        .collect();
    bars.sort_by_key(|candle| candle.open_time);

    for candle in bars {
        validate_bar(&candle, market, timeframe, duration_ms).map_err(|error| error.to_string())?;
        if let Some(previous) = *last {
            let expected = previous.saturating_add(duration_ms);
            if candle.open_time > expected {
                return Err(format!("unresolved candle gap before {}", candle.open_time));
            }
            if candle.open_time < expected {
                continue;
            }
        }
        let open_time = candle.open_time;
        if sender
            .send(domain_candle(symbol, timeframe, candle))
            .await
            .is_err()
        {
            return Err("candle consumer dropped".to_string());
        }
        *last = Some(open_time);
    }

    if let Some(expected) = expected_last {
        match *last {
            Some(value) if value >= expected => {}
            _ => return Err(format!("candle snapshot did not cover through {expected}")),
        }
    }
    Ok(())
}

pub(super) fn domain_candle(
    symbol: &Symbol,
    timeframe: &Timeframe,
    candle: hypersdk::hypercore::types::Candle,
) -> Candle {
    Candle {
        symbol: symbol.clone(),
        timeframe: timeframe.clone(),
        open_time: Timestamp(candle.open_time),
        close_time: Timestamp(candle.close_time),
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: candle.volume,
        source: PriceSource("hyperliquid".to_string()),
        observed_at: Timestamp(now_ms()),
    }
}
