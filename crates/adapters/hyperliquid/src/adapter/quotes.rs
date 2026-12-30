//! Order book observations and venue clock checks.

use super::*;

impl HyperliquidAdapter {
    /// The configured venue-clock lead tolerance in milliseconds.
    pub fn max_clock_skew_ms(&self) -> i64 {
        self.max_clock_skew_ms
    }

    /// Latest estimated signed clock skew (`venue - local`, milliseconds),
    /// measured against the midpoint of the request round trip, if any venue
    /// timestamp has been read.
    pub fn clock_skew_ms(&self) -> Option<i64> {
        self.clock_skew_observed
            .load(Ordering::Relaxed)
            .then(|| self.clock_skew_ms.load(Ordering::Relaxed))
    }

    /// Whether the latest venue timestamp lay beyond the configured tolerance
    /// even after allowing for the request round trip. The flag clears when a
    /// later observation is back within tolerance; see
    /// [`clock_skew_alarm_count`](Self::clock_skew_alarm_count) for history.
    pub fn clock_skew_alarm(&self) -> bool {
        self.clock_skew_alarm.load(Ordering::Relaxed)
    }

    /// Latest measured venue lead over the local clock, clamped to
    /// `0..=max_clock_skew_ms`; zero until a venue timestamp is observed.
    pub(crate) fn venue_clock_lead_ms(&self) -> u64 {
        let lead = self
            .clock_skew_ms()
            .unwrap_or(0)
            .clamp(0, self.max_clock_skew_ms);
        u64::try_from(lead).unwrap_or(0)
    }

    /// Number of venue observations that exceeded the clock-skew tolerance
    /// since the adapter was created.
    pub fn clock_skew_alarm_count(&self) -> u64 {
        self.clock_skew_alarm_count.load(Ordering::Relaxed)
    }

    /// Record a venue timestamp observed by a request sent at `sent_ms` and
    /// answered at `received_ms` (local clock). The stored skew is estimated
    /// against the round-trip midpoint. The alarm is raised only when the
    /// venue time lies outside `[sent - max, received + max]`, so network
    /// latency alone never looks like clock skew. A lagging timestamp beyond
    /// that window means either the local clock is ahead or the venue
    /// snapshot itself is stale; both are reported.
    pub(super) fn observe_venue_clock(
        &self,
        venue_time_ms: u64,
        sent_ms: u64,
        received_ms: u64,
    ) -> i64 {
        let (skew, outside) =
            clock_skew_estimate(venue_time_ms, sent_ms, received_ms, self.max_clock_skew_ms);
        self.clock_skew_ms.store(skew, Ordering::Relaxed);
        self.clock_skew_observed.store(true, Ordering::Relaxed);
        let was_alarmed = self.clock_skew_alarm.swap(outside, Ordering::Relaxed);
        if outside {
            self.clock_skew_alarm_count.fetch_add(1, Ordering::Relaxed);
            if !was_alarmed {
                eprintln!(
                    "venue clock skew alarm: venue minus local ~ {skew}ms (round trip {}ms) exceeds max_clock_skew_ms={}",
                    received_ms.saturating_sub(sent_ms),
                    self.max_clock_skew_ms
                );
            }
        } else if was_alarmed {
            eprintln!("venue clock skew back within tolerance: venue minus local ~ {skew}ms");
        }
        skew
    }

    /// The real top-of-book quote. `bid_size`/`ask_size` cover only the
    /// slippage band; the levels carry the full displayed depth.
    pub async fn top_of_book(&self, slippage_bps: f64) -> Result<MarketQuote, ExchangeError> {
        self.top_of_book_quote(slippage_bps)
            .await
            .map(|(quote, _)| quote)
    }

    /// Coalesce live book notifications. Consumers sample a fresh, validated
    /// quote only when they have capacity to run another review.
    pub fn subscribe_book_updates(&self) -> Result<watch::Receiver<u64>, ExchangeError> {
        let (lease, mut incoming) = self
            .connection
            .subscribe(Subscription::L2Book {
                coin: self.market.clone(),
                n_sig_figs: None,
                mantissa: None,
                fast: false,
            })
            .map_err(TransportError::into_exchange_error)?;
        let (sender, receiver) = watch::channel(0);
        tokio::spawn(async move {
            let _lease = lease;
            loop {
                tokio::select! {
                    _ = sender.closed() => return,
                    update = incoming.recv() => match update {
                        Some(Incoming::L2Book(book)) => {
                            sender.send_if_modified(|previous| {
                                if book.time > *previous {
                                    *previous = book.time;
                                    true
                                } else {
                                    false
                                }
                            });
                        }
                        Some(_) => {},
                        None => return,
                    }
                }
            }
        });
        Ok(receiver)
    }

    /// Top-of-book quote plus the venue snapshot timestamp.
    ///
    /// Validates the book identity, freshness, ordering, positive prices and
    /// that the book is neither crossed nor locked.
    /// `bid_size`/`ask_size` cover only the slippage band, while
    /// `bid_levels`/`ask_levels` carry the full displayed depth.
    pub async fn top_of_book_quote(
        &self,
        slippage_bps: f64,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.book_quote(Some(slippage_bps)).await
    }

    /// Full displayed depth for marking the cost of closing an existing position.
    /// Order submission still derives its IOC limit from the configured slippage.
    pub async fn risk_book_quote(&self) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        self.book_quote(None).await
    }

    pub(super) async fn book_quote(
        &self,
        slippage_bps: Option<f64>,
    ) -> Result<(MarketQuote, Timestamp), ExchangeError> {
        let sent = now_ms();
        let book = self
            .connection
            .l2_book(&self.market)
            .await
            .map_err(TransportError::into_exchange_error)?;

        if book.coin != self.market {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "l2Book returned coin `{}` for requested {}",
                    book.coin, self.market
                ),
            });
        }
        let now = now_ms();
        if book.time == 0 {
            return Err(ExchangeError::Protocol {
                message: "Hyperliquid book timestamp is unverified".into(),
            });
        }
        self.observe_venue_clock(book.time, sent, now);
        let lead = clamp_i64(i128::from(book.time) - i128::from(now));
        if lead > self.max_clock_skew_ms {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "Hyperliquid book timestamp leads the local clock by {lead}ms (max {}ms)",
                    self.max_clock_skew_ms
                ),
            });
        }
        if self.quote_max_age > Duration::ZERO {
            let age = now.saturating_sub(book.time);
            let max_age = u64::try_from(self.quote_max_age.as_millis()).unwrap_or(u64::MAX);
            if age > max_age {
                return Err(ExchangeError::Transport {
                    message: format!(
                        "stale Hyperliquid book for {}: {age}ms old (max {max_age}ms)",
                        self.market
                    ),
                });
            }
        }

        let parse = |levels: &[VenueBookLevel]| -> Vec<(Decimal, Decimal)> {
            levels.iter().map(|level| (level.px, level.sz)).collect()
        };
        let bid = parse(book.bids());
        let ask = parse(book.asks());
        validate_book_side(&bid, true)?;
        validate_book_side(&ask, false)?;

        let best_bid =
            bid.first()
                .map(|(price, _)| *price)
                .ok_or_else(|| ExchangeError::MalformedInput {
                    message: "empty Hyperliquid bid book".to_string(),
                })?;
        let best_ask =
            ask.first()
                .map(|(price, _)| *price)
                .ok_or_else(|| ExchangeError::MalformedInput {
                    message: "empty Hyperliquid ask book".to_string(),
                })?;
        if best_bid >= best_ask {
            return Err(ExchangeError::Protocol {
                message: format!(
                    "crossed or locked Hyperliquid book: bid {best_bid} >= ask {best_ask}"
                ),
            });
        }

        let (bid_size, ask_size) = if let Some(slippage_bps) = slippage_bps {
            let slippage = Decimal::from_f64_retain(slippage_bps / 10_000.0)
                .filter(|slippage| *slippage >= Decimal::ZERO)
                .ok_or_else(|| invalid("invalid slippage band"))?;
            let bid_limit = best_bid
                .checked_mul(
                    Decimal::ONE
                        .checked_sub(slippage)
                        .ok_or_else(|| overflow("bid slippage band"))?,
                )
                .ok_or_else(|| overflow("bid limit"))?;
            let ask_limit = best_ask
                .checked_mul(
                    Decimal::ONE
                        .checked_add(slippage)
                        .ok_or_else(|| overflow("ask slippage band"))?,
                )
                .ok_or_else(|| overflow("ask limit"))?;
            let bid_in_band: Vec<(Decimal, Decimal)> = bid
                .iter()
                .copied()
                .filter(|(price, _)| *price >= bid_limit)
                .collect();
            let ask_in_band: Vec<(Decimal, Decimal)> = ask
                .iter()
                .copied()
                .filter(|(price, _)| *price <= ask_limit)
                .collect();
            (sum_sizes(&bid_in_band)?, sum_sizes(&ask_in_band)?)
        } else {
            (sum_sizes(&bid)?, sum_sizes(&ask)?)
        };

        Ok((
            MarketQuote {
                bid: best_bid,
                ask: best_ask,
                bid_size,
                ask_size,
                bid_levels: Some(
                    bid.iter()
                        .map(|(price, size)| DomainBookLevel {
                            price: *price,
                            size: *size,
                        })
                        .collect(),
                ),
                ask_levels: Some(
                    ask.iter()
                        .map(|(price, size)| DomainBookLevel {
                            price: *price,
                            size: *size,
                        })
                        .collect(),
                ),
            },
            Timestamp(book.time),
        ))
    }
}

pub(super) fn validate_book_side(
    levels: &[(Decimal, Decimal)],
    bids: bool,
) -> Result<(), ExchangeError> {
    let mut previous: Option<Decimal> = None;
    for (price, size) in levels {
        if *price <= Decimal::ZERO || *size < Decimal::ZERO {
            return Err(ExchangeError::Protocol {
                message: format!("invalid Hyperliquid book level price={price} size={size}"),
            });
        }
        if let Some(previous) = previous {
            let ordered = if bids {
                *price < previous
            } else {
                *price > previous
            };
            if !ordered {
                return Err(ExchangeError::Protocol {
                    message: "Hyperliquid book levels are not ordered".to_string(),
                });
            }
        }
        previous = Some(*price);
    }
    Ok(())
}

/// Estimate `venue - local` against the round-trip midpoint and report whether
/// the venue time lies outside `[sent - max, received + max]`, i.e. beyond the
/// tolerance even after allowing for the full request round trip.
pub(super) fn clock_skew_estimate(
    venue_time_ms: u64,
    sent_ms: u64,
    received_ms: u64,
    max_clock_skew_ms: i64,
) -> (i64, bool) {
    let sent = i128::from(sent_ms.min(received_ms));
    let received = i128::from(received_ms);
    let venue = i128::from(venue_time_ms);
    let midpoint = sent + (received - sent) / 2;
    let max = i128::from(max_clock_skew_ms.max(0));
    (
        clamp_i64(venue - midpoint),
        venue > received + max || venue < sent - max,
    )
}

pub(super) fn clamp_i64(value: i128) -> i64 {
    i64::try_from(value).unwrap_or(if value < 0 { i64::MIN } else { i64::MAX })
}

pub(super) fn sum_sizes(levels: &[(Decimal, Decimal)]) -> Result<Decimal, ExchangeError> {
    levels.iter().try_fold(Decimal::ZERO, |acc, (_, size)| {
        acc.checked_add(*size).ok_or_else(|| overflow("book depth"))
    })
}
