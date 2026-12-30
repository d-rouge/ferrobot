//! Fill and funding evidence.

use super::*;

impl HyperliquidAdapter {
    /// A zero public funding rate establishes that an absent account payment
    /// for the same market and hour carries no debit or credit.
    pub async fn zero_funding_at(
        &self,
        symbol: &Symbol,
        settlement: Timestamp,
    ) -> Result<bool, ExchangeError> {
        self.validate_symbol(symbol)?;
        let last = settlement.0.saturating_add(FUNDING_SETTLEMENT_OFFSET_MS);
        let rates = self
            .connection
            .funding_rates(&self.market, settlement.0, last)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let mut matching = rates
            .iter()
            .filter(|rate| rate.coin == self.market && (settlement.0..=last).contains(&rate.time));
        Ok(
            matches!((matching.next(), matching.next()), (Some(rate), None) if rate.funding_rate.is_zero()),
        )
    }

    /// A definitive zero fill requires a terminal venue status with the full
    /// original size remaining. An unknown client ID is inconclusive.
    pub async fn order_definitively_unfilled(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<bool, ExchangeError> {
        self.validate_symbol(symbol)?;
        let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
        let status = self
            .connection
            .order_status_by_cloid(self.connection.account(), cloid)
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(status.is_some_and(|update| {
            update.order.coin == self.market && terminal_without_fills(&update)
        }))
    }

    // A canceled order may have aged out of orderStatus. Use the same
    // quantity checks for historical orders, even if fills omit the cloid.
    pub(super) async fn fill_order_status(
        &self,
        oid: Option<u64>,
        cloid: Cloid,
    ) -> Result<Option<hypersdk::hypercore::OrderUpdate<BasicOrder>>, ExchangeError> {
        let account = self.connection.account();
        let status = match oid {
            Some(id) => self.connection.order_status_by_oid(account, id).await,
            None => self.connection.order_status_by_cloid(account, cloid).await,
        }
        .map_err(TransportError::into_exchange_error)?;
        if status.is_some() {
            return Ok(status);
        }
        let history = self
            .connection
            .historical_orders(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(history.into_iter().find(|update| match oid {
            Some(id) => update.order.oid == id,
            None => update.order.cloid == Some(cloid),
        }))
    }

    pub(super) async fn fills_since(
        &self,
        start_time: u64,
    ) -> Result<Vec<VenueFill>, ExchangeError> {
        let mut fills = self
            .fill_pages(start_time, now_ms())
            .await?
            .complete("fill")?;
        fills.retain(|fill| fill.coin == self.market);
        Ok(fills)
    }

    /// Collect public account data independently of the trading journal.
    pub async fn venue_history(
        &self,
        scope: String,
        previous: Option<VenueBoundary>,
    ) -> Result<VenueHistory, ExchangeError> {
        if self.spot.is_some() {
            return Err(invalid("perpetual history required"));
        }
        let account = self.connection.account();
        let state = self
            .connection
            .clearinghouse_state(account)
            .await
            .map_err(TransportError::into_exchange_error)?;
        let end = VenueBoundary {
            at_ms: i64::try_from(state.time).map_err(|_| invalid("invalid venue timestamp"))?,
            size: position_size_from(&state, &self.market).unwrap_or(Decimal::ZERO),
        };
        // Restart with a fresh anchor after a prolonged outage. The gap
        // remains explicit instead of trusting potentially truncated history.
        let start = previous
            .filter(|p| end.at_ms.saturating_sub(p.at_ms) <= 86_400_000)
            .unwrap_or_else(|| end.clone());
        if start.at_ms < 0 || start.at_ms > end.at_ms {
            return Err(invalid("invalid history interval"));
        }
        let mut history = VenueHistory {
            scope,
            start,
            end,
            received_ms: 0,
            fill_pages: 0,
            fills: Vec::new(),
            funding_from_ms: 0,
            funding_pages: 0,
            funding: Vec::new(),
        };
        if history.start != history.end {
            let from = u64::try_from(history.start.at_ms)
                .map_err(|_| invalid("invalid history start"))?
                .saturating_add(1);
            let pages = self.fill_pages(from, state.time).await?;
            history.fill_pages = pages.count;
            let fills = pages.complete("fill")?;
            for fill in fills.into_iter().filter(|fill| fill.coin == self.market) {
                aggregate_fees(&[&fill], None)?;
                if fill.time < from
                    || fill.time > state.time
                    || fill.sz <= Decimal::ZERO
                    || fill.px <= Decimal::ZERO
                {
                    return Err(invalid("invalid history fill"));
                }
                history.fills.push(ReconciliationFill {
                    tid: fill.tid,
                    oid: fill.oid,
                    at_ms: i64::try_from(fill.time).map_err(|_| invalid("invalid fill time"))?,
                    signed_size: if fill.side == Side::Bid {
                        fill.sz
                    } else {
                        -fill.sz
                    },
                    price: fill.px,
                    fee: fill.fee,
                });
            }
            let since = state.time.saturating_sub(86_400_000);
            history.funding_from_ms =
                i64::try_from(since).map_err(|_| invalid("invalid funding start"))?;
            let updates = self.funding_pages(since, state.time).await?;
            // An incomplete range cannot certify coverage.
            if updates.truncated.is_none() {
                history.funding_pages = updates.count;
                history.funding = self.market_funding(updates.rows);
            }
        }
        history.received_ms =
            i64::try_from(now_ms()).map_err(|_| invalid("invalid receipt time"))?;
        Ok(history)
    }

    /// Fills of every market on the account.
    pub(super) async fn fill_pages(
        &self,
        start_time: u64,
        end_time: u64,
    ) -> Result<paging::Pages<VenueFill>, ExchangeError> {
        paging::collect(
            start_time,
            FILL_PAGE_LIMIT,
            |from| async move {
                self.connection
                    .user_fills_by_time(self.connection.account(), from, end_time)
                    .await
                    .map_err(TransportError::into_exchange_error)
            },
            |fill| Ok(fill.time),
            |fill| (fill.tid, fill.oid),
        )
        .await
    }

    /// Funding of every market on the account; they share the page limit.
    pub(super) async fn funding_pages(
        &self,
        start_time: u64,
        end_time: u64,
    ) -> Result<paging::Pages<UserFundingEntry>, ExchangeError> {
        paging::collect(
            start_time,
            INFO_PAGE_LIMIT,
            |from| async move {
                self.connection
                    .user_funding(self.connection.account(), from, end_time)
                    .await
                    .map_err(TransportError::into_exchange_error)
            },
            |update| Ok(update.time),
            |update| (update.time, update.delta.coin.clone()),
        )
        .await
    }

    pub(super) fn market_funding(&self, updates: Vec<UserFundingEntry>) -> Vec<FundingCharge> {
        updates
            .into_iter()
            .filter(|update| update.delta.coin == self.market)
            .map(|update| FundingCharge {
                charge_time: Timestamp(update.time),
                amount: -update.delta.usdc,
            })
            .collect()
    }
}

// A cancellation ends the residual order. It does not erase prior executions.
pub(super) fn terminal_without_fills(
    update: &hypersdk::hypercore::OrderUpdate<BasicOrder>,
) -> bool {
    update.order.orig_sz > Decimal::ZERO
        && update.order.orig_sz == update.order.sz
        && !matches!(
            update.status,
            OrderStatus::Open | OrderStatus::Triggered | OrderStatus::Filled
        )
}

pub(super) fn check_indexed_quantity(
    update: &hypersdk::hypercore::OrderUpdate<BasicOrder>,
    quantity: Decimal,
) -> Result<(), ExchangeError> {
    let order = &update.order;
    if quantity > order.orig_sz || order.sz < Decimal::ZERO || order.sz > order.orig_sz {
        return Err(ExchangeError::Protocol {
            message: format!("inconsistent order quantities for order {}", order.oid),
        });
    }
    let expected = if matches!(update.status, OrderStatus::Filled) {
        order.orig_sz
    } else {
        order
            .orig_sz
            .checked_sub(order.sz)
            .ok_or_else(|| overflow("executed order quantity"))?
    };
    if matches!(update.status, OrderStatus::Open | OrderStatus::Triggered) || quantity < expected {
        return Err(ExchangeError::Transport {
            message: format!(
                "order {} is not final or only {quantity}/{expected} is indexed",
                order.oid
            ),
        });
    }
    Ok(())
}

/// Smallest page size documented for Hyperliquid time-range info replies
/// (observed caps are larger). Any page at least this long may be truncated,
/// so the next page is requested; only a shorter page ends the window.
pub(super) const INFO_PAGE_LIMIT: usize = 500;

/// Rows per `userFillsByTime` reply.
pub(super) const FILL_PAGE_LIMIT: usize = 2000;

pub(super) fn aggregate_fees(
    fills: &[&VenueFill],
    spot: Option<&Spot>,
) -> Result<(Decimal, Decimal, Decimal), ExchangeError> {
    let mut quantity = Decimal::ZERO;
    let mut notional = Decimal::ZERO;
    let mut fee = Decimal::ZERO;
    for fill in fills {
        let token = fill.fee_token.trim();
        let quote = spot.map_or("USDC", |s| s.pair.quote.as_str());
        let fee_in_quote =
            if token.eq_ignore_ascii_case(quote) || (spot.is_none() && token.is_empty()) {
                fill.fee
            } else if spot.is_some_and(|s| s.pair.base == token) {
                fill.fee
                    .checked_mul(fill.px)
                    .ok_or_else(|| overflow("spot fee"))?
            } else {
                return Err(ExchangeError::Protocol {
                    message: format!("unexpected fee token `{token}` on a Hyperliquid fill"),
                });
            };
        quantity = quantity
            .checked_add(fill.sz)
            .ok_or_else(|| overflow("fill quantity"))?;
        let fill_notional = fill
            .px
            .checked_mul(fill.sz)
            .ok_or_else(|| overflow("fill notional"))?;
        notional = notional
            .checked_add(fill_notional)
            .ok_or_else(|| overflow("fill notional"))?;
        fee = fee
            .checked_add(fee_in_quote)
            .ok_or_else(|| overflow("fill fee"))?;
    }
    if quantity.is_zero() {
        return Err(invalid("Hyperliquid fill totals have zero size"));
    }
    Ok((quantity, notional, fee))
}
