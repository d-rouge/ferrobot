//! Building, submitting and settling signed order actions.

use super::*;

impl HyperliquidAdapter {
    /// Sign and submit an action, returning the venue response statuses.
    pub(super) async fn submit(&self, action: Action) -> Result<OkResponse, ExchangeError> {
        self.ensure_identity().await?;
        let request = self
            .connection
            .sign(action)
            .map_err(TransportError::into_exchange_error)?;
        match self
            .connection
            .send_action(request)
            .await
            .map_err(TransportError::into_exchange_error)?
        {
            Response::Ok(ok) => Ok(ok),
            Response::Err(message) => Err(TransportError::Venue { message }.into_exchange_error()),
        }
    }

    /// Submit an order batch and return the per-order statuses.
    pub(super) async fn submit_orders(
        &self,
        batch: BatchOrder,
    ) -> Result<Vec<OrderResponseStatus>, WriteError> {
        self.ensure_identity().await.map_err(WriteError::Refused)?;
        let request = self
            .connection
            .sign(Action::Order(batch))
            .map_err(|error| WriteError::Refused(error.into_exchange_error()))?;
        match self
            .connection
            .send_action(request)
            .await
            .map_err(TransportError::into_write_error)?
        {
            Response::Ok(OkResponse::Order { statuses }) => Ok(statuses),
            Response::Ok(other) => Err(WriteError::unknown(format!(
                "unexpected Hyperliquid order response: {other:?}"
            ))),
            Response::Err(message) => Err(self.venue_refusal(message)),
        }
    }

    /// The venue answered an order with an explicit refusal.
    pub(super) fn venue_refusal(&self, message: String) -> WriteError {
        self.connection.note_venue_error(&message);
        TransportError::Venue { message }.into_write_error()
    }

    /// Validate and build one IOC order. Nothing is submitted.
    pub(super) async fn ioc_batch(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: &ClientOrderId,
    ) -> Result<BatchOrder, ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        let price = spec.ioc_limit_price(direction, quote, self.slippage_bps)?;
        let size =
            quantity.round_dp_with_strategy(u32::from(spec.sz_decimals), RoundingStrategy::ToZero);
        if size <= Decimal::ZERO {
            return Err(invalid("order quantity rounds to zero"));
        }
        if let Some(spot) = &self.spot {
            if reduce_only
                || direction == Direction::Short
                    && size > self.spot_available(&spot.pair.base).await?
            {
                return Err(invalid(
                    "spot requires a cash buy or a sell within available inventory; no reduce-only",
                ));
            }
        }
        let cloid = parse_cloid(&client_order_id.0).map_err(TransportError::into_exchange_error)?;
        Ok(BatchOrder {
            orders: vec![OrderRequest {
                asset: spec.asset,
                is_buy: direction == Direction::Long,
                limit_px: price,
                sz: size,
                reduce_only,
                order_type: OrderTypePlacement::Limit {
                    tif: TimeInForce::Ioc,
                },
                cloid,
            }],
            grouping: OrderGrouping::Na,
            builder: None,
        })
    }

    /// Validate and build the protective trigger batch. Nothing is submitted.
    pub(super) async fn protection_batch(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionBatch, ExchangeError> {
        self.validate_symbol(symbol)?;
        if self.spot.is_some() {
            return Err(invalid("native reduce-only TP/SL requires a perpetual"));
        }
        let spec = *self.resolve_market().await?;
        if size_decimals != spec.sz_decimals {
            return Err(ExchangeError::MalformedInput {
                message: format!(
                    "protection size precision {size_decimals} does not match the venue's {} for {}",
                    spec.sz_decimals, self.market
                ),
            });
        }
        let closing_side = direction == Direction::Short;
        let size =
            quantity.round_dp_with_strategy(u32::from(spec.sz_decimals), RoundingStrategy::ToZero);
        if size <= Decimal::ZERO {
            return Err(invalid("protection quantity rounds to zero"));
        }
        let round_trigger = |price| spec.protection_trigger(direction, price);
        let stop_price = round_trigger(request.stop.price)?;
        let stop_id = request.stop.client_order_id.unwrap_or_else(|| {
            ClientOrderId::new(crate::client_order_id(&format!("{trade_id}:stop")))
        });
        let target = request
            .target
            .map(|target| {
                let price = round_trigger(target.price)?;
                if price == stop_price {
                    return Err(invalid(
                        "stop and target coincide after venue price rounding",
                    ));
                }
                if (closing_side && price > stop_price) || (!closing_side && price < stop_price) {
                    return Err(invalid(
                        "stop and target are on the wrong side of each other for this direction",
                    ));
                }
                let id = target.client_order_id.unwrap_or_else(|| {
                    ClientOrderId::new(crate::client_order_id(&format!("{trade_id}:target")))
                });
                if id == stop_id {
                    return Err(invalid(
                        "stop and target must have distinct client order ids",
                    ));
                }
                Ok((price, id))
            })
            .transpose()?;

        let trigger = |tpsl: TpSl, price: Decimal, id: &ClientOrderId| {
            let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
            Ok::<OrderRequest, ExchangeError>(OrderRequest {
                asset: spec.asset,
                is_buy: closing_side,
                limit_px: price,
                sz: size,
                reduce_only: true,
                order_type: OrderTypePlacement::Trigger {
                    is_market: true,
                    trigger_px: price,
                    tpsl,
                },
                cloid,
            })
        };

        let mut orders = vec![trigger(TpSl::Sl, stop_price, &stop_id)?];
        if let Some((price, id)) = &target {
            orders.push(trigger(TpSl::Tp, *price, id)?);
        }
        Ok(ProtectionBatch {
            batch: BatchOrder {
                orders,
                grouping: OrderGrouping::PositionTpsl,
                builder: None,
            },
            stop: (stop_price, stop_id),
            target,
        })
    }

    /// All open orders on the account (main DEX), across markets.
    pub(super) async fn all_open_orders(&self) -> Result<Vec<BasicOrder>, ExchangeError> {
        self.connection
            .open_orders(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)
    }

    /// Resolve the asset index of a coin from the venue metadata.
    pub(super) async fn asset_index_for(&self, coin: &str) -> Result<usize, ExchangeError> {
        if coin.starts_with('@') || coin.contains('/') {
            return self
                .spots()
                .await?
                .into_iter()
                .find(|spot| spot.coin == coin)
                .map(|spot| spot.spec.asset)
                .ok_or_else(|| invalid("unknown spot asset"));
        }
        Ok(self.perp_spec(coin).await?.asset)
    }

    /// Fail if any of the target venue order ids is still open.
    pub(super) async fn wait_orders_gone(&self, targets: &[u64]) -> Result<(), ExchangeError> {
        let mut remaining = Vec::new();
        for _ in 0..10 {
            let open = self.all_open_orders().await?;
            remaining = targets
                .iter()
                .copied()
                .filter(|oid| open.iter().any(|order| order.oid == *oid))
                .collect();
            if remaining.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        Err(ExchangeError::Transport {
            message: format!("orders still open after cancellation: {remaining:?}"),
        })
    }

    /// Fail if any of the client order ids is still open or live.
    pub(super) async fn wait_cloids_finished(&self, cloids: &[Cloid]) -> Result<(), ExchangeError> {
        let mut remaining = Vec::new();
        for _ in 0..10 {
            remaining.clear();
            for cloid in cloids {
                if let Some(update) = self
                    .connection
                    .order_status_by_cloid(self.connection.account(), *cloid)
                    .await
                    .map_err(TransportError::into_exchange_error)?
                {
                    if !update.status.is_finished() {
                        remaining.push(format!("{cloid}"));
                    }
                }
            }
            if remaining.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        Err(ExchangeError::Transport {
            message: format!("orders still live after cancellation: {remaining:?}"),
        })
    }
}

/// Protective orders ready to submit, with the rounded triggers to verify.
pub(super) struct ProtectionBatch {
    pub(super) batch: BatchOrder,
    pub(super) stop: (Decimal, ClientOrderId),
    pub(super) target: Option<(Decimal, ClientOrderId)>,
}

pub(super) fn validate_cancel_statuses(
    statuses: &[OrderResponseStatus],
    expected: usize,
    context: &str,
) -> Result<Option<String>, ExchangeError> {
    if statuses.len() != expected {
        return Err(ExchangeError::Protocol {
            message: format!(
                "{context}: expected {expected} cancel statuses, got {}",
                statuses.len()
            ),
        });
    }
    Ok(statuses.iter().find_map(|status| match status {
        OrderResponseStatus::Error(reason) => Some(reason.clone()),
        _ => None,
    }))
}

pub(super) fn merge_cancel_error(
    error: ExchangeError,
    status_error: Option<String>,
) -> ExchangeError {
    match status_error {
        Some(reason) => ExchangeError::Transport {
            message: format!("{error}; venue: {reason}"),
        },
        None => error,
    }
}
