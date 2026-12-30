//! The broker-neutral execution port.

use super::*;

#[async_trait]
impl ExecutionClient for HyperliquidAdapter {
    fn broker_name(&self) -> &'static str {
        "hyperliquid"
    }

    async fn prepare_market(
        &self,
        symbol: &Symbol,
        leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        if !leverage.fract().is_zero() {
            return Err(invalid("leverage must be an integer"));
        }
        let leverage = leverage.to_u32().unwrap_or(0);
        if leverage < 1 || u64::from(leverage) > spec.max_leverage {
            return Err(invalid(format!(
                "Leverage must be between 1 and {}x for {}",
                spec.max_leverage, self.market
            )));
        }
        if self.spot.is_some() {
            return Ok(spec.sz_decimals);
        }
        self.submit(Action::UpdateLeverage(UpdateLeverage {
            asset: spec.asset,
            is_cross: false,
            leverage,
        }))
        .await?;
        Ok(spec.sz_decimals)
    }

    async fn available_usd(&self) -> Result<Decimal, ExchangeError> {
        if let Some(spot) = &self.spot {
            if spot.pair.quote != "USDC" {
                return Err(invalid("spot quote balance is not USD-denominated"));
            }
            return self.spot_available(&spot.pair.quote).await;
        }
        Ok(self.load_account().await?.1.withdrawable)
    }

    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        self.validate_symbol(symbol)?;
        if let Some(spot) = &self.spot {
            return self.spot_available(&spot.pair.base).await;
        }
        let state = self
            .connection
            .clearinghouse_state(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(position_size_from(&state, &self.market).unwrap_or(Decimal::ZERO))
    }

    async fn get_account_state(&self) -> Result<AccountState, ExchangeError> {
        let (state, figures) = self.load_account().await?;
        Ok(AccountState {
            equity: figures.equity,
            available_margin: figures.available_margin,
            used_margin: figures.used_margin,
            withdrawable: figures.withdrawable,
            unrealized_pnl: figures.unrealized_pnl,
            open_positions: positions_from(&state)?,
        })
    }

    async fn get_positions(&self) -> Result<Vec<Position>, ExchangeError> {
        self.ensure_no_hip3_exposure().await?;
        let state = self
            .connection
            .clearinghouse_state(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        positions_from(&state)
    }

    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        // The tick depends on the price level (5 significant figures); use the
        // current mid when available and fall back to the decimal cap.
        let tick_size = self
            .connection
            .all_mids()
            .await
            .ok()
            .and_then(|mids| mids.get(&self.market).copied())
            .and_then(|mid| spec.table.tick_for(mid))
            .unwrap_or(spec.tick_size);
        Ok(InstrumentInfo {
            tick_size,
            step_size: spec.step_size,
            size_decimals: spec.sz_decimals,
            min_order_size: spec.step_size,
            max_leverage: Decimal::from(spec.max_leverage),
            min_order_value_usd: Decimal::from(10),
        })
    }

    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError> {
        let batch = self
            .ioc_batch(
                symbol,
                direction,
                quote,
                quantity,
                reduce_only,
                &client_order_id,
            )
            .await
            .map_err(WriteError::Refused)?;
        let statuses = self.submit_orders(batch).await?;

        match statuses.first() {
            Some(OrderResponseStatus::Filled {
                total_sz,
                avg_px,
                oid,
            }) => Ok(Fill {
                order_id: *oid,
                client_order_id: Some(client_order_id),
                price: *avg_px,
                quantity: *total_sz,
                // The IOC acknowledgement carries no fee; the indexed fill is
                // reconciled later via `order_fills`/`find_order_fills`.
                fee: None,
                realized_pnl: None,
            }),
            // Without a fill or a refusal the order may still execute.
            Some(OrderResponseStatus::Resting { oid, .. }) => Err(WriteError::unknown(format!(
                "Hyperliquid IOC order {oid} rested instead of filling"
            ))),
            Some(OrderResponseStatus::Error(reason)) => Err(self.venue_refusal(reason.clone())),
            Some(other) => Err(WriteError::unknown(format!(
                "Hyperliquid order was not filled: {other:?}"
            ))),
            None => Err(WriteError::unknown("Hyperliquid returned no order status")),
        }
    }

    async fn order_fills(
        &self,
        order_id: u64,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<FillTotals, ExchangeError> {
        let cloid = parse_cloid(&client_order_id.0).map_err(TransportError::into_exchange_error)?;
        let fills = self.fills_since(start_time.0).await?;
        let matching: Vec<&VenueFill> = fills
            .iter()
            .filter(|fill| fill.oid == order_id || fill.cloid == Some(cloid))
            .collect();
        let status = self.fill_order_status(Some(order_id), cloid).await?;

        if matching.is_empty() {
            if status.as_ref().is_some_and(terminal_without_fills) {
                return Err(invalid(format!(
                    "Hyperliquid order {order_id} has no fills"
                )));
            }
            return Err(ExchangeError::Transport {
                message: format!("Hyperliquid order {order_id} fills are not indexed yet"),
            });
        }

        let (quantity, notional, fee) = aggregate_fees(&matching, self.spot.as_ref())?;
        if let Some(update) = &status {
            check_indexed_quantity(update, quantity)?;
        }
        let price = notional
            .checked_div(quantity)
            .ok_or_else(|| overflow("fill average price"))?;
        Ok(FillTotals {
            order_id,
            price,
            quantity,
            fee,
        })
    }

    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError> {
        const EVIDENCE_WINDOW_MS: u64 = 24 * 60 * 60 * 1000;
        let cloid = parse_cloid(&client_order_id.0).map_err(TransportError::into_exchange_error)?;
        let fills = self.fills_since(start_time.0).await?;
        let status = self.fill_order_status(None, cloid).await?;

        let mut matching: Vec<&VenueFill> = fills
            .iter()
            .filter(|fill| fill.cloid == Some(cloid))
            .collect();
        if !matching.is_empty() {
            // Some fills for the same order may omit the cloid; include them
            // through the venue order id.
            let oids: std::collections::HashSet<u64> =
                matching.iter().map(|fill| fill.oid).collect();
            matching = fills
                .iter()
                .filter(|fill| fill.cloid == Some(cloid) || oids.contains(&fill.oid))
                .collect();
        }
        // Older fills may carry only the venue order id.
        if matching.is_empty() {
            if let Some(update) = &status {
                let oid = update.order.oid;
                matching = fills.iter().filter(|fill| fill.oid == oid).collect();
            }
        }

        if matching.is_empty() {
            return match &status {
                Some(update) if terminal_without_fills(update) => Ok(None),
                Some(_) => Err(ExchangeError::Transport {
                    message: format!("order {client_order_id} is not final or its fills are not indexed yet"),
                }),
                None if now_ms().saturating_sub(start_time.0) <= EVIDENCE_WINDOW_MS => Ok(None),
                None => Err(ExchangeError::Transport {
                    message: format!("order {client_order_id} is outside the retained history window; fill evidence is unavailable"),
                }),
            };
        }

        let (quantity, notional, fee) = aggregate_fees(&matching, self.spot.as_ref())?;
        if let Some(update) = &status {
            check_indexed_quantity(update, quantity)?;
        }
        let mut order_ids: Vec<u64> = Vec::new();
        for fill in &matching {
            if !order_ids.contains(&fill.oid) {
                order_ids.push(fill.oid);
            }
        }
        let realized_pnl = matching.iter().try_fold(Decimal::ZERO, |acc, fill| {
            acc.checked_add(fill.closed_pnl)
                .ok_or_else(|| overflow("realized pnl"))
        })?;
        Ok(Some(ClientOrderFill {
            fill_ids: matching.iter().map(|fill| fill.tid).collect(),
            client_order_id,
            order_ids,
            price: notional
                .checked_div(quantity)
                .ok_or_else(|| overflow("fill average price"))?,
            quantity,
            fee,
            realized_pnl: Some(realized_pnl),
            last_filled_at: matching.iter().map(|fill| Timestamp(fill.time)).max(),
        }))
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        self.validate_symbol(symbol)?;
        let orders = self
            .connection
            .open_orders(self.connection.account())
            .await
            .map_err(TransportError::into_exchange_error)?;
        Ok(orders
            .into_iter()
            .filter(|order| order.coin == self.market)
            .map(|order| OpenOrderSnapshot {
                // Orders without a client id still belong in the inventory;
                // cancellation works by venue order id.
                client_order_id: order
                    .cloid
                    .map(|cloid| ClientOrderId::new(format!("{cloid}")))
                    .unwrap_or_else(|| ClientOrderId::new(String::new())),
                order_id: order.oid,
                coin: order.coin,
                side: order_side(order.side),
                size: order.sz,
                reduce_only: order.reduce_only,
                is_trigger: order.is_trigger.unwrap_or(false),
                trigger_price: order.trigger_px,
                // Carried verbatim from the venue. Hyperliquid currently
                // reports `isPositionTpsl: false` for API-created
                // `positionTpsl` orders (confirmed on testnet), so
                // protection is identified by cloid + trigger + reduce-only.
                is_position_tpsl: order.is_position_tpsl.unwrap_or(false),
            })
            .collect())
    }

    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        let ProtectionBatch {
            batch,
            stop: (stop_price, stop_id),
            target,
        } = self
            .protection_batch(
                symbol,
                direction,
                quantity,
                request,
                size_decimals,
                trade_id,
            )
            .await
            .map_err(WriteError::Refused)?;
        let legs = batch.orders.len();
        let statuses = self.submit_orders(batch).await?;

        let refusal = statuses
            .iter()
            .enumerate()
            .find_map(|(index, status)| match status {
                OrderResponseStatus::Error(reason) => {
                    let leg = if index == 0 { "stop" } else { "target" };
                    Some(format!(
                        "protection {leg} leg rejected: {reason} (stop {stop_id})"
                    ))
                }
                _ => None,
            });
        if let Some(message) = refusal {
            // A refusal is definitive only if no other leg can be resting.
            return Err(if statuses.iter().all(OrderResponseStatus::is_err) {
                self.venue_refusal(message)
            } else {
                WriteError::unknown(message)
            });
        }
        if statuses.len() != legs {
            return Err(WriteError::unknown(format!(
                "protection batch returned {} statuses for {legs} orders (stop {stop_id})",
                statuses.len()
            )));
        }
        // The orders are live from here on: a failed read leaves them unverified.
        let unverified = |error: ExchangeError| {
            WriteError::unknown(format!(
                "protection submitted but unverified: {error} (stop {stop_id})"
            ))
        };
        let executed: Vec<_> = statuses
            .iter()
            .zip(["stop", "target"])
            .filter(|(status, _)| matches!(status, OrderResponseStatus::Filled { .. }))
            .map(|(_, leg)| leg)
            .collect();
        if !executed.is_empty() {
            let position = self.position_size(symbol).await.map_err(unverified)?;
            return Err(WriteError::unknown(format!(
                "protection leg(s) {executed:?} executed immediately; position={position}; reconcile stop {stop_id}"
            )));
        }

        // Verify that each requested trigger is resting.
        let mut visible = false;
        for _ in 0..10 {
            let open = self.open_orders(symbol).await.map_err(unverified)?;
            let resting = |price, id: &ClientOrderId| {
                open.iter().any(|order| {
                    order.client_order_id == *id
                        && order.reduce_only
                        && order.is_trigger
                        && order.trigger_price == Some(price)
                        && order.side == order_side(protection_side(direction))
                })
            };
            visible = resting(stop_price, &stop_id)
                && target
                    .as_ref()
                    .is_none_or(|(price, id)| resting(*price, id));
            if visible {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        if !visible {
            return Err(WriteError::unknown(format!(
                "protection accepted but not visible yet (stop {stop_id})"
            )));
        }

        Ok(ProtectionOrderIds {
            stop: stop_id,
            target: target.map(|(_, id)| id),
        })
    }

    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, ExchangeError> {
        self.validate_symbol(symbol)?;
        let mut wanted = Vec::with_capacity(client_order_ids.len());
        let mut by_oid = std::collections::HashMap::new();
        for id in client_order_ids {
            let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
            wanted.push(cloid);
            if let Some(update) = self
                .connection
                .order_status_by_cloid(self.connection.account(), cloid)
                .await
                .map_err(TransportError::into_exchange_error)?
            {
                by_oid.insert(update.order.oid, cloid);
            }
        }
        let fills = self.fills_since(start_time.0).await?;
        Ok(fills
            .into_iter()
            .filter(|fill| fill.coin == self.market)
            .filter(|fill| {
                fill.cloid
                    .map(|cloid| wanted.contains(&cloid))
                    .unwrap_or(false)
                    || by_oid.contains_key(&fill.oid)
            })
            .filter_map(|fill| {
                let cloid = fill.cloid.or_else(|| by_oid.get(&fill.oid).copied())?;
                Some(ProtectiveFill {
                    tid: fill.tid,
                    client_order_id: ClientOrderId::new(format!("{cloid}")),
                    order_id: fill.oid,
                    price: fill.px,
                    size: fill.sz,
                    fee: fill.fee,
                    closed_pnl: fill.closed_pnl,
                    time: Timestamp(fill.time),
                    price_source: ExitPriceSource::VenueFill,
                    trigger_candle: None,
                })
            })
            .collect())
    }

    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<FundingCharge>, ExchangeError> {
        self.validate_symbol(symbol)?;
        if self.spot.is_some() {
            return Ok(Vec::new());
        }
        let updates = self
            .funding_pages(start_time.0, end_time.0)
            .await?
            .complete("funding")?;
        Ok(self.market_funding(updates))
    }

    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<(), ExchangeError> {
        self.validate_symbol(symbol)?;
        let spec = *self.resolve_market().await?;
        let open = self.open_orders(symbol).await?;
        if !open.iter().any(|order| order.order_id == order_id.0) {
            // Absent from the open inventory: it may already be filled or
            // cancelled. Only treat it as done when the venue agrees.
            match self
                .connection
                .order_status_by_oid(self.connection.account(), order_id.0)
                .await
                .map_err(TransportError::into_exchange_error)?
            {
                Some(update) if update.status.is_finished() => return Ok(()),
                None => return Ok(()),
                Some(_) => {}
            }
        }

        let statuses = self
            .submit(Action::Cancel(BatchCancel {
                cancels: vec![Cancel {
                    asset: spec.asset,
                    oid: order_id.0,
                }],
                fast: false,
            }))
            .await
            .map(|response| match response {
                OkResponse::Cancel { statuses } => statuses,
                _ => Vec::new(),
            })?;
        let status_error = validate_cancel_statuses(&statuses, 1, "cancel_order")?;
        match self.wait_orders_gone(&[order_id.0]).await {
            Ok(()) => Ok(()),
            Err(error) => Err(merge_cancel_error(error, status_error)),
        }
    }

    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        self.validate_symbol(symbol)?;
        if client_order_ids.is_empty() {
            return Ok(());
        }
        let spec = *self.resolve_market().await?;
        let mut cancels = Vec::with_capacity(client_order_ids.len());
        let mut cloids = Vec::with_capacity(client_order_ids.len());
        for id in client_order_ids {
            let cloid = parse_cloid(&id.0).map_err(TransportError::into_exchange_error)?;
            cloids.push(cloid);
            cancels.push(CancelByCloid {
                asset: u32::try_from(spec.asset).map_err(|_| ExchangeError::MalformedInput {
                    message: "asset index out of range".to_string(),
                })?,
                cloid,
            });
        }
        let statuses = self
            .submit(Action::CancelByCloid(BatchCancelCloid {
                cancels,
                fast: false,
            }))
            .await
            .map(|response| match response {
                OkResponse::Cancel { statuses } => statuses,
                _ => Vec::new(),
            })?;
        let status_error =
            validate_cancel_statuses(&statuses, cloids.len(), "cancel_by_client_order_ids")?;
        match self.wait_cloids_finished(&cloids).await {
            Ok(()) => Ok(()),
            Err(error) => Err(merge_cancel_error(error, status_error)),
        }
    }

    async fn cancel_all_orders(&self, symbol: Option<&Symbol>) -> Result<(), ExchangeError> {
        if let Some(symbol) = symbol {
            self.validate_symbol(symbol)?;
        } else {
            // `frontendOpenOrders` only covers the main DEX; refusing an active
            // HIP-3 state avoids claiming an account-wide cancel we cannot see.
            self.ensure_no_hip3_exposure().await?;
        }
        let spec = *self.resolve_market().await?;
        let open = match symbol {
            Some(symbol) => self.open_orders(symbol).await?,
            None => self
                .all_open_orders()
                .await?
                .into_iter()
                .map(|order| OpenOrderSnapshot {
                    client_order_id: order
                        .cloid
                        .map(|cloid| ClientOrderId::new(format!("{cloid}")))
                        .unwrap_or_else(|| ClientOrderId::new(String::new())),
                    order_id: order.oid,
                    coin: order.coin,
                    side: order_side(order.side),
                    size: order.sz,
                    reduce_only: order.reduce_only,
                    is_trigger: order.is_trigger.unwrap_or(false),
                    trigger_price: order.trigger_px,
                    is_position_tpsl: order.is_position_tpsl.unwrap_or(false),
                })
                .collect(),
        };
        if open.is_empty() {
            return Ok(());
        }

        let mut assets = std::collections::HashMap::new();
        let mut cancels = Vec::with_capacity(open.len());
        for order in &open {
            let asset = if order.coin == self.market {
                spec.asset
            } else if let Some(asset) = assets.get(&order.coin) {
                *asset
            } else {
                let asset = self.asset_index_for(&order.coin).await?;
                assets.insert(order.coin.clone(), asset);
                asset
            };
            cancels.push(Cancel {
                asset,
                oid: order.order_id,
            });
        }
        let targets: Vec<u64> = open.iter().map(|order| order.order_id).collect();
        let statuses = self
            .submit(Action::Cancel(BatchCancel {
                cancels,
                fast: false,
            }))
            .await
            .map(|response| match response {
                OkResponse::Cancel { statuses } => statuses,
                _ => Vec::new(),
            })?;
        let status_error = validate_cancel_statuses(&statuses, targets.len(), "cancel_all_orders")?;
        match self.wait_orders_gone(&targets).await {
            Ok(()) => Ok(()),
            Err(error) => Err(merge_cancel_error(error, status_error)),
        }
    }

    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        let (state, figures) = self.load_account().await?;
        let positions = positions_from(&state)?;
        Ok(AccountSnapshot {
            account_value: figures.equity,
            margin_used: figures.used_margin,
            notional: state.margin_summary.total_ntl_pos,
            unrealized_pnl: figures.unrealized_pnl,
            open_positions: u32::try_from(positions.len()).unwrap_or(u32::MAX),
            as_of: Timestamp(state.time),
            source: AccountSource::Venue,
        })
    }
}
