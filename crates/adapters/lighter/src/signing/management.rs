//! Single-leg protective orders and scoped cancellations on testnet.
use super::*;
use crate::account::{AccountView, Coverage, Status};
use df_lighter_core::{
    trade::manage::{CancelAllOrders, CancelOrder},
    utils::{OrderIndex, OrderRef},
};
use serde::Serialize;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerKind {
    StopLoss,
    TakeProfit,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub enum Operation {
    #[default]
    Ioc,
    Protect {
        kind: TriggerKind,
        trigger: Decimal,
        limit: Decimal,
        expiry: u64,
    },
    CancelMarket {
        order_ids: Vec<u64>,
    },
    Cancel {
        order_id: u64,
    },
}

pub struct Protection {
    pub client_index: u64,
    pub kind: TriggerKind,
    /// Latest mark supplied by the caller, used to reject an inverted trigger.
    pub mark: Decimal,
    pub trigger: Decimal,
    pub worst_price: Decimal,
    pub order_expiry: Timestamp,
    pub expires_at: Timestamp,
}

#[derive(Clone, Copy)]
pub enum CancelTarget {
    Venue(u64),
    Client(u64),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalOrder {
    pub order_id: u64,
    pub canceled: bool,
    pub filled: Decimal,
    pub trade_ids: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[must_use]
pub enum ManagementOutcome {
    MarketTerminal(Vec<TerminalOrder>),
    Resting {
        order_id: u64,
    },
    Canceled {
        order_id: u64,
        filled: Decimal,
        trade_ids: Vec<u64>,
    },
    Filled {
        order_id: u64,
        filled: Decimal,
        trade_ids: Vec<u64>,
    },
}

impl TestnetSigner {
    fn check_view(
        &self,
        market: &Perpetual,
        view: &AccountView,
        expires: Timestamp,
    ) -> Result<(), Error> {
        validate(market, expires, now()?)?;
        if view.account_index != self.account.get()
            || view.market_id != market.market_id
            || view.symbol != market.pair.symbol
        {
            return Err(invalid("wrong Lighter account or instrument"));
        }
        Ok(())
    }

    /// Cover the entire observed perpetual position. Sign each leg separately.
    pub fn sign_protection(
        &mut self,
        market: &Perpetual,
        view: &AccountView,
        leg: &Protection,
        key: &SecretString,
    ) -> Result<SignedTransaction, Error> {
        let (tx, record) = self.prepare_protection(market, view, leg)?;
        self.sign(&tx, record, key)
    }

    pub(crate) fn prepare_protection(
        &self,
        market: &Perpetual,
        view: &AccountView,
        leg: &Protection,
    ) -> Result<(CreateOrder, SubmissionRecord), Error> {
        self.check_view(market, view, leg.expires_at)?;
        let size = view
            .position
            .as_ref()
            .ok_or_else(|| invalid("missing position"))?
            .signed_size;
        let sell = size > Decimal::ZERO;
        let above = (leg.kind == TriggerKind::TakeProfit) == sell;
        if size.is_zero()
            || leg.mark <= Decimal::ZERO
            || leg.trigger == leg.mark
            || (leg.trigger > leg.mark) != above
            || (sell && leg.worst_price > leg.trigger)
            || (!sell && leg.worst_price < leg.trigger)
            || leg.order_expiry <= leg.expires_at
            || view
                .orders
                .values()
                .any(|o| o.client_index == Some(leg.client_index))
        {
            return Err(invalid(
                "invalid protection prices, expiry, position or client ID",
            ));
        }
        let intent = Ioc {
            client_index: leg.client_index,
            side: if sell {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            },
            quantity: size.abs(),
            limit: leg.worst_price,
            reduce_only: true,
            expires_at: leg.expires_at,
        };
        let mut tx = prepare(market, &intent, now()?)?;
        tx.order.kind = match leg.kind {
            TriggerKind::StopLoss => OrderKind::StopLoss,
            TriggerKind::TakeProfit => OrderKind::TakeProfit,
        };
        tx.order.trigger_price = u32::try_from(units(leg.trigger, market.info.tick_size)?)
            .map_err(|_| invalid("trigger price overflow"))?;
        tx.order.expiry = leg.order_expiry.0;
        let record = SubmissionRecord {
            operation: Operation::Protect {
                kind: leg.kind,
                trigger: leg.trigger,
                limit: leg.worst_price,
                expiry: leg.order_expiry.0,
            },
            is_sell: sell,
            quantity: intent.quantity,
            reduce_only: true,
            account: view.account_index,
            api_key_index: self.api_key.get(),
            market_id: market.market_id,
            client_index: leg.client_index,
            expires_at_ms: leg.expires_at.0,
            nonce: 0,
            hash: String::new(),
        };
        Ok((tx, record))
    }

    /// Immediately cancel all orders on one testnet perpetual, including
    /// any orders placed there after the snapshot. Never omit market scope.
    pub fn sign_cancel_market(
        &mut self,
        market: &Perpetual,
        view: &AccountView,
        expires_at: Timestamp,
        key: &SecretString,
    ) -> Result<SignedTransaction, Error> {
        self.check_view(market, view, expires_at)?;
        let market_id =
            MarketId::new(market.market_id.into()).map_err(|_| invalid("invalid market"))?;
        let tx = CancelAllOrders::in_market(market_id);
        let order_ids: Vec<_> = view
            .orders
            .values()
            .filter(|o| o.status.active())
            .map(|o| o.id)
            .collect();
        if tx.market() != Some(market_id)
            || order_ids.is_empty()
            || order_ids.iter().any(|id| OrderIndex::new(*id).is_err())
        {
            return Err(invalid("missing scoped cancellation targets"));
        }
        let record = SubmissionRecord {
            operation: Operation::CancelMarket { order_ids },
            is_sell: false,
            quantity: Decimal::ZERO,
            reduce_only: false,
            account: view.account_index,
            api_key_index: self.api_key.get(),
            market_id: view.market_id,
            client_index: 0,
            expires_at_ms: expires_at.0,
            nonce: 0,
            hash: String::new(),
        };
        self.sign(&tx, record, key)
    }

    /// Resolve exactly one working order in the bound account and market.
    pub fn sign_cancel(
        &mut self,
        market: &Perpetual,
        view: &AccountView,
        target: CancelTarget,
        expires_at: Timestamp,
        key: &SecretString,
    ) -> Result<SignedTransaction, Error> {
        self.check_view(market, view, expires_at)?;
        let mut matches = view.orders.values().filter(|o| match target {
            CancelTarget::Venue(id) => o.id == id,
            CancelTarget::Client(id) => o.client_index == Some(id),
        });
        let order = matches
            .next()
            .ok_or_else(|| invalid("unknown cancellation target"))?;
        if matches.next().is_some() || !order.status.active() {
            return Err(invalid("ambiguous or terminal cancellation target"));
        }
        let venue = OrderIndex::new(order.id).map_err(|_| invalid("invalid venue order index"))?;
        let reference = match target {
            CancelTarget::Venue(_) => OrderRef::Venue(venue),
            CancelTarget::Client(id) => OrderRef::Client(
                ClientOrderIndex::new(id).map_err(|_| invalid("invalid client index"))?,
            ),
        };
        let tx = CancelOrder::new(
            MarketId::new(market.market_id.into()).map_err(|_| invalid("invalid market"))?,
            reference,
        );
        let record = SubmissionRecord {
            operation: Operation::Cancel { order_id: order.id },
            is_sell: order.side == OrderSide::Sell,
            quantity: order
                .remaining
                .checked_add(order.filled)
                .ok_or_else(|| invalid("order quantity overflow"))?,
            reduce_only: order.reduce_only,
            account: view.account_index,
            api_key_index: self.api_key.get(),
            market_id: view.market_id,
            client_index: order.client_index.unwrap_or_default(),
            expires_at_ms: expires_at.0,
            nonce: 0,
            hash: String::new(),
        };
        self.sign(&tx, record, key)
    }
}

impl SubmissionRecord {
    /// Never infer cancellation from absence. A filled order can win a cancel race.
    pub fn management_outcome(
        &self,
        view: &AccountView,
    ) -> Result<Option<ManagementOutcome>, Error> {
        let conflict = || Error::Ambiguous {
            message: "inconsistent Lighter management evidence".into(),
        };
        if view.symbol.network != "testnet"
            || view.symbol.product != "perp"
            || view.market_id != self.market_id
            || view.account_index != self.account
        {
            return Err(conflict());
        }
        let client = (self.client_index != 0).then_some(self.client_index);
        let order = match self.operation {
            Operation::CancelMarket { ref order_ids } => return market_outcome(order_ids, view),
            Operation::Ioc => return Err(invalid("expected protection or cancellation")),
            Operation::Cancel { order_id } => {
                view.orders.get(&order_id).filter(|o| o.id == order_id)
            }
            Operation::Protect { .. } => {
                let mut matching = view.orders.values().filter(|o| o.client_index == client);
                let found = matching.next();
                if matching.next().is_some() || client.is_none() {
                    return Err(conflict());
                }
                found
            }
        };
        let Some(order) = order else { return Ok(None) };
        if order.client_index != client
            || (order.side == OrderSide::Sell) != self.is_sell
            || order.reduce_only != self.reduce_only
            || order.filled > self.quantity
            || (order.status == Status::Filled && order.filled != self.quantity)
        {
            return Err(conflict());
        }
        if view.coverage(order.id)? != Coverage::Matched {
            return Ok(None);
        }
        let order_id = order.id;
        if order.status.active() {
            let Operation::Protect {
                kind,
                trigger,
                limit,
                expiry,
            } = self.operation
            else {
                return Ok(None);
            };
            let Some(details) = &order.trigger else {
                return Ok(None);
            };
            let expected = match kind {
                TriggerKind::StopLoss => "stop-loss",
                TriggerKind::TakeProfit => "take-profit",
            };
            if !order.reduce_only
                || details.kind != expected
                || details.price != trigger
                || details.limit != limit
                || details.expiry.0 != expiry
            {
                return Err(conflict());
            }
            if order.status != Status::Open
                || !details.waiting_for_mark
                || now()? >= expiry
                || !order.filled.is_zero()
                || order.remaining != self.quantity
                || !view.position.as_ref().is_some_and(|p| {
                    p.signed_size.abs() == self.quantity
                        && (p.signed_size > Decimal::ZERO) == self.is_sell
                })
            {
                return Ok(None);
            }
            return Ok(Some(ManagementOutcome::Resting { order_id }));
        }
        let filled = order.filled;
        let trade_ids = view
            .fills
            .values()
            .filter(|t| t.order_id == order_id)
            .map(|t| t.trade_id)
            .collect();
        Ok(Some(if order.status == Status::Canceled {
            ManagementOutcome::Canceled {
                order_id,
                filled,
                trade_ids,
            }
        } else {
            ManagementOutcome::Filled {
                order_id,
                filled,
                trade_ids,
            }
        }))
    }
}

fn market_outcome(ids: &[u64], view: &AccountView) -> Result<Option<ManagementOutcome>, Error> {
    use std::collections::BTreeMap;
    if ids.is_empty()
        || view.orders.values().any(|o| o.status.active())
        || view
            .history
            .as_ref()
            .is_some_and(|h| !h.unresolved_orders.is_empty())
    {
        return Ok(None);
    }
    let mut totals = BTreeMap::<u64, TerminalOrder>::new();
    for &order_id in ids {
        let Some(order) = view.orders.get(&order_id) else {
            return Ok(None);
        };
        totals.insert(
            order_id,
            TerminalOrder {
                order_id,
                canceled: order.status == Status::Canceled,
                filled: Decimal::ZERO,
                trade_ids: Vec::new(),
            },
        );
    }
    for t in view.fills.values() {
        let Some(total) = totals.get_mut(&t.order_id) else {
            continue;
        };
        if view
            .orders
            .get(&t.order_id)
            .is_none_or(|o| o.side != t.side)
        {
            return Err(protocol("cancel fill side disagrees"));
        }
        total.filled = total
            .filled
            .checked_add(t.quantity)
            .ok_or_else(|| protocol("cancel fill overflow"))?;
        total.trade_ids.push(t.trade_id);
    }
    if totals
        .iter()
        .any(|(id, total)| view.orders.get(id).is_none_or(|o| o.filled != total.filled))
    {
        return Ok(None);
    }
    Ok(Some(ManagementOutcome::MarketTerminal(
        totals.into_values().collect(),
    )))
}

/// Check every requested leg in the same account view. A previous resting
/// observation cannot prove that the stop survived placement of a target.
pub fn verify_protection(
    view: &AccountView,
    stop: &SubmissionRecord,
    target: Option<&SubmissionRecord>,
) -> Result<bool, Error> {
    if !matches!(
        stop.operation,
        Operation::Protect {
            kind: TriggerKind::StopLoss,
            ..
        }
    ) {
        return Err(invalid("expected a stop loss"));
    }
    let Some(ManagementOutcome::Resting { order_id: stop_id }) = stop.management_outcome(view)?
    else {
        return Ok(false);
    };
    let Some(target) = target else {
        return Ok(true);
    };
    if !matches!(
        target.operation,
        Operation::Protect {
            kind: TriggerKind::TakeProfit,
            ..
        }
    ) || target.client_index == stop.client_index
    {
        return Err(invalid("expected a distinct take profit"));
    }
    Ok(
        matches!(target.management_outcome(view)?,Some(ManagementOutcome::Resting{order_id}) if order_id != stop_id),
    )
}
