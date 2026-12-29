//! Reconcile one IOC against a normalized account snapshot. Venue-specific
//! ID types stay with the caller. Scope must include venue, network, account
//! and instrument. Evidence must come from a single consistent generation.
use crate::ExchangeError;
use domain::{model::OrderSide, Decimal};
use std::collections::BTreeSet;

pub struct Intent<S, C> {
    pub scope: S,
    pub client: C,
    pub side: OrderSide,
    pub reduce_only: bool,
    pub quantity: Decimal,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Active,
    Filled,
    Canceled,
}

pub struct Order<C> {
    pub client: Option<C>,
    pub id: u64,
    pub side: OrderSide,
    pub reduce_only: bool,
    pub filled: Decimal,
    pub status: Status,
}

pub struct Trade {
    pub order_id: u64,
    pub id: u64,
    pub side: OrderSide,
    pub quantity: Decimal,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Settlement {
    pub order_id: u64,
    pub filled: Decimal,
    pub trade_ids: Vec<u64>,
}

/// None keeps the reservation open. Require a unique terminal order and
/// matching executions. A canceled IOC can have zero or partial fills.
/// Callers deduplicate retransmissions before supplying the snapshot.
pub fn reconcile<S: Eq, C: Eq>(
    intent: Intent<S, C>,
    scope: S,
    orders: impl IntoIterator<Item = Order<C>>,
    trades: impl IntoIterator<Item = Trade>,
) -> Result<Option<Settlement>, ExchangeError> {
    let conflict = || ExchangeError::Ambiguous {
        message: "inconsistent IOC evidence".into(),
    };
    if intent.scope != scope || intent.quantity <= Decimal::ZERO {
        return Err(conflict());
    }
    let mut matching = orders
        .into_iter()
        .filter(|o| o.client.as_ref() == Some(&intent.client));
    let Some(order) = matching.next() else {
        return Ok(None);
    };
    if matching.next().is_some()
        || order.side != intent.side
        || order.reduce_only != intent.reduce_only
        || order.filled < Decimal::ZERO
        || order.filled > intent.quantity
        || (order.status == Status::Filled && order.filled != intent.quantity)
    {
        return Err(conflict());
    }
    if order.status == Status::Active {
        return Ok(None);
    }
    let mut ids = BTreeSet::new();
    let mut filled = Decimal::ZERO;
    for trade in trades.into_iter().filter(|t| t.order_id == order.id) {
        if trade.side != order.side || trade.quantity <= Decimal::ZERO || !ids.insert(trade.id) {
            return Err(conflict());
        }
        filled = filled.checked_add(trade.quantity).ok_or_else(conflict)?;
    }
    Ok((filled == order.filled).then(|| Settlement {
        order_id: order.id,
        filled,
        trade_ids: ids.into_iter().collect(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_complete_terminal_evidence_settles_a_partial_ioc() {
        let run = |status, ids: &[u64]| {
            let side = OrderSide::Sell;
            let intent = Intent {
                scope: "sandbox",
                client: "client-A",
                side,
                reduce_only: true,
                quantity: Decimal::from(3),
            };
            let order = Order {
                id: 8,
                client: Some("client-A"),
                side,
                reduce_only: true,
                filled: Decimal::from(2),
                status,
            };
            let trades = ids.iter().map(|&id| Trade {
                id,
                order_id: 8,
                side,
                quantity: Decimal::ONE,
            });
            reconcile(intent, "sandbox", [order], trades)
        };
        assert!(matches!(run(Status::Active, &[1, 2]), Ok(None)));
        assert!(matches!(run(Status::Canceled, &[1]), Ok(None)));
        assert!(matches!(run(Status::Canceled, &[1, 2, 3]), Ok(None)));
        assert!(run(Status::Canceled, &[1, 1]).is_err());
        assert!(run(Status::Filled, &[1, 2]).is_err());
        assert!(
            matches!(run(Status::Canceled,&[2,1]), Ok(Some(s)) if s.trade_ids == [1,2] && s.filled == Decimal::from(2))
        );
    }
}
