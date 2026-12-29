use super::*;
use crate::account::{Coverage, Order, Status};

pub(super) fn index(id: &ClientOrderId) -> Result<u64, Error> {
    let n =
        id.0.parse::<u64>()
            .map_err(|_| invalid("expected numeric Lighter client index"))?;
    if n == 0 || n >= 1 << 48 || n.to_string() != id.0 {
        return Err(invalid("noncanonical Lighter client index"));
    }
    Ok(n)
}

pub(super) fn order(view: &AccountView, id: u64) -> Result<&Order, Error> {
    let mut matched = view.orders.values().filter(|o| o.client_index == Some(id));
    let found = matched.next().ok_or_else(unknown)?;
    if matched.next().is_some() || view.orders.get(&found.id) != Some(found) {
        return Err(unknown());
    }
    Ok(found)
}

fn trades<'a>(
    view: &'a AccountView,
    order: &Order,
    start: Timestamp,
) -> Result<Vec<&'a crate::account::Fill>, Error> {
    if view.coverage(order.id)? != Coverage::Matched {
        return Err(unknown());
    }
    let mut rows = Vec::new();
    for fill in view.fills.values().filter(|f| f.order_id == order.id) {
        if fill.at < start || fill.quantity <= Decimal::ZERO || fill.price <= Decimal::ZERO {
            return Err(unknown());
        }
        rows.push(fill);
    }
    Ok(rows)
}

pub(super) fn aggregate(
    view: &AccountView,
    id: ClientOrderId,
    start: Timestamp,
) -> Result<Option<ClientOrderFill>, Error> {
    let order = order(view, index(&id)?)?;
    if order.status.active() {
        return Err(unknown());
    }
    let fills = trades(view, order, start)?;
    if fills.is_empty() {
        return if order.status == Status::Canceled {
            Ok(None)
        } else {
            Err(unknown())
        };
    }
    let mut value = Decimal::ZERO;
    let mut fee = Decimal::ZERO;
    let mut pnl = Some(Decimal::ZERO);
    let mut fill_ids = Vec::new();
    let mut last = None;
    for fill in fills {
        value = fill
            .quantity
            .checked_mul(fill.price)
            .and_then(|v| value.checked_add(v))
            .ok_or_else(overflow)?;
        fee = fee
            .checked_add(fill.fee.ok_or_else(unknown)?)
            .ok_or_else(overflow)?;
        pnl = match (pnl, fill.realized_pnl) {
            (Some(a), Some(b)) => Some(a.checked_add(b).ok_or_else(overflow)?),
            _ => None,
        };
        fill_ids.push(fill.trade_id);
        last = last.max(Some(fill.at));
    }
    if order.reduce_only && pnl.is_none() {
        return Err(unknown());
    }
    Ok(Some(ClientOrderFill {
        client_order_id: id,
        order_ids: vec![order.id],
        fill_ids,
        quantity: order.filled,
        fee,
        realized_pnl: pnl,
        last_filled_at: last,
        price: value.checked_div(order.filled).ok_or_else(overflow)?,
    }))
}

pub(super) fn protective(
    view: &AccountView,
    ids: &[ClientOrderId],
    start: Timestamp,
) -> Result<Vec<ProtectiveFill>, Error> {
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for id in ids {
        if !seen.insert(id) {
            continue;
        }
        let order = order(view, index(id)?)?;
        if order.trigger.is_none() || !order.reduce_only {
            return Err(unknown());
        }
        for trade in trades(view, order, start)? {
            out.push(ProtectiveFill {
                tid: trade.trade_id,
                client_order_id: id.clone(),
                order_id: order.id,
                price: trade.price,
                size: trade.quantity,
                fee: trade.fee.ok_or_else(unknown)?,
                closed_pnl: trade.realized_pnl.ok_or_else(unknown)?,
                time: trade.at,
                price_source: ExitPriceSource::VenueFill,
                trigger_candle: None,
            });
        }
    }
    out.sort_by_key(|f| (f.time, f.tid));
    Ok(out)
}

pub(super) fn open(view: &AccountView) -> Result<Vec<OpenOrderSnapshot>, Error> {
    if view
        .history
        .as_ref()
        .is_some_and(|h| !h.unresolved_orders.is_empty())
    {
        return Err(unknown());
    }
    let mut rows = Vec::new();
    for o in view.orders.values().filter(|o| o.status.active()) {
        let trigger_price = match &o.trigger {
            Some(trigger)
                if trigger.waiting_for_mark
                    && trigger.expiry.0 > now()?
                    && o.status == Status::Open =>
            {
                Some(trigger.price)
            }
            Some(_) => return Err(unknown()),
            None => None,
        };
        rows.push(OpenOrderSnapshot {
            client_order_id: ClientOrderId::new(o.client_index.ok_or_else(unknown)?.to_string()),
            order_id: o.id,
            coin: view.symbol.market.clone(),
            side: o.side,
            size: o.remaining,
            reduce_only: o.reduce_only,
            is_trigger: trigger_price.is_some(),
            trigger_price,
            is_position_tpsl: false,
        });
    }
    Ok(rows)
}

/// Only a fully closed position permits automatic sibling cleanup. A partially
/// executed position needs a fresh protection decision from the risk engine.
pub(super) fn sibling(view: &AccountView, pair: &ProtectionOrderIds) -> Result<Option<u64>, Error> {
    let Some(target) = &pair.target else {
        return Ok(None);
    };
    let stop = order(view, index(&pair.stop)?)?;
    let take = order(view, index(target)?)?;
    if stop.id == take.id
        || stop.side != take.side
        || !stop.reduce_only
        || !take.reduce_only
        || stop.trigger.as_ref().is_none_or(|t| t.kind != "stop-loss")
        || take
            .trigger
            .as_ref()
            .is_none_or(|t| t.kind != "take-profit")
    {
        return Err(unknown());
    }
    for (done, other) in [(stop, take), (take, stop)] {
        if done.status == Status::Filled && other.status.active() {
            if view.position.is_some()
                || done.filled <= Decimal::ZERO
                || !done.remaining.is_zero()
                || other.remaining != done.filled
                || !other.filled.is_zero()
                || view.coverage(done.id)? != Coverage::Matched
                || view.coverage(other.id)? != Coverage::Matched
            {
                return Err(unknown());
            }
            return Ok(Some(other.id));
        }
    }
    Ok(None)
}

/// Replace a known expiring or oversized bracket only against confirmed
/// remaining exposure. Missing legs and in-flight fills need reconciliation.
pub(super) fn renewal_due(
    view: &AccountView,
    ids: &ProtectionOrderIds,
    quantity: Decimal,
    horizon: u64,
) -> Result<bool, Error> {
    let size = view.position.as_ref().ok_or_else(unknown)?.signed_size;
    if size.abs() != quantity || quantity <= Decimal::ZERO {
        return Err(unknown());
    }
    let mut due = false;
    for (id, kind) in [
        (Some(&ids.stop), "stop-loss"),
        (ids.target.as_ref(), "take-profit"),
    ] {
        let Some(id) = id else { continue };
        let leg = order(view, index(id)?)?;
        let trigger = leg.trigger.as_ref().ok_or_else(unknown)?;
        if trigger.kind != kind
            || !leg.reduce_only
            || (leg.side == OrderSide::Sell) != (size > Decimal::ZERO)
            || view.coverage(leg.id)? != Coverage::Matched
            || leg.status == Status::Pending
            || leg.status == Status::Filled
        {
            return Err(unknown());
        }
        due |= leg.status == Status::Canceled
            || trigger.expiry.0 <= horizon
            || leg.remaining != quantity
            || !leg.filled.is_zero();
    }
    Ok(due)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum MonitorStep {
    Wait,
    Closed,
    CleanupSibling(u64),
    PartialExit(Decimal),
    Expired { client_order_id: ClientOrderId },
}

/// One view interpretation for a protected position. Only a complete,
/// matching pair advances; partial fills, expiry and lost legs are explicit
/// outcomes so a supervisor can replace protection instead of waiting forever.
pub(super) fn monitor_step(
    view: &AccountView,
    pair: &ProtectionOrderIds,
    expected_quantity: Decimal,
    clock: u64,
) -> Result<MonitorStep, Error> {
    let target = pair.target.as_ref().ok_or_else(unknown)?;
    let stop = order(view, index(&pair.stop)?)?;
    let take = order(view, index(target)?)?;
    if expected_quantity <= Decimal::ZERO
        || stop.id == take.id
        || stop.client_index == take.client_index
        || stop.side != take.side
        || !stop.reduce_only
        || !take.reduce_only
        || stop.trigger.as_ref().is_none_or(|t| t.kind != "stop-loss")
        || take
            .trigger
            .as_ref()
            .is_none_or(|t| t.kind != "take-profit")
    {
        return Err(unknown());
    }
    let has_fills = stop.filled > Decimal::ZERO
        || take.filled > Decimal::ZERO
        || stop.status == Status::Filled
        || take.status == Status::Filled;
    if has_fills {
        if view.coverage(stop.id)? != Coverage::Matched
            || view.coverage(take.id)? != Coverage::Matched
        {
            return Err(unknown());
        }
        if let Some(size) = view.position.as_ref().map(|p| p.signed_size) {
            let filled = stop.filled.checked_add(take.filled).ok_or_else(overflow)?;
            let remaining = size.abs();
            if size.is_zero()
                || remaining >= expected_quantity
                || (stop.filled > Decimal::ZERO && take.filled > Decimal::ZERO)
                || expected_quantity
                    .checked_sub(remaining)
                    .is_none_or(|reduced| reduced != filled)
            {
                return Err(unknown());
            }
            return Ok(MonitorStep::PartialExit(remaining));
        }
        if let Some(id) = sibling(view, pair)? {
            return Ok(MonitorStep::CleanupSibling(id));
        }
        if !stop.status.active() && !take.status.active() {
            return Ok(MonitorStep::Closed);
        }
        return Err(unknown());
    }
    let Some(position) = &view.position else {
        if !stop.status.active() && !take.status.active() {
            return Ok(MonitorStep::Closed);
        }
        return Err(unknown());
    };
    let size = position.signed_size;
    if size.abs() != expected_quantity {
        return Err(unknown());
    }
    for leg in [stop, take] {
        if leg.status != Status::Open
            || !leg.filled.is_zero()
            || leg.remaining != expected_quantity
            || (leg.side == OrderSide::Sell) != (size > Decimal::ZERO)
            || view.coverage(leg.id)? != Coverage::Matched
        {
            return Err(unknown());
        }
        let trigger = leg.trigger.as_ref().ok_or_else(unknown)?;
        if trigger.expiry.0 <= clock {
            let client_order_id =
                ClientOrderId::new(leg.client_index.ok_or_else(unknown)?.to_string());
            return Ok(MonitorStep::Expired { client_order_id });
        }
        if !trigger.waiting_for_mark {
            return Err(unknown());
        }
    }
    Ok(MonitorStep::Wait)
}
