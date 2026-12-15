//! Optional trailing-stop and break-even policy with exchange-verified stop
//! modification. Tightening is explicit: the new stop must move in the
//! protective direction, stay on the safe side of the current market and the
//! replacement order must be confirmed visible at the venue.

use async_trait::async_trait;
use domain::model::{
    ClientOrderId, Direction, OpenOrderSnapshot, OrderSide, ProtectionLeg, ProtectionOrderIds,
    ProtectionRequest, Symbol,
};
use domain::quantity::quantity_tolerance;
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient};
use hyperliquid::HyperliquidAdapter;
use safety::RuntimeState;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TrailingBreakEvenConfig {
    /// Favorable move (fraction of entry) required to move the stop to
    /// break-even.
    pub break_even_favorable_fraction: f64,
    /// Distance maintained between the favorable extreme and the trailing stop.
    pub trail_distance_fraction: f64,
    /// Minimum tightening step (fraction of entry); zero disables the minimum.
    pub min_step_fraction: f64,
}

impl TrailingBreakEvenConfig {
    fn validate(&self) -> Result<(), String> {
        let valid = |value: f64| value.is_finite() && (0.0..1.0).contains(&value);
        if !valid(self.break_even_favorable_fraction)
            || !valid(self.trail_distance_fraction)
            || !self.min_step_fraction.is_finite()
            || !(0.0..1.0).contains(&self.min_step_fraction)
        {
            return Err("invalid trailing/break-even configuration".into());
        }
        Ok(())
    }
}

/// Compute the next tighter stop or `None` when no tighten is authorized.
///
/// `favorable_extreme` is the highest price since entry for a long (or lowest
/// for a short). `current_market_price` is the executable closing-side price
/// (bid for a long, ask for a short) the new stop must not cross.
pub fn tightened_stop(
    direction: Direction,
    entry_price: Decimal,
    current_stop: Decimal,
    favorable_extreme: Decimal,
    current_market_price: Decimal,
    config: &TrailingBreakEvenConfig,
) -> Result<Option<Decimal>, String> {
    config.validate()?;
    let prices = [
        entry_price,
        current_stop,
        favorable_extreme,
        current_market_price,
    ];
    if prices.iter().any(|price| *price <= Decimal::ZERO) {
        return Err("invalid protection prices".into());
    }
    let fraction = |value: f64| {
        Decimal::try_from(value).map_err(|_| "invalid protection fraction".to_string())
    };
    let one = Decimal::ONE;
    let break_even = match direction {
        Direction::Long => {
            let threshold = entry_price
                .checked_mul(
                    one.checked_add(fraction(config.break_even_favorable_fraction)?)
                        .ok_or("fraction overflow")?,
                )
                .ok_or("threshold overflow")?;
            (favorable_extreme >= threshold).then_some(entry_price)
        }
        Direction::Short => {
            let threshold = entry_price
                .checked_mul(
                    one.checked_sub(fraction(config.break_even_favorable_fraction)?)
                        .ok_or("fraction overflow")?,
                )
                .ok_or("threshold overflow")?;
            (favorable_extreme <= threshold).then_some(entry_price)
        }
    };
    let min_step = entry_price
        .checked_mul(fraction(config.min_step_fraction)?)
        .ok_or("min step overflow")?;
    match direction {
        Direction::Long => {
            let trail_factor = one
                .checked_sub(fraction(config.trail_distance_fraction)?)
                .ok_or("trail fraction overflow")?;
            let trailing = favorable_extreme
                .checked_mul(trail_factor)
                .ok_or("trailing stop overflow")?;
            let mut candidate = current_stop.max(trailing);
            if let Some(break_even) = break_even {
                candidate = candidate.max(break_even);
            }
            if candidate < current_stop.checked_add(min_step).ok_or("step overflow")? {
                return Ok(None);
            }
            if candidate >= current_market_price {
                return Err("tightened stop would cross the current market".into());
            }
            Ok(Some(candidate))
        }
        Direction::Short => {
            let trail_factor = one
                .checked_add(fraction(config.trail_distance_fraction)?)
                .ok_or("trail fraction overflow")?;
            let trailing = favorable_extreme
                .checked_mul(trail_factor)
                .ok_or("trailing stop overflow")?;
            let mut candidate = current_stop.min(trailing);
            if let Some(break_even) = break_even {
                candidate = candidate.min(break_even);
            }
            if candidate > current_stop.checked_sub(min_step).ok_or("step overflow")? {
                return Ok(None);
            }
            if candidate <= current_market_price {
                return Err("tightened stop would cross the current market".into());
            }
            Ok(Some(candidate))
        }
    }
}

/// Exchange surface used for verified stop replacement.
#[async_trait]
pub trait ProtectionVenue: Send + Sync {
    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError>;
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError>;
    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError>;
    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError>;
    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, ExchangeError>;
}

#[async_trait]
impl ProtectionVenue for HyperliquidAdapter {
    async fn protection_trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        price: Decimal,
    ) -> Result<Decimal, ExchangeError> {
        HyperliquidAdapter::protection_trigger_price(self, symbol, direction, price).await
    }

    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        <Self as ExecutionClient>::position_size(self, symbol).await
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        <Self as ExecutionClient>::open_orders(self, symbol).await
    }

    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        <Self as ExecutionClient>::cancel_by_client_order_ids(self, symbol, client_order_ids).await
    }

    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, ExchangeError> {
        <Self as ExecutionClient>::place_protection_orders(
            self,
            symbol,
            direction,
            quantity,
            request,
            size_decimals,
            trade_id,
        )
        .await
    }
}

#[derive(Debug, Clone)]
pub struct StopModificationRequest<'a> {
    pub symbol: &'a Symbol,
    pub direction: Direction,
    pub quantity: Decimal,
    pub size_decimals: u8,
    pub trade_id: &'a str,
    pub old_stop: &'a ClientOrderId,
    pub new_stop: &'a ClientOrderId,
    pub target: Option<&'a ClientOrderId>,
    pub new_stop_price: Decimal,
    pub owner: &'a str,
    pub fencing_epoch: u64,
    pub now_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopModificationOutcome {
    pub old_stop: String,
    pub new_stop: String,
    pub requested_stop_price: Decimal,
    pub verified_stop_trigger: Decimal,
    pub attempts: u32,
    pub restored_old_stop: bool,
}

fn protection_visible<'a>(
    orders: &'a [OpenOrderSnapshot],
    id: &ClientOrderId,
    request: &StopModificationRequest<'_>,
) -> Option<&'a OpenOrderSnapshot> {
    let expected_side = match request.direction {
        Direction::Long => OrderSide::Sell,
        Direction::Short => OrderSide::Buy,
    };
    let tolerance = Decimal::try_from(quantity_tolerance(request.size_decimals)).ok()?;
    orders.iter().find(|order| {
        let covered = order
            .size
            .checked_add(tolerance)
            .is_some_and(|covered| covered >= request.quantity);
        order.client_order_id == *id
            && order.coin == request.symbol.market
            && order.reduce_only
            && order.is_trigger
            && order.side == expected_side
            && order
                .trigger_price
                .is_some_and(|trigger| trigger > Decimal::ZERO)
            && order.size > Decimal::ZERO
            && covered
    })
}

/// Verify the replacement's coverage and trigger before cancelling the old
/// stop. Reconcile lost acknowledgements from the orders visible at the venue.
pub async fn modify_protective_stop(
    venue: &dyn ProtectionVenue,
    safety: &RuntimeState,
    request: &StopModificationRequest<'_>,
) -> Result<StopModificationOutcome, String> {
    if request.quantity <= Decimal::ZERO
        || request.new_stop_price <= Decimal::ZERO
        || request.trade_id.is_empty()
        || request.old_stop == request.new_stop
        || request
            .target
            .is_some_and(|id| id == request.old_stop || id == request.new_stop)
    {
        return Err("invalid stop modification request".into());
    }
    safety
        .authorize_action(request.owner, request.fencing_epoch, request.now_ms)
        .map_err(|error| error.to_string())?;
    let trigger = venue
        .protection_trigger_price(request.symbol, request.direction, request.new_stop_price)
        .await
        .map_err(|error| error.to_string())?;
    let read_orders = || async {
        venue
            .open_orders(request.symbol)
            .await
            .map_err(|error| format!("stop replacement requires reconciliation: {error}"))
    };
    let verify_position = || async {
        let expected = match request.direction {
            Direction::Long => request.quantity,
            Direction::Short => -request.quantity,
        };
        let size = venue
            .position_size(request.symbol)
            .await
            .map_err(|error| format!("stop replacement requires reconciliation: {error}"))?;
        if size != expected {
            return Err(
                "stop replacement requires reconciliation: signed exposure changed".to_string(),
            );
        }
        Ok(())
    };
    let mut orders = read_orders().await?;
    let target = request
        .target
        .map(|id| {
            protection_visible(&orders, id, request)
                .cloned()
                .ok_or("stop replacement requires reconciliation: target coverage unverified")
        })
        .transpose()?;
    let replacement_visible = |orders: &[OpenOrderSnapshot]| {
        protection_visible(orders, request.new_stop, request)
            .is_some_and(|order| order.trigger_price == Some(trigger))
    };
    let target_unchanged =
        |orders: &[OpenOrderSnapshot]| target.as_ref().is_none_or(|target| orders.contains(target));
    let old_present = |orders: &[OpenOrderSnapshot]| {
        orders
            .iter()
            .any(|order| order.client_order_id == *request.old_stop)
    };
    let old_stop_can_be_replaced = |orders: &[OpenOrderSnapshot]| {
        protection_visible(orders, request.old_stop, request)
            .and_then(|order| order.trigger_price)
            .is_some_and(|old| match request.direction {
                Direction::Long => trigger > old,
                Direction::Short => trigger < old,
            })
    };
    let mut attempts = 1;
    if !replacement_visible(&orders) {
        if !old_stop_can_be_replaced(&orders)
            || orders
                .iter()
                .any(|order| order.client_order_id == *request.new_stop)
        {
            return Err("stop replacement requires reconciliation: unexpected replacement trigger or identity".into());
        }

        verify_position().await?;
        safety
            .authorize_action(request.owner, request.fencing_epoch, request.now_ms)
            .map_err(|error| error.to_string())?;
        let placed = venue
            .place_protection_orders(
                request.symbol,
                request.direction,
                request.quantity,
                ProtectionRequest {
                    stop: ProtectionLeg {
                        price: request.new_stop_price,
                        client_order_id: Some(request.new_stop.clone()),
                    },
                    target: None,
                },
                request.size_decimals,
                request.trade_id,
            )
            .await;
        attempts += 1;
        orders = read_orders().await?;
        if !replacement_visible(&orders) || !target_unchanged(&orders) {
            let detail = placed.err().map_or_else(
                || "replacement coverage or target unverified".to_string(),
                |error| error.to_string(),
            );
            return Err(format!(
                "stop replacement requires reconciliation: {detail}"
            ));
        }
    }

    if old_present(&orders) {
        // An existing order under the known old ID must still match our
        // protection before we touch it.
        if !old_stop_can_be_replaced(&orders) {
            return Err("stop replacement requires reconciliation: old order changed".into());
        }
        verify_position().await?;
        safety
            .authorize_action(request.owner, request.fencing_epoch, request.now_ms)
            .map_err(|error| error.to_string())?;
        let cancelled = venue
            .cancel_by_client_order_ids(request.symbol, std::slice::from_ref(request.old_stop))
            .await;
        attempts += 1;
        orders = read_orders().await?;
        if old_present(&orders) || !replacement_visible(&orders) || !target_unchanged(&orders) {
            let detail = cancelled.err().map_or_else(
                || "old stop, replacement or target unverified".to_string(),
                |error| error.to_string(),
            );
            return Err(format!(
                "stop replacement requires reconciliation: {detail}"
            ));
        }
    }
    verify_position().await?;
    Ok(StopModificationOutcome {
        old_stop: request.old_stop.0.clone(),
        new_stop: request.new_stop.0.clone(),
        requested_stop_price: request.new_stop_price,
        verified_stop_trigger: trigger,
        attempts,
        restored_old_stop: false,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ReplacementFault {
        Rejected,
        PlacementReplyLost,
        CancellationReplyLost,
        CancellationUnconfirmed,
        VerificationUnavailable,
        IncorrectTrigger,
    }

    struct ProtectionMock {
        fault: ReplacementFault,
        state: std::sync::Mutex<(Vec<OpenOrderSnapshot>, u32, u32)>,
    }

    fn protective_order(id: &str, trigger: i32) -> OpenOrderSnapshot {
        OpenOrderSnapshot {
            client_order_id: ClientOrderId::new(id),
            order_id: trigger as u64,
            coin: "BTC".into(),
            side: OrderSide::Sell,
            size: Decimal::ONE,
            reduce_only: true,
            is_trigger: true,
            trigger_price: Some(Decimal::from(trigger)),
            is_position_tpsl: true,
        }
    }

    #[async_trait]
    impl ProtectionVenue for ProtectionMock {
        async fn protection_trigger_price(
            &self,
            _: &Symbol,
            _: Direction,
            price: Decimal,
        ) -> Result<Decimal, ExchangeError> {
            Ok(price.round())
        }

        async fn position_size(&self, _: &Symbol) -> Result<Decimal, ExchangeError> {
            Ok(Decimal::ONE)
        }

        async fn open_orders(&self, _: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
            let state = self.state.lock().unwrap();
            if self.fault == ReplacementFault::VerificationUnavailable && state.1 > 0 {
                return Err(ExchangeError::Transport {
                    message: "orders unavailable".into(),
                });
            }
            Ok(state.0.clone())
        }

        async fn cancel_by_client_order_ids(
            &self,
            _: &Symbol,
            client_order_ids: &[ClientOrderId],
        ) -> Result<(), ExchangeError> {
            let mut state = self.state.lock().unwrap();
            assert!(state
                .0
                .iter()
                .any(|order| order.client_order_id.0 == "replacement"));
            state.2 += 1;
            if self.fault != ReplacementFault::CancellationUnconfirmed {
                state
                    .0
                    .retain(|order| !client_order_ids.contains(&order.client_order_id));
            }
            if matches!(
                self.fault,
                ReplacementFault::CancellationReplyLost | ReplacementFault::CancellationUnconfirmed
            ) {
                return Err(ExchangeError::Ambiguous {
                    message: "cancel reply lost".into(),
                });
            }
            Ok(())
        }

        async fn place_protection_orders(
            &self,
            _: &Symbol,
            _: Direction,
            _: Decimal,
            request: ProtectionRequest,
            _: u8,
            _: &str,
        ) -> Result<ProtectionOrderIds, ExchangeError> {
            let mut state = self.state.lock().unwrap();
            assert!(state.0.iter().any(|order| order.client_order_id.0 == "old"));
            assert!(request.target.is_none());
            state.1 += 1;
            if self.fault == ReplacementFault::Rejected {
                return Err(ExchangeError::InvalidOrder {
                    message: "replacement rejected".into(),
                });
            }
            let id = request.stop.client_order_id.unwrap();
            let trigger = if self.fault == ReplacementFault::IncorrectTrigger {
                97
            } else {
                95
            };
            state.0.push(protective_order(&id.0, trigger));
            if self.fault == ReplacementFault::PlacementReplyLost {
                return Err(ExchangeError::Ambiguous {
                    message: "placement reply lost".into(),
                });
            }
            Ok(ProtectionOrderIds {
                stop: id,
                target: None,
            })
        }
    }

    #[tokio::test]
    async fn stop_replacement_preserves_coverage_and_reconciles_lost_replies() {
        let mut safety = RuntimeState::default();
        safety.set_lease(safety::OwnershipLease {
            owner: "owner".into(),
            fencing_epoch: 1,
            expires_at_ms: 20,
        });
        let old_stop = protective_order("old", 90);
        let target = protective_order("target", 110);
        let replacement = ClientOrderId::new("replacement");
        let request = StopModificationRequest {
            symbol: &Symbol::from("BTC"),
            direction: Direction::Long,
            quantity: Decimal::ONE,
            size_decimals: 4,
            trade_id: "trade",
            old_stop: &old_stop.client_order_id,
            new_stop: &replacement,
            target: Some(&target.client_order_id),
            new_stop_price: Decimal::new(952, 1),
            owner: "owner",
            fencing_epoch: 1,
            now_ms: 10,
        };
        for fault in [
            ReplacementFault::Rejected,
            ReplacementFault::PlacementReplyLost,
            ReplacementFault::CancellationReplyLost,
            ReplacementFault::CancellationUnconfirmed,
            ReplacementFault::VerificationUnavailable,
            ReplacementFault::IncorrectTrigger,
        ] {
            let venue = ProtectionMock {
                fault,
                state: std::sync::Mutex::new((vec![old_stop.clone(), target.clone()], 0, 0)),
            };
            let result = modify_protective_stop(&venue, &safety, &request).await;
            let confirmed = matches!(
                fault,
                ReplacementFault::PlacementReplyLost | ReplacementFault::CancellationReplyLost
            );
            assert_eq!(result.is_ok(), confirmed);
            if confirmed {
                let retry = modify_protective_stop(&venue, &safety, &request)
                    .await
                    .unwrap();
                assert_eq!(retry.verified_stop_trigger, Decimal::from(95));
            }
            let state = venue.state.lock().unwrap();
            assert!(state.0.contains(&target));
            assert_eq!(state.0.contains(&old_stop), !confirmed);
            assert_eq!(state.1, 1);
            assert_eq!(
                state.2,
                u32::from(confirmed || fault == ReplacementFault::CancellationUnconfirmed)
            );
        }
    }

    fn config() -> TrailingBreakEvenConfig {
        TrailingBreakEvenConfig {
            break_even_favorable_fraction: 0.001,
            trail_distance_fraction: 0.004,
            min_step_fraction: 0.0,
        }
    }

    #[test]
    fn long_trailing_and_break_even_only_tighten() {
        let entry = Decimal::from(100);
        let initial = Decimal::from(99);
        // No favorable excursion: trailing from entry tightens above initial.
        let next = tightened_stop(
            Direction::Long,
            entry,
            initial,
            entry,
            Decimal::from(100),
            &config(),
        )
        .unwrap()
        .unwrap();
        assert!(next > initial);
        assert!(next < Decimal::from(100));
        // Break-even activates above the configured move.
        let break_even = tightened_stop(
            Direction::Long,
            entry,
            Decimal::from(99),
            Decimal::from(102),
            Decimal::new(1025, 1),
            &config(),
        )
        .unwrap()
        .unwrap();
        assert!(break_even >= entry);
        // Crossing the current bid is rejected.
        assert!(tightened_stop(
            Direction::Long,
            entry,
            Decimal::from(99),
            Decimal::from(105),
            Decimal::from(100),
            &config(),
        )
        .is_err());
        // No tightening is not an error.
        assert_eq!(
            tightened_stop(
                Direction::Long,
                entry,
                Decimal::from(99),
                Decimal::from(100),
                Decimal::from(100),
                &TrailingBreakEvenConfig {
                    min_step_fraction: 0.05,
                    ..config()
                },
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn short_trailing_and_break_even_only_tighten_downward() {
        let entry = Decimal::from(100);
        let initial = Decimal::from(101);
        let next = tightened_stop(
            Direction::Short,
            entry,
            initial,
            entry,
            Decimal::from(99),
            &config(),
        )
        .unwrap()
        .unwrap();
        assert!(next < initial);
        assert!(next > Decimal::from(99));
        let break_even = tightened_stop(
            Direction::Short,
            entry,
            Decimal::from(101),
            Decimal::from(98),
            Decimal::from(98),
            &config(),
        )
        .unwrap()
        .unwrap();
        assert!(break_even <= entry);
        assert!(tightened_stop(
            Direction::Short,
            entry,
            Decimal::from(101),
            Decimal::from(95),
            Decimal::from(100),
            &config(),
        )
        .is_err());
    }
}
