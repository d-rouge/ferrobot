//! Subscriptions and their routing to consumers.

use super::*;

impl HyperliquidConnection {
    /// Number of live subscription routes (leases) on this connection.
    pub fn active_subscriptions(&self) -> usize {
        lock(&self.inner.routes).len()
    }

    /// Subscribe to a venue channel.
    ///
    /// The returned lease keeps the subscription alive: dropping it (or the
    /// receiver) unsubscribes. Subscriptions survive reconnects automatically.
    pub fn subscribe(
        &self,
        subscription: Subscription,
    ) -> Result<(SubscriptionLease, mpsc::Receiver<Incoming>), TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TransportError::Shutdown);
        }
        let id = self.inner.next_route_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::channel(self.inner.config.route_buffer.max(1));

        // Hold the routes lock across the register/handle bookkeeping so a
        // concurrent last-lease drop cannot unsubscribe after this subscribe.
        let mut routes = lock(&self.inner.routes);
        if routes.len() >= self.inner.config.max_routes {
            return Err(TransportError::Busy {
                message: "too many subscription routes".to_string(),
            });
        }
        if subscription_conflicts(&routes, &subscription) {
            return Err(TransportError::Malformed {
                message: format!("conflicting subscription for the same channel: {subscription}"),
            });
        }
        routes.push(Route {
            id,
            subscription: subscription.clone(),
            sender,
        });
        if let Some(handle) = lock(&self.inner.handle).as_ref() {
            handle.subscribe(subscription.clone());
        }
        drop(routes);

        Ok((
            SubscriptionLease {
                inner: Arc::downgrade(&self.inner),
                id,
                subscription,
            },
            receiver,
        ))
    }
}

/// Keeps a subscription registered while the consumer is alive.
pub struct SubscriptionLease {
    pub(super) inner: Weak<Inner>,
    pub(super) id: u64,
    pub(super) subscription: Subscription,
}

impl Drop for SubscriptionLease {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        // Hold the routes lock across both the removal and the unsubscribe so
        // a concurrent subscribe cannot be unsubscribed by this last lease.
        let mut routes = lock(&inner.routes);
        routes.retain(|route| route.id != self.id);
        let remaining = routes
            .iter()
            .filter(|route| route.subscription == self.subscription)
            .count();
        if remaining == 0 {
            if let Some(handle) = lock(&inner.handle).as_ref() {
                handle.unsubscribe(self.subscription.clone());
            }
        }
    }
}

pub(super) fn subscription_matches(subscription: &Subscription, incoming: &Incoming) -> bool {
    match (subscription, incoming) {
        (Subscription::Candle { coin, interval }, Incoming::Candle(candle)) => {
            candle.coin == *coin && candle.interval == *interval
        }
        (Subscription::Bbo { coin }, Incoming::Bbo(bbo)) => bbo.coin == *coin,
        (Subscription::Trades { coin }, Incoming::Trades(trades)) => trades
            .first()
            .map(|trade| trade.coin == *coin)
            .unwrap_or(false),
        (Subscription::L2Book { coin, .. }, Incoming::L2Book(book)) => book.coin == *coin,
        (Subscription::AllMids { dex }, Incoming::AllMids { dex: incoming, .. }) => dex == incoming,
        (Subscription::OrderUpdates { .. }, Incoming::OrderUpdates(_)) => true,
        (Subscription::UserFills { user }, Incoming::UserFills { user: incoming, .. }) => {
            user == incoming
        }
        (Subscription::UserEvents { .. }, Incoming::UserEvents(_)) => true,
        (
            Subscription::ActiveAssetCtx { coin },
            Incoming::ActiveAssetCtx { coin: incoming, .. },
        ) => incoming == coin,
        _ => false,
    }
}

/// Channels whose payload does not carry enough identity to disambiguate
/// multiple subscriptions of the same kind are restricted to one shape.
pub(super) fn subscription_conflicts(routes: &[Route], new: &Subscription) -> bool {
    routes.iter().any(|route| match (&route.subscription, new) {
        (
            Subscription::L2Book {
                coin: c1,
                n_sig_figs: n1,
                mantissa: m1,
                fast: f1,
            },
            Subscription::L2Book {
                coin: c2,
                n_sig_figs: n2,
                mantissa: m2,
                fast: f2,
            },
        ) => c1 == c2 && (n1, m1, f1) != (n2, m2, f2),
        (Subscription::OrderUpdates { user: u1 }, Subscription::OrderUpdates { user: u2 }) => {
            u1 != u2
        }
        (Subscription::UserEvents { user: u1 }, Subscription::UserEvents { user: u2 }) => u1 != u2,
        _ => false,
    })
}
