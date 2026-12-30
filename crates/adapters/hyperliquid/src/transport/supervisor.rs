//! Socket lifetime, reconnection and reply dispatch.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionEnd {
    Shutdown,
    StreamEnded,
    Forced,
}

pub(super) struct Session {
    pub(super) end: SessionEnd,
    pub(super) connected: bool,
}

pub(super) fn spawn_supervisor(inner: &Arc<Inner>) {
    let weak = Arc::downgrade(inner);
    let url = inner.endpoints.websocket.clone();
    let shutdown = inner.shutdown_tx.subscribe();
    let force = inner.force_tx.subscribe();
    tokio::spawn(async move {
        supervisor_loop(weak, url, shutdown, force).await;
    });
}

pub(super) async fn supervisor_loop(
    weak: Weak<Inner>,
    url: Url,
    mut shutdown: watch::Receiver<bool>,
    mut force: watch::Receiver<u64>,
) {
    let mut attempt: u32 = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let Some(inner) = weak.upgrade() else {
            break;
        };
        let base_delay = inner.config.reconnect_base_delay;
        let max_delay = inner.config.reconnect_max_delay;

        // `hypersdk` owns the inner reconnect loop (backoff + ping/pong). This
        // supervisor owns its lifetime and can rebuild it from scratch.
        let socket = WebSocket::new(url.clone());
        let (handle, stream) = socket.split();
        // This socket satisfies every reconnect requested before it exists.
        force.borrow_and_update();
        // A new socket generation invalidates requests queued against the old
        // one; `post_ws` uses this to classify late timeouts as ambiguous.
        inner.generation.fetch_add(1, Ordering::SeqCst);
        *lock(&inner.handle) = Some(handle.clone());
        drop(inner);

        let session = run_session(&weak, stream, handle, &mut shutdown, &mut force).await;

        if let Some(inner) = weak.upgrade() {
            *lock(&inner.handle) = None;
            set_state(&inner, ConnectionState::Disconnected);
            fail_all_pending(&inner, TransportError::Disconnected);
        }

        if *shutdown.borrow() || session.end == SessionEnd::Shutdown {
            break;
        }

        // A session that actually connected resets the outer backoff: the next
        // forced rebuild should start from the base delay again.
        if session.connected {
            attempt = 0;
        }
        attempt = attempt.saturating_add(1);
        let delay = backoff_delay(base_delay, max_delay, attempt);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

pub(super) async fn run_session(
    weak: &Weak<Inner>,
    mut stream: ConnectionStream,
    handle: ConnectionHandle,
    shutdown: &mut watch::Receiver<bool>,
    force: &mut watch::Receiver<u64>,
) -> Session {
    let mut connected = false;
    loop {
        if *shutdown.borrow() {
            return Session {
                end: SessionEnd::Shutdown,
                connected,
            };
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Session { end: SessionEnd::Shutdown, connected };
                }
            }
            changed = force.changed() => {
                if changed.is_err() {
                    return Session { end: SessionEnd::Shutdown, connected };
                }
                return Session { end: SessionEnd::Forced, connected };
            }
            event = stream.next() => match event {
                None => {
                    return Session { end: SessionEnd::StreamEnded, connected };
                }
                Some(Event::Connected) => {
                    connected = true;
                    on_connected(weak, &handle);
                }
                Some(Event::Disconnected) => on_disconnected(weak),
                Some(Event::Message(message)) => on_message(weak, message),
            }
        }
    }
}

pub(super) fn on_connected(weak: &Weak<Inner>, handle: &ConnectionHandle) {
    let Some(inner) = weak.upgrade() else {
        return;
    };
    let connects = inner.stats.connects.fetch_add(1, Ordering::Relaxed) + 1;
    if connects > 1 {
        inner.stats.reconnects.fetch_add(1, Ordering::Relaxed);
    }
    inner.stats.consecutive_timeouts.store(0, Ordering::Relaxed);
    *lock(&inner.stats.last_error) = None;
    set_state(&inner, ConnectionState::Connected);

    // Replay every live route. `hypersdk` already replays its own
    // subscriptions on an *internal* reconnect and treats duplicates as a
    // no-op; this loop is what restores them after the supervisor rebuilds the
    // whole connection (a fresh `WebSocket` has an empty subscription set).
    let subscriptions: Vec<Subscription> = lock(&inner.routes)
        .iter()
        .map(|route| route.subscription.clone())
        .collect();
    for subscription in subscriptions {
        handle.subscribe(subscription);
    }
}

pub(super) fn on_disconnected(weak: &Weak<Inner>) {
    let Some(inner) = weak.upgrade() else {
        return;
    };
    inner.stats.disconnects.fetch_add(1, Ordering::Relaxed);
    let cause = TransportError::Disconnected;
    *lock(&inner.stats.last_error) = Some((cause.category(), cause.to_string()));
    set_state(&inner, ConnectionState::Disconnected);
    fail_all_pending(&inner, TransportError::Disconnected);
}

pub(super) fn on_message(weak: &Weak<Inner>, message: Incoming) {
    let Some(inner) = weak.upgrade() else {
        return;
    };
    match message {
        Incoming::Post(reply) => {
            let waiter = lock(&inner.pending).remove(&reply.id);
            if let Some(waiter) = waiter {
                let _ = waiter.send(Ok(reply.response));
            }
        }
        Incoming::Error(message) => {
            // hypersdk 0.4 exposes `Error(String)` without the offending
            // request, so the error cannot be attributed to one route. Record
            // it instead of closing unrelated consumers.
            *lock(&inner.stats.last_error) =
                Some((domain::model::ConnectionFailure::Venue, summarize(&message)));
        }
        other => {
            let mut routes = lock(&inner.routes);
            routes.retain(|route| {
                if subscription_matches(&route.subscription, &other) {
                    match route.sender.try_send(other.clone()) {
                        Ok(()) => true,
                        // A slow consumer must not grow memory without bound:
                        // close its route so the receiver observes the end.
                        Err(mpsc::error::TrySendError::Full(_))
                        | Err(mpsc::error::TrySendError::Closed(_)) => false,
                    }
                } else {
                    true
                }
            });
        }
    }
}

pub(super) fn set_state(inner: &Inner, state: ConnectionState) {
    inner.state_tx.send_replace(state);
}

pub(super) fn fail_all_pending(inner: &Inner, error: TransportError) {
    let waiters: Vec<oneshot::Sender<Reply>> = {
        let mut pending = lock(&inner.pending);
        pending.drain().map(|(_, waiter)| waiter).collect()
    };
    for waiter in waiters {
        let _ = waiter.send(Err(error.clone()));
    }
}

pub(super) fn force_reconnect(inner: &Inner) {
    // The current socket is condemned: a request queued on it could be dropped
    // unsent and still look delivered. Mark it before signalling, so that a
    // rebuilt socket can never be marked down by a late update.
    set_state(inner, ConnectionState::Disconnected);
    let generation = *inner.force_tx.borrow();
    let _ = inner.force_tx.send(generation.saturating_add(1));
}

/// Exponential backoff capped at `max`, derived from the attempt number.
pub fn backoff_delay(base: Duration, max: Duration, attempt: u32) -> Duration {
    let factor = 1_u64.checked_shl(attempt.min(31)).unwrap_or(u64::MAX);
    let base_ms = base.as_millis().min(u128::from(u64::MAX)) as u64;
    let max_ms = max.as_millis().min(u128::from(u64::MAX)) as u64;
    let scaled = base_ms.saturating_mul(factor).min(max_ms);
    Duration::from_millis(scaled)
}

/// Backoff with deterministic, bounded jitter (0-20% extra) to avoid a
/// synchronized retry wave after a venue degradation.
pub(super) fn jittered_delay(base: Duration, max: Duration, attempt: u32, seed: u64) -> Duration {
    let delay_ms = backoff_delay(base, max, attempt)
        .as_millis()
        .min(u128::from(u64::MAX)) as u64;
    let jitter = delay_ms / 5;
    let extra = if jitter == 0 { 0 } else { seed % jitter };
    let max_ms = max.as_millis().min(u128::from(u64::MAX)) as u64;
    Duration::from_millis(delay_ms.saturating_add(extra).min(max_ms))
}
