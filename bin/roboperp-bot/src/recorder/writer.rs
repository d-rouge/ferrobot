use super::*;
use ::audit::{AuditGapRecord, AuditRecord, AuditSpool};
use std::fs::{self, File};
use std::time::Instant;
use telemetry::{AuditStore, LeaseRecord};
use tokio::time::timeout;

const TTL: i64 = 30_000;
const LIMIT: Duration = Duration::from_secs(2);

pub(super) struct Writer {
    scope: AuditScope,
    store: Option<PgStore>,
    audit: Option<AuditStore>,
    lease: Option<LeaseRecord>,
    // A timed-out batch resumes from the first unacknowledged row. On
    // restart the entire file can be retried idempotently.
    drained: usize,
    reconciled: bool,
    path: PathBuf,
    limits: SpoolConfig,
    spool: Option<AuditSpool>,
    lock: Option<File>,
    clock: TimeSource,
    status: Arc<Status>,
    seq: u64,
    confirmed: i64,
    uncertain: Option<i64>,
    dropped: u64,
    owner: String,
    day: chrono::NaiveDate,
}

impl Writer {
    pub(super) fn new(
        scope: AuditScope,
        store: Option<PgStore>,
        path: PathBuf,
        limits: SpoolConfig,
        clock: TimeSource,
        status: Arc<Status>,
    ) -> Self {
        let now = clock.now_ms();
        let owner = format!(
            "audit-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(now)
        );
        Self {
            scope,
            store,
            lease: None,
            audit: None,
            drained: 0,
            reconciled: false,
            path,
            limits,
            spool: None,
            lock: None,
            clock,
            status,
            seq: 0,
            confirmed: now,
            uncertain: None,
            dropped: 0,
            owner,
            day: chrono::Utc::now().date_naive(),
        }
    }

    fn open_spool(&mut self) -> Result<(), ()> {
        if self.spool.is_some() {
            return Ok(());
        }
        if self.lock.is_none() {
            if let Some(dir) = self.path.parent() {
                fs::create_dir_all(dir).map_err(|_| ())?;
            }
            let lock = File::options()
                .create(true)
                .append(true)
                .open(self.path.with_extension("lock"))
                .map_err(|_| ())?;
            lock.try_lock().map_err(|_| ())?;
            self.lock = Some(lock);
        }
        let spool = AuditSpool::open(&self.path, self.limits).map_err(|_| ())?;
        let rows = spool.read_all().map_err(|_| ())?;
        if rows.iter().any(|r| r.envelope.scope != self.scope) {
            return Err(());
        }
        if let Some(first) = rows.first() {
            // A prior offline startup could not register its session with
            // the database. Its spool is the only evidence of the missing close.
            if first.envelope.fencing_epoch == 0 && self.lease.is_none() {
                self.mark_gap(first.envelope.recorded_at_ms);
            }
            self.status
                .oldest
                .store(first.envelope.recorded_at_ms, Ordering::Relaxed);
        }
        if spool.is_saturated() {
            self.mark_gap(self.confirmed);
        }
        self.spool = Some(spool);
        Ok(())
    }

    fn mark_gap(&mut self, since: i64) {
        self.status.force_anchor.store(true, Ordering::Release);
        self.status.ready_until.store(0, Ordering::Release);
        self.uncertain = Some(self.uncertain.map_or(since, |old| old.min(since)));
    }

    fn losses(&mut self) {
        let lost = self.status.lost.swap(0, Ordering::AcqRel);
        if lost > 0 {
            self.mark_gap(self.confirmed);
            self.dropped = self.dropped.saturating_add(lost);
        }
    }

    async fn connect(&mut self) -> Result<(), ()> {
        let now = self.clock.now_ms();
        let store = self.store.as_ref().ok_or(())?;
        if let Some(lease) = &mut self.lease {
            if now < lease.expires_at_ms.saturating_sub(TTL / 2) {
                return Ok(());
            }
            if store
                .renew_lease(&lease.lease_id, &lease.owner, lease.epoch, TTL, now)
                .await
                .map_err(|_| ())?
            {
                lease.expires_at_ms = now.saturating_add(TTL);
                return Ok(());
            }
            self.status.ready_until.store(0, Ordering::Release);
            self.lease = None;
            self.reconciled = false;
        }
        let audit = store.audit_store().await.map_err(|_| ())?;
        let id = AuditStore::lease_id(&self.scope).map_err(|_| ())?;
        let lease = store
            .acquire_lease(&id, &self.owner, TTL, now)
            .await
            .map_err(|_| ())?;
        let (seq, previous) = audit
            .begin_session(&self.scope, &lease, now)
            .await
            .map_err(|_| ())?;
        self.audit = Some(audit);
        self.lease = Some(lease);
        self.reconciled = false;
        self.seq = seq;
        if let Some(since) = previous {
            self.mark_gap(since);
        }
        Ok(())
    }

    fn record(&self, item: Observation) -> Result<AuditRecord, ()> {
        // Reject off-grid candles before spooling. Retrying them against
        // the immutable archive would block every subsequent observation.
        if let AuditEvent::CandleObserved(c) = &item.event {
            market_data::dataset::CandleRecord::from_perp_snapshot(&self.scope.network, c)
                .validate()
                .map_err(|_| ())?;
        }
        let epoch = self.lease.as_ref().map_or(0, |l| l.epoch);
        let seq = self.seq.checked_add(1).ok_or(())?;
        let key = AuditStore::lease_id(&self.scope).map_err(|_| ())?;
        let id = hash(format!("{key}|{}|{epoch}|{seq}", self.owner).as_bytes());
        Ok(AuditRecord::new(
            self.scope.clone(),
            seq,
            item.recorded,
            item.observed,
            epoch,
            item.event,
        )
        .with_record_id(id)
        .correlate(
            item.signal.as_deref(),
            item.intent.as_deref(),
            item.trade.as_deref(),
            item.client.as_deref(),
        ))
    }

    async fn persist(&mut self, row: &AuditRecord) -> Result<(), ()> {
        let lease = self.lease.as_ref().ok_or(())?;
        let audit = self.audit.as_ref().ok_or(())?;
        let outcome = audit.append(lease, row).await.map_err(|_| ())?;
        if outcome == telemetry::AuditAppend::Committed {
            self.confirmed = self.confirmed.max(row.envelope.recorded_at_ms);
            self.seq = self.seq.max(row.envelope.seq);
        }
        Ok(())
    }

    async fn write(&mut self, item: Observation) -> Result<(), ()> {
        let at = item.recorded;
        let row = self.record(item)?;
        let bytes = row.to_json_line().map_err(|_| ())?.len() as u64;
        let start = Instant::now();
        // Never bypass an older unacknowledged record, even on a retry.
        let empty = self.spool.as_ref().map_or_else(
            || matches!(self.path.try_exists(), Ok(false)),
            AuditSpool::is_empty,
        );
        if !empty || timeout(LIMIT, self.persist(&row)).await != Ok(Ok(())) {
            let seq = row.envelope.seq;
            let spool = self.spool.as_mut().ok_or(())?;
            if spool.push(row).is_err() {
                if !spool.is_saturated() {
                    self.spool = None;
                }
                // The failed database operation might actually have committed.
                // Re-read its cursor under a fresh epoch before assigning IDs.
                self.lease = None;
                self.reconciled = false;
                return Err(());
            }
            if empty {
                self.status.oldest.store(at, Ordering::Relaxed);
            }
            self.seq = seq;
        }
        self.status
            .latency
            .store(start.elapsed().as_millis() as u64, Ordering::Relaxed);
        if let Some(day) = chrono::DateTime::from_timestamp_millis(at).map(|d| d.date_naive()) {
            if day != self.day {
                self.status.day_bytes.store(0, Ordering::Relaxed);
                self.day = day;
            }
        }
        self.status.day_bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    async fn recover(&mut self) -> Result<(), ()> {
        timeout(LIMIT, self.connect()).await.map_err(|_| ())??;
        let spool = self.spool.as_ref().ok_or(())?;
        if !spool.is_empty() {
            let rows = spool.read_all().map_err(|_| ())?;
            for row in rows.into_iter().skip(self.drained) {
                timeout(LIMIT, self.persist(&row)).await.map_err(|_| ())??;
                self.drained += 1;
                if self.drained.is_multiple_of(128) {
                    timeout(LIMIT, self.connect()).await.map_err(|_| ())??;
                }
            }
            self.spool.as_mut().ok_or(())?.clear().map_err(|_| ())?;
            self.drained = 0;
            self.status.oldest.store(0, Ordering::Relaxed);
        }
        if let Some(mut from) = self.uncertain {
            let now = self.clock.now_ms();
            if now < from {
                return Err(());
            }
            let spool = self.spool.as_mut().ok_or(())?;
            if let Some(saturation) = spool.take_recovery_gap(now).map_err(|_| ())? {
                from = from.min(saturation.from_ms);
                self.uncertain = Some(from);
                self.dropped = self.dropped.max(saturation.dropped_records);
            }
            let gap = AuditGapRecord {
                from_ms: from,
                to_ms: now,
                reason: "audit_unavailable".into(),
                dropped_records: self.dropped,
                last_confirmed_seq: (self.seq > 0).then_some(self.seq),
                last_confirmed_record_id: None,
            };
            // A cancellation must not occur between a lost database ack
            // and persisting the exact record to the spool for retry.
            self.write(Observation::new(AuditEvent::AuditGap(gap), now))
                .await?;
            self.uncertain = None;
            self.dropped = 0;
        }
        Ok(())
    }

    fn publish(&self) {
        if let Some(spool) = &self.spool {
            self.status
                .queued
                .store(spool.len() as u64, Ordering::Relaxed);
            self.status.bytes.store(spool.bytes(), Ordering::Relaxed);
            self.status.remaining.store(
                self.limits.max_bytes.saturating_sub(spool.bytes()),
                Ordering::Relaxed,
            );
            if self.reconciled && self.uncertain.is_none() && !spool.is_saturated() {
                if let Some(lease) = &self.lease {
                    self.status
                        .ready_until
                        .store(lease.expires_at_ms, Ordering::Release);
                }
            }
        }
    }

    async fn tick(&mut self) {
        self.losses();
        if self.open_spool().is_err() {
            // A corrupt or locked backlog cannot be bypassed. With no
            // backlog the database can still preserve the event and session.
            self.mark_gap(self.confirmed);
            if matches!(self.path.try_exists(), Ok(false))
                && self.path.parent().is_some_and(|p| p.is_dir())
            {
                let _ = timeout(LIMIT, self.connect()).await;
            }
            return;
        }
        if self.recover().await.is_ok() {
            self.reconciled = true;
        }
    }

    async fn close(&mut self) -> Result<(), ()> {
        self.tick().await;
        let store = self.store.as_ref().ok_or(())?;
        let lease = self.lease.as_ref().ok_or(())?;
        let clean =
            self.uncertain.is_none() && self.spool.as_ref().is_some_and(AuditSpool::is_empty);
        if clean {
            self.audit
                .as_ref()
                .ok_or(())?
                .finish_session(&self.scope, lease)
                .await
                .map_err(|_| ())?;
        }
        store
            .release_lease(
                &lease.lease_id,
                &self.owner,
                lease.epoch,
                self.clock.now_ms(),
            )
            .await
            .map_err(|_| ())?;
        clean.then_some(()).ok_or(())
    }

    async fn submit(&mut self, item: Observation) {
        self.losses();
        if self.uncertain.is_some() && self.lease.is_some() {
            self.tick().await;
        }
        if self.write(item).await.is_err() {
            self.mark_gap(self.confirmed);
            self.dropped = self.dropped.saturating_add(1);
        }
    }

    pub(super) async fn run(mut self, mut rx: mpsc::Receiver<Message>, startup: AuditEvent) {
        self.tick().await;
        self.submit(Observation::new(startup, self.clock.now_ms()))
            .await;
        self.publish();
        let interval = Duration::from_secs(2);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let message = tokio::select! {
                _ = tick.tick() => {
                    self.tick().await;
                    self.publish();
                    continue;
                },
                msg = rx.recv() => msg,
            };
            match message {
                Some(Message::Event(item)) => self.submit(*item).await,
                Some(Message::Close(reply)) => {
                    rx.close();
                    let clean = timeout(Duration::from_secs(4), self.close()).await == Ok(Ok(()));
                    self.lock.take();
                    if clean {
                        let _ = reply.send(());
                    }
                    break;
                }
                None => break,
            }
            self.publish();
        }
    }
}

impl Observation {
    fn new(event: AuditEvent, at: i64) -> Self {
        Self {
            recorded: at,
            observed: at,
            signal: None,
            trade: None,
            intent: None,
            client: None,
            event,
        }
    }
}
